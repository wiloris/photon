//go:build linux && !android

package transportmanager

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	quic "github.com/quic-go/quic-go"
	"github.com/wiloris/photon/photon-core/servertrust"
)

type testPKI struct {
	server, client *tls.Config
	root           *x509.Certificate
}

func makePKI(t *testing.T, expired bool) testPKI {
	t.Helper()
	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	policy, err := x509.ParseOID("1.3.6.1.4.1.99999.1")
	if err != nil {
		t.Fatal(err)
	}
	root := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true, Policies: []x509.OID{policy},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageCertSign}
	rootDER, err := x509.CreateCertificate(rand.Reader, root, root, &rootKey.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := x509.ParseCertificate(rootDER)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: []string{"synthetic.invalid", "localhost"}, Policies: []x509.OID{policy},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	if expired {
		leaf.NotAfter = now.Add(-time.Minute)
	}
	cert, err := x509.CreateCertificate(rand.Reader, leaf, authority, &key.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(authority)
	return testPKI{
		server: &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{cert, rootDER}, PrivateKey: key}}, NextProtos: []string{"photon-synthetic"}, MinVersion: tls.VersionTLS13},
		client: &tls.Config{RootCAs: pool, NextProtos: []string{"photon-synthetic"}},
		root:   authority,
	}
}

type loopPeer struct {
	tcp                       net.Listener
	quic                      *quic.Listener
	ctx                       context.Context
	cancel                    context.CancelFunc
	workers                   sync.WaitGroup
	probes, activations, data atomic.Int32
}

func startPeer(t *testing.T, address string, pki testPKI) (*loopPeer, uint16) {
	t.Helper()
	family := "4"
	if address == "::1" {
		family = "6"
	}
	// TCP and UDP have separate ephemeral port pools. Retry the pair if
	// the TCP-selected port is already in use for UDP.
	var tcp net.Listener
	var socket net.PacketConn
	var port uint16
	for range 24 {
		var err error
		tcp, err = net.Listen("tcp"+family, net.JoinHostPort(address, "0"))
		if err != nil {
			t.Fatalf("listen TCP%s: %v", family, err)
		}
		port = uint16(tcp.Addr().(*net.TCPAddr).Port)
		socket, err = net.ListenPacket("udp"+family, net.JoinHostPort(address, strconv.Itoa(int(port))))
		if err == nil {
			break
		}
		_ = tcp.Close()
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatal(err)
		}
	}
	if socket == nil {
		t.Fatal("no free TCP/UDP loopback port pair")
	}
	listener, err := quic.Listen(socket, pki.server, &quic.Config{})
	if err != nil {
		_ = tcp.Close()
		_ = socket.Close()
		t.Fatal(err)
	}
	p := &loopPeer{tcp: tcp, quic: listener}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	t.Cleanup(func() {
		p.cancel()
		_ = p.tcp.Close()
		_ = p.quic.Close()
		_ = socket.Close()
		p.workers.Wait()
	})
	p.workers.Go(func() {
		for {
			raw, err := p.tcp.Accept()
			if err != nil {
				return
			}
			p.workers.Go(func() {
				c := tls.Server(raw, pki.server)
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(4 * time.Second))
				p.serve(c)
			})
		}
	})
	p.workers.Go(func() {
		for {
			c, err := p.quic.Accept(p.ctx)
			if err != nil {
				return
			}
			p.workers.Go(func() {
				defer c.CloseWithError(0, "")
				for {
					stream, err := c.AcceptStream(p.ctx)
					if err != nil {
						return
					}
					_ = stream.SetDeadline(time.Now().Add(4 * time.Second))
					p.serveFrame(stream)
					_ = stream.Close()
					_, _ = io.Copy(io.Discard, stream)
					stream.CancelRead(0)
				}
			})
		}
	})
	return p, port
}

func (p *loopPeer) serve(c io.ReadWriter) {
	for p.serveFrame(c) {
	}
}

const testRole = 44

func (p *loopPeer) serveFrame(c io.ReadWriter) bool {
	var frame [11]byte
	if _, err := io.ReadFull(c, frame[:]); err != nil {
		return false
	}
	if frame[1] != WireVersion || frame[2] != testRole {
		return false
	}
	switch frame[0] {
	case 1:
		p.probes.Add(1)
	case 2:
		p.activations.Add(1)
	case 3:
		p.data.Add(1)
	default:
		return false
	}
	n, err := c.Write(frame[:])
	return err == nil && n == len(frame)
}

type fixtureProtocol struct {
	delayed       Transport
	delayedProbed chan struct{}
}

func (p fixtureProtocol) Probe(ctx context.Context, c Channel, q Challenge) (Reply, error) {
	return Reply{q, true}, controlFrame(ctx, c.(ControlChannel), 1, q.Nonce)
}

func (p fixtureProtocol) Activate(ctx context.Context, c Channel, q Challenge) (Reply, error) {
	if p.delayed != "" {
		transport := TCP
		if _, ok := c.(*quicChannel); ok {
			transport = QUIC
		}
		if transport == p.delayed {
			close(p.delayedProbed)
			<-ctx.Done()
			return Reply{}, ctx.Err()
		}
		select {
		case <-ctx.Done():
			return Reply{}, ctx.Err()
		case <-p.delayedProbed:
		}
	}
	return Reply{q, true}, controlFrame(ctx, c.(ControlChannel), 2, q.Nonce)
}

type controlExchanger interface {
	ExchangeControl(context.Context, func(io.ReadWriter) error) error
}

func controlFrame(ctx context.Context, c controlExchanger, operation byte, nonce uint64) error {
	return c.ExchangeControl(ctx, func(stream io.ReadWriter) error {
		var frame, response [11]byte
		frame[0], frame[1], frame[2] = operation, WireVersion, testRole
		binary.BigEndian.PutUint64(frame[3:], nonce)
		n, err := stream.Write(frame[:])
		if err != nil {
			return err
		}
		if n != len(frame) {
			return io.ErrShortWrite
		}
		if _, err = io.ReadFull(stream, response[:]); err != nil {
			return err
		}
		if response != frame {
			return ErrProtocol
		}
		return nil
	})
}

type observedSocket struct {
	socket syscall.Conn
	fd     int
	inode  uint64
	kind   Transport
}

type watchedDriver struct {
	*SocketDriver
	only    Transport
	mu      sync.Mutex
	sockets []observedSocket
}

func (d *watchedDriver) Resolve(ctx context.Context, n NetworkSnapshot, r Route) (Target, error) {
	if d.only != "" && d.only != r.Transport {
		return Target{}, ErrCandidates
	}
	return d.SocketDriver.Resolve(ctx, n, r)
}

func (d *watchedDriver) Open(ctx context.Context, n NetworkSnapshot, r Route, a Target) (Channel, error) {
	c, err := d.SocketDriver.Open(ctx, n, r, a)
	if err != nil {
		return c, err
	}
	var socket syscall.Conn
	switch v := c.(type) {
	case *tcpChannel:
		socket = v.NetConn().(syscall.Conn)
	case *quicChannel:
		socket = v.socket.(syscall.Conn)
	}
	s := observedSocket{socket: socket, kind: r.Transport}
	raw, err := socket.SyscallConn()
	if err != nil {
		return c, err
	}
	var stat syscall.Stat_t
	if err = raw.Control(func(fd uintptr) { s.fd = int(fd); _ = syscall.Fstat(s.fd, &stat) }); err != nil {
		return c, err
	}
	if stat.Ino == 0 {
		return c, errors.New("missing socket inode")
	}
	s.inode = stat.Ino
	d.mu.Lock()
	d.sockets = append(d.sockets, s)
	d.mu.Unlock()
	return c, nil
}

func (d *watchedDriver) observe() []observedSocket {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]observedSocket(nil), d.sockets...)
}

func (s observedSocket) closed() bool {
	var stat syscall.Stat_t
	// A reused descriptor is fine. The original socket inode must be gone.
	if err := syscall.Fstat(s.fd, &stat); err == nil && stat.Ino == s.inode {
		return false
	}
	raw, err := s.socket.SyscallConn()
	return err != nil || raw.Control(func(uintptr) {}) != nil
}

func makeSocketManager(t *testing.T, port uint16, address string, pki testPKI, only Transport, p Protocol, rejectTrust bool) (*Manager, *watchedDriver) {
	t.Helper()
	d, err := NewSocketDriver("synthetic.invalid", port, pki.client)
	if err != nil {
		t.Fatal(err)
	}
	driver := &watchedDriver{SocketDriver: d, only: only}
	cfg := DefaultConfig()
	cfg.Overall = 2 * time.Second
	cfg.Stagger = 10 * tick
	cfg.AddressesPerFamily = 1
	verifier, err := servertrust.NewVerifier([]*x509.Certificate{pki.root})
	if err != nil {
		t.Fatal(err)
	}
	policy := "1.3.6.1.4.1.99999.1"
	if rejectTrust {
		policy = "1.3.6.1.4.1.99999.2"
	}
	m, err := New(cfg, driver, func(_ context.Context, _ uint64, state tls.ConnectionState) error {
		_, _, err := verifier.VerifyChain(servertrust.State{}, state.PeerCertificates,
			servertrust.Endpoint{Name: "synthetic", Policy: policy}, "synthetic.invalid", time.Now())
		return err
	}, p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeManager(t, m) })
	ip := netip.MustParseAddr(address)
	m.UpdateNetwork(NetworkSnapshot{Generation: 1, Handle: 42, Complete: true, IPv4: ip.Is4(), IPv6: ip.Is6(),
		Resolve: func(_ context.Context, host string) ([]netip.Addr, error) {
			if host != "synthetic.invalid" {
				return nil, ErrNetwork
			}
			return []netip.Addr{ip}, nil
		}, Bind: func(handle uint64, fd uintptr) error {
			if handle != 42 {
				return ErrNetwork
			}
			_, err := syscall.Getsockname(int(fd))
			return err
		}})
	return m, driver
}

func TestLoopbackFourPaths(t *testing.T) {
	for _, test := range []struct {
		name, address string
		transport     Transport
	}{
		{"tcp4", "127.0.0.1", TCP}, {"tcp6", "::1", TCP}, {"quic4", "127.0.0.1", QUIC}, {"quic6", "::1", QUIC},
	} {
		t.Run(test.name, func(t *testing.T) {
			pki := makePKI(t, false)
			peer, port := startPeer(t, test.address, pki)
			m, d := makeSocketManager(t, port, test.address, pki, test.transport, fixtureProtocol{}, false)
			for i := range 5 {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				l := acquire(t, m, ctx)
				if l.Route().Transport != test.transport {
					t.Fatal(l.Route())
				}
				if err := controlFrame(ctx, l, 3, uint64(i)); err != nil {
					t.Fatal(err)
				}
				l.Release()
				cancel()
			}
			closeManager(t, m)
			sockets := d.observe()
			if len(sockets) != 5 || peer.probes.Load() != 5 || peer.activations.Load() != 5 || peer.data.Load() != 5 {
				t.Fatalf("socket=%d probe=%d activation=%d echo=%d", len(sockets), peer.probes.Load(), peer.activations.Load(), peer.data.Load())
			}
			for _, socket := range sockets {
				if !socket.closed() {
					t.Fatalf("%s fd %d inode %d still open", socket.kind, socket.fd, socket.inode)
				}
			}
		})
	}
}

func TestLoopbackLoserSocketsClose(t *testing.T) {
	for _, loser := range []Transport{TCP, QUIC} {
		t.Run(string(loser), func(t *testing.T) {
			pki := makePKI(t, false)
			peer, port := startPeer(t, "127.0.0.1", pki)
			m, d := makeSocketManager(t, port, "127.0.0.1", pki, "",
				fixtureProtocol{delayed: loser, delayedProbed: make(chan struct{})}, false)
			lease := acquire(t, m, context.Background())
			if lease.Route().Transport == loser || peer.probes.Load() != 2 || peer.activations.Load() != 1 {
				t.Fatal("expected healthy winner and a probed loser")
			}
			m.mu.Lock()
			for m.workers > 1 {
				change := m.changed
				m.mu.Unlock()
				select {
				case <-change:
				case <-time.After(time.Second):
					t.Fatal("loser did not close")
				}
				m.mu.Lock()
			}
			m.mu.Unlock()
			for _, fd := range d.observe() {
				if fd.closed() != (fd.kind == loser) {
					t.Fatalf("unexpected FD state for %s", fd.kind)
				}
			}
			lease.Release()
			closeManager(t, m)
			for _, event := range m.Events() {
				trace, err := json.Marshal(event)
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("transport_event %s", trace)
			}
		})
	}
}

func TestLoopbackTrustRejectionClosesFD(t *testing.T) {
	for _, mode := range []string{"unknown_CA", "expired", "server_trust"} {
		for _, transport := range []Transport{TCP, QUIC} {
			t.Run(mode+"/"+string(transport), func(t *testing.T) {
				pki := makePKI(t, mode == "expired")
				peer, port := startPeer(t, "127.0.0.1", pki)
				if mode == "unknown_CA" {
					pki.client.RootCAs = x509.NewCertPool()
				}
				m, d := makeSocketManager(t, port, "127.0.0.1", pki, transport, fixtureProtocol{}, mode == "server_trust")
				if _, err := m.Acquire(context.Background(), testScope); err == nil {
					t.Fatal("untrusted candidate issued a lease")
				}
				closeManager(t, m)
				sockets := d.observe()
				if len(sockets) != 1 || !sockets[0].closed() || peer.probes.Load() != 0 || peer.activations.Load() != 0 {
					t.Fatal("invalid TLS/trust reached a role or leaked a socket")
				}
			})
		}
	}
}

type blockedProbe struct {
	entered chan struct{}
	fixtureProtocol
}

func (p blockedProbe) Probe(ctx context.Context, c Channel, _ Challenge) (Reply, error) {
	err := c.(ControlChannel).ExchangeControl(ctx, func(stream io.ReadWriter) error {
		close(p.entered)
		// The synthetic peer cannot respond before receiving a request.
		var b [1]byte
		_, err := io.ReadFull(stream, b[:])
		return err
	})
	return Reply{}, err
}

func TestLoopbackCancelDuringBlockedIO(t *testing.T) {
	for _, transport := range []Transport{TCP, QUIC} {
		t.Run(string(transport)+"/probe", func(t *testing.T) {
			pki := makePKI(t, false)
			_, port := startPeer(t, "127.0.0.1", pki)
			entered := make(chan struct{})
			m, d := makeSocketManager(t, port, "127.0.0.1", pki, transport, blockedProbe{entered: entered}, false)
			cancelAndCheckFD(t, m, d, func(ctx context.Context) {
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("probe did not start")
				}
			})
		})
	}
	t.Run("tcp/tls", func(t *testing.T) {
		pki := makePKI(t, false)
		listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		m, d := makeSocketManager(t, uint16(listener.Addr().(*net.TCPAddr).Port), "127.0.0.1", pki, TCP, fixtureProtocol{}, false)
		cancelAndCheckFD(t, m, d, func(ctx context.Context) {
			deadline, _ := ctx.Deadline()
			_ = listener.SetDeadline(deadline)
			c, err := listener.AcceptTCP()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = c.Close() })
			_ = c.SetReadDeadline(deadline)
			var b [1]byte
			if _, err := io.ReadFull(c, b[:]); err != nil || b[0] != 22 {
				t.Fatalf("TLS handshake did not start: %v", err)
			}
		})
	})
}

func cancelAndCheckFD(t *testing.T, m *Manager, d *watchedDriver, when func(context.Context)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		lease, err := m.Acquire(ctx, testScope)
		if lease != nil {
			lease.Release()
		}
		finished <- err
	}()
	when(ctx)
	cancel()
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter did not cancel: %v", err)
	}
	closeManager(t, m)
	sockets := d.observe()
	if len(sockets) != 1 || !sockets[0].closed() {
		t.Fatal("blocked I/O leaked FD")
	}
}

func TestLoopbackNativeTCPHostname(t *testing.T) {
	pki := makePKI(t, false)
	peer, port := startPeer(t, "127.0.0.1", pki)
	sockets, err := NewSocketDriver("localhost", port, pki.client)
	if err != nil {
		t.Fatal(err)
	}
	driver := &watchedDriver{SocketDriver: sockets, only: TCP}
	policy, err := servertrust.NewVerifier([]*x509.Certificate{pki.root})
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(DefaultConfig(), driver, func(_ context.Context, _ uint64, state tls.ConnectionState) error {
		_, _, err := policy.VerifyChain(servertrust.State{}, state.PeerCertificates,
			servertrust.Endpoint{Name: "synthetic", Policy: "1.3.6.1.4.1.99999.1"}, "localhost", time.Now())
		return err
	}, fixtureProtocol{})
	if err != nil {
		t.Fatal(err)
	}
	defer closeManager(t, m)
	m.UpdateNetwork(NetworkSnapshot{Generation: 1, Complete: true, IPv4: true, IPv6: true})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	l := acquire(t, m, ctx)
	if l.Route().Family != NativeTCP || l.PeerFamily() != IPv4 || peer.probes.Load() != 1 {
		t.Fatalf("logical=%v actual=%v", l.Route(), l.PeerFamily())
	}
	if err := controlFrame(ctx, l, 3, 7); err != nil {
		t.Fatal(err)
	}
	l.Release()
	closeManager(t, m)
	if fds := driver.observe(); len(fds) != 1 || !fds[0].closed() {
		t.Fatal("native winner FD leaked")
	}
}
