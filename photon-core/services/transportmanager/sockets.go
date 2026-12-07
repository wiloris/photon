package transportmanager

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"syscall"
	"time"

	quic "github.com/quic-go/quic-go"
	tcpadapter "github.com/wiloris/photon/photon-core/adapters/tcp"
)

// SocketDriver is isolated from dispatcher, session and production policy.
// hostname is the canonical TLS identity. An explicit IP never replaces it.
type SocketDriver struct {
	host, port string
	tlsConfig  *tls.Config
	photon     *PhotonSocketConfig
}

func NewSocketDriver(host string, port uint16, config *tls.Config) (*SocketDriver, error) {
	if host == "" || port == 0 || config == nil || config.InsecureSkipVerify || len(config.NextProtos) != 1 {
		return nil, errors.New("hostname, port, verified TLS config and one ALPN required")
	}
	c := config.Clone()
	c.ServerName = host
	c.MinVersion, c.MaxVersion = tls.VersionTLS13, tls.VersionTLS13
	return &SocketDriver{host: host, port: strconv.Itoa(int(port)), tlsConfig: c}, nil
}

func (d *SocketDriver) Resolve(ctx context.Context, n NetworkSnapshot, r Route) (Target, error) {
	if r.Family == NativeTCP {
		if !d.allowNativeTCP() {
			return Target{}, ErrCandidates
		}
		return Target{}, nil
	} // DNS runs inside DialContext on this route
	if d.photon != nil && d.photon.PinnedTLS != nil {
		return resolveAddress(d.photon.PinnedAddresses, r)
	}
	var addresses []netip.Addr
	var err error
	switch {
	case n.Resolve != nil:
		addresses, err = n.Resolve(ctx, d.host)
	default:
		addresses, err = net.DefaultResolver.LookupNetIP(ctx, "ip", d.host)
	}
	if err != nil {
		return Target{}, err
	}
	return resolveAddress(addresses, r)
}

func (d *SocketDriver) Open(ctx context.Context, n NetworkSnapshot, r Route, target Target) (Channel, error) {
	var control func(string, string, syscall.RawConn) error
	if n.Bind != nil {
		control = func(_, _ string, raw syscall.RawConn) error {
			var bindErr error
			err := raw.Control(func(fd uintptr) { bindErr = n.Bind(n.Handle, fd) })
			return errors.Join(err, bindErr)
		}
	}
	conf, err := d.routeTLS(r, target)
	if err != nil {
		return nil, err
	}
	port := d.port
	if d.photon != nil && r.Transport == TCP {
		port = strconv.Itoa(int(d.photon.TCPPort))
	}
	address := net.JoinHostPort(d.host, port)
	network := "tcp"
	if r.Family != NativeTCP {
		if !target.Address.IsValid() {
			return nil, ErrCandidates
		}
		address = net.JoinHostPort(target.Address.String(), port)
		network += strconv.Itoa(int(r.Family))
	}
	if r.Transport == TCP {
		dialer := &net.Dialer{Control: control}
		if d.photon != nil {
			dialer = tcpadapter.DialerWithUserTimeout(dialer, d.photon.TCPLimits.UserTimeout)
		}
		conn, err := dialer.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		if d.photon != nil {
			owned := &ownedTCP{Conn: conn}
			return &photonTCPChannel{
				conn:   tls.Client(owned, conf),
				socket: owned, limits: d.photon.TCPLimits,
			}, nil
		}
		return &tcpChannel{Conn: tls.Client(conn, conf), alpn: conf.NextProtos[0], control: make(chan struct{}, 1)}, nil
	}
	if r.Transport != QUIC || !target.Address.IsValid() {
		return nil, ErrCandidates
	}
	listener := net.ListenConfig{Control: control}
	bind := "0.0.0.0:0"
	if r.Family == IPv6 {
		bind = "[::]:0"
	}
	socket, err := listener.ListenPacket(ctx, "udp"+strconv.Itoa(int(r.Family)), bind)
	if err != nil {
		return nil, err
	}
	udpPort, _ := strconv.Atoi(port)
	quicConfig := quic.Config{InitialPacketSize: 1200}
	if d.photon != nil {
		quicConfig.KeepAlivePeriod = d.photon.QUICKeepAlive
		quicConfig.MaxIdleTimeout = d.photon.QUICIdleTimeout
	}
	return &quicChannel{socket: socket, transport: &quic.Transport{Conn: socket, ConnectionIDLength: 4},
		remote: net.UDPAddrFromAddrPort(netip.AddrPortFrom(target.Address, uint16(udpPort))), config: conf, quicConfig: quicConfig, photon: d.photon != nil}, nil
}

type tcpChannel struct {
	*tls.Conn
	alpn    string
	control chan struct{}
	broken  bool // guarded by control
}

func (c *tcpChannel) Secure(ctx context.Context) (tls.ConnectionState, error) {
	return secureTCP(ctx, c.Conn, c.alpn)
}

func secureTCP(ctx context.Context, conn *tls.Conn, alpn string) (tls.ConnectionState, error) {
	err := conn.HandshakeContext(ctx)
	state := conn.ConnectionState()
	if err == nil && state.NegotiatedProtocol != alpn {
		return state, ErrProtocol
	}
	return state, err
}

func (c *tcpChannel) ExchangeControl(ctx context.Context, exchange func(io.ReadWriter) error) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.control <- struct{}{}:
	}
	defer func() { <-c.control }()
	if c.broken {
		return ErrChannelLost
	}
	var access *exchangeIO
	err := exchangeWithContext(ctx, c.Conn, func(stream io.ReadWriter) error {
		access = &exchangeIO{ctx: ctx, stream: stream}
		defer access.finish()
		return exchange(access)
	})
	if err != nil && access != nil && access.used {
		// A partial byte-stream exchange can leave framing ambiguous. Fence
		// it before handing the serialization token to the next exchange.
		c.broken = true
		return errors.Join(ErrChannelLost, err)
	}
	return err
}

type exchangeIO struct {
	mu     sync.Mutex
	ctx    context.Context
	stream io.ReadWriter
	used   bool
}

func (s *exchangeIO) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stream == nil {
		return 0, ErrClosed
	}
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	s.used = true
	return s.stream.Read(p)
}

func (s *exchangeIO) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stream == nil {
		return 0, ErrClosed
	}
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	s.used = true
	return s.stream.Write(p)
}

func (s *exchangeIO) finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stream = nil
}

func (c *tcpChannel) peerIP() netip.Addr {
	return tcpPeer(c.Conn)
}

func tcpPeer(conn *tls.Conn) netip.Addr {
	return conn.RemoteAddr().(*net.TCPAddr).AddrPort().Addr().Unmap()
}

func (c *tcpChannel) Done() <-chan struct{} { return nil }
func (c *tcpChannel) Close() error          { return socketClose(c.NetConn().Close()) }

func socketClose(err error) error {
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

type quicChannel struct {
	socket     net.PacketConn
	transport  *quic.Transport
	remote     *net.UDPAddr
	config     *tls.Config
	quicConfig quic.Config
	conn       quic.Connection
	photon     bool
}

func (c *quicChannel) Secure(ctx context.Context) (tls.ConnectionState, error) {
	var err error
	c.conn, err = c.transport.Dial(ctx, c.remote, c.config, &c.quicConfig)
	if err != nil {
		return tls.ConnectionState{}, trustError(err)
	}
	state := c.conn.ConnectionState().TLS
	if state.NegotiatedProtocol != c.config.NextProtos[0] {
		return state, ErrProtocol
	}
	return state, nil
}

func (c *quicChannel) ExchangeControl(ctx context.Context, exchange func(io.ReadWriter) error) error {
	stream, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return err
	}
	defer stream.CancelRead(0)
	if err = exchangeWithContext(ctx, stream, func(rw io.ReadWriter) error {
		return exchangeScoped(ctx, rw, exchange)
	}); err != nil {
		stream.CancelWrite(0)
		return err
	}
	closeErr := stream.Close()
	if c.photon {
		// After the response the Photon peer may already have canceled
		// its receive half. A late FIN cannot invalidate a parsed reply.
		return nil
	}
	return closeErr
}

type deadlineStream interface {
	io.ReadWriter
	SetDeadline(time.Time) error
}

func exchangeWithContext(ctx context.Context, stream deadlineStream, exchange func(io.ReadWriter) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := stream.SetDeadline(deadline); err != nil {
			return err
		}
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = stream.SetDeadline(time.Now())
		close(interrupted)
	})
	err := exchange(stream)
	if !stop() {
		<-interrupted
	}
	_ = stream.SetDeadline(time.Time{})
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	return err
}

func (c *quicChannel) peerIP() netip.Addr { return c.remote.AddrPort().Addr().Unmap() }

func (c *quicChannel) Done() <-chan struct{} {
	if c.conn == nil {
		return nil
	}
	return c.conn.Context().Done()
}

func (c *quicChannel) Close() error {
	if c.conn != nil {
		_ = c.conn.CloseWithError(0, "")
	}
	err := c.transport.Close()
	return errors.Join(err, socketClose(c.socket.Close()))
}
