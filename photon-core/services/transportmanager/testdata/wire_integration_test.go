// Run this explicit test file from the Photon Backend module with go test.
// The Core module does not depend on Backend.
package wireintegration

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	tcp "github.com/wiloris/photon/photon-core/adapters/tcp"
	"github.com/wiloris/photon/photon-core/services/session"
	tm "github.com/wiloris/photon/photon-core/services/transportmanager"
	"github.com/wiloris/photon-server/gateway/wire"
)

type testAuth struct{}

func (testAuth) Authenticate(token string) (wire.Principal, error) {
	if token != "loopback-fixture" {
		return wire.Principal{}, errors.New("unknown fixture")
	}
	return wire.Principal{UserID: "test"}, nil
}

type testEcho struct{ calls atomic.Int32 }

func (e *testEcho) Handle(_ context.Context, principal wire.Principal, action int32, data json.RawMessage) wire.Response {
	e.calls.Add(1)
	if principal.UserID != "test" || action != 0 {
		return wire.Response{Error: "invalid fixture action"}
	}
	return wire.Response{OK: true, Data: data}
}

// The actual Backend action wire uses its test-token authenticator here.
// The fixture has no device, user data or stateful actions.
type wireProtocol struct {
	alpn     string
	probed   tm.Channel
	exported []byte
}

func (p *wireProtocol) Probe(ctx context.Context, c tm.Channel, q tm.Challenge) (tm.Reply, error) {
	state, ok := tm.PhotonTLSState(c)
	if !ok || state.NegotiatedProtocol != p.alpn {
		return tm.Reply{}, tm.ErrProtocol
	}
	binding, err := state.ExportKeyingMaterial("photon-loopback-test", nil, 32)
	if err != nil {
		return tm.Reply{}, err
	}
	if q.Role != "action" {
		return tm.Reply{}, tm.ErrNotReady
	}
	p.probed, p.exported = c, binding
	got, err := exchange(ctx, c.(tm.ControlChannel),
		map[string]string{"session_token": "loopback-fixture"},
		map[string]any{"mode": q.Role, "protocol_version": session.ProtocolVersion},
	)
	if err != nil || string(got) != `{"status":"ready"}` {
		return tm.Reply{}, errors.Join(tm.ErrNotReady, err)
	}
	return tm.Reply{Challenge: q, Accepted: true}, nil
}

func (p *wireProtocol) Activate(ctx context.Context, c tm.Channel, q tm.Challenge) (tm.Reply, error) {
	state, ok := tm.PhotonTLSState(c)
	if !ok || c != p.probed {
		return tm.Reply{}, tm.ErrProtocol
	}
	binding, err := state.ExportKeyingMaterial("photon-loopback-test", nil, 32)
	if err != nil || !bytes.Equal(binding, p.exported) {
		return tm.Reply{}, errors.Join(tm.ErrProtocol, err)
	}
	return tm.Reply{Challenge: q, Accepted: true}, checkEcho(ctx, c.(tm.ControlChannel), q.Nonce)
}

type exchanger interface {
	ExchangeControl(context.Context, func(io.ReadWriter) error) error
}

func exchange(ctx context.Context, c exchanger, a, b any) (out json.RawMessage, err error) {
	err = c.ExchangeControl(ctx, func(rw io.ReadWriter) error {
		enc := json.NewEncoder(rw)
		if err := enc.Encode(a); err != nil {
			return err
		}
		if err := enc.Encode(b); err != nil {
			return err
		}
		var reply struct {
			OK    bool
			Error string
			Data  json.RawMessage
		}
		if err := json.NewDecoder(io.LimitReader(rw, 4096)).Decode(&reply); err != nil {
			return err
		}
		if !reply.OK {
			return errors.New(reply.Error)
		}
		out = reply.Data
		return nil
	})
	return out, err
}

func checkEcho(ctx context.Context, c exchanger, nonce uint64) error {
	got, err := exchange(ctx, c, map[string]int{"action": 0}, nonce)
	if err != nil {
		return err
	}
	var echo uint64
	if err := json.Unmarshal(got, &echo); err != nil || echo != nonce {
		return errors.Join(tm.ErrProtocol, err)
	}
	return nil
}

type onlyTransport struct {
	*tm.SocketDriver
	transport tm.Transport
}

func (d onlyTransport) Resolve(ctx context.Context, n tm.NetworkSnapshot, r tm.Route) (tm.Target, error) {
	if r.Transport != d.transport {
		return tm.Target{}, tm.ErrCandidates
	}
	return d.SocketDriver.Resolve(ctx, n, r)
}

func TestManagedPhotonWire(t *testing.T) {
	for _, transport := range []tm.Transport{tm.TCP, tm.QUIC} {
		t.Run(string(transport), func(t *testing.T) {
			serverTLS, clientTLS := testPKI(t)
			handler := &testEcho{}
			server, err := wire.New(wire.Config{
				Listen: "127.0.0.1:0", ListenTCP: "127.0.0.1:0",
				TLS: serverTLS, Auth: testAuth{}, Handler: handler,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := server.Listen(); err != nil {
				t.Fatal(err)
			}
			serve := make(chan error, 1)
			go func() { serve <- server.Serve() }()
			t.Cleanup(func() {
				_ = server.Close()
				<-serve
			})
			driver, err := tm.NewPhotonSocketDriver(tm.PhotonSocketConfig{
				Host: "127.0.0.1", TLS: clientTLS,
				TCPPort:  uint16(server.TCPAddr().(*net.TCPAddr).Port),
				QUICPort: uint16(server.Addr().(*net.UDPAddr).Port),
			})
			if err != nil {
				t.Fatal(err)
			}
			alpn := wire.ALPN
			if transport == tm.TCP {
				alpn = tcp.ALPN
			}
			p := &wireProtocol{alpn: alpn}
			cfg := tm.DefaultConfig()
			cfg.AddressesPerFamily = 1
			m, err := tm.New(cfg, onlyTransport{driver, transport}, func(_ context.Context, _ uint64, s tls.ConnectionState) error {
				if len(s.VerifiedChains) == 0 || s.NegotiatedProtocol != alpn {
					return tm.ErrTrustScope
				}
				return nil
			}, p)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err := m.Close(ctx); err != nil {
					t.Error(err)
				}
			})
			m.UpdateNetwork(tm.NetworkSnapshot{Generation: 1, Complete: true, IPv4: true,
				Resolve: func(context.Context, string) ([]netip.Addr, error) {
					return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
				},
			})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			a, err := m.Acquire(ctx, tm.Scope{Role: "action"})
			if err != nil {
				t.Fatal(err)
			}
			defer a.Release()
			b, err := m.Acquire(ctx, tm.Scope{Role: "action"})
			if err != nil {
				t.Fatal(err)
			}
			defer b.Release()
			// Compare with the isolated driver using one ALPN. TCP reaches
			// TLS but cannot send raw JSON as a Photon multiplex frame.
			// QUIC speaking the TCP ALPN must not get through TLS.
			port := server.TCPAddr().(*net.TCPAddr).Port
			if transport == tm.QUIC {
				port = server.Addr().(*net.UDPAddr).Port
			}
			legacyTLS := clientTLS.Clone()
			legacyTLS.NextProtos = []string{tcp.ALPN}
			legacy, err := tm.NewSocketDriver("127.0.0.1", uint16(port), legacyTLS)
			if err != nil {
				t.Fatal(err)
			}
			legacyChannel, err := legacy.Open(ctx, tm.NetworkSnapshot{}, tm.Route{Transport: transport, Family: tm.IPv4},
				tm.Target{Address: netip.MustParseAddr("127.0.0.1")})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = legacyChannel.Close() }()
			if _, err := legacyChannel.Secure(ctx); transport == tm.QUIC {
				var qerr *quic.TransportError
				if !errors.As(err, &qerr) || qerr.ErrorCode != 0x178 {
					t.Fatalf("want QUIC TLS alert no_application_protocol: %v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				_, err = exchange(ctx, legacyChannel.(tm.ControlChannel),
					map[string]string{"session_token": "loopback-fixture"}, map[string]string{"mode": "action"})
				if err == nil || ctx.Err() != nil {
					t.Fatalf("raw TLS without Photon framing unexpectedly delivered a reply: %v", err)
				}
			}

			entered := make(chan struct{})
			finished := make(chan error, 1)
			go func() {
				finished <- a.ExchangeControl(ctx, func(rw io.ReadWriter) error {
					close(entered)
					_, err := rw.Read(make([]byte, 1))
					return err
				})
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			a.Release()
			select {
			case err := <-finished:
				if err == nil {
					t.Fatal("released exchange completed")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := checkEcho(ctx, b, 975); err != nil || handler.calls.Load() != 2 {
				t.Fatalf("wire echo after stream release: %v, handler calls %d", err, handler.calls.Load())
			}

		})
	}
}

func testPKI(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}},
		&tls.Config{RootCAs: roots}
}
