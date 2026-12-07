package dispatcher

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	tcpadapter "github.com/wiloris/photon/photon-core/adapters/tcp"
	"github.com/wiloris/photon/photon-core/servertrust"
	"github.com/wiloris/photon/photon-core/services/transportmanager"
)

type managedTransportOnly struct {
	*transportmanager.SocketDriver
	transport transportmanager.Transport
}

func (d managedTransportOnly) Resolve(ctx context.Context, n transportmanager.NetworkSnapshot, r transportmanager.Route) (transportmanager.Target, error) {
	if r.Transport != d.transport {
		return transportmanager.Target{}, transportmanager.ErrCandidates
	}
	return d.SocketDriver.Resolve(ctx, n, r)
}

type trustTestProtocol struct {
	probes atomic.Int32
	alpn   string
}

func (p *trustTestProtocol) Probe(_ context.Context, ch transportmanager.Channel, q transportmanager.Challenge) (transportmanager.Reply, error) {
	state, ok := transportmanager.PhotonTLSState(ch)
	if !ok || state.NegotiatedProtocol != p.alpn {
		return transportmanager.Reply{}, transportmanager.ErrProtocol
	}
	p.probes.Add(1)
	return transportmanager.Reply{Challenge: q, Accepted: true}, nil
}

func (p *trustTestProtocol) Activate(_ context.Context, _ transportmanager.Channel, q transportmanager.Challenge) (transportmanager.Reply, error) {
	return transportmanager.Reply{Challenge: q, Accepted: true}, nil
}

func TestManagedPhotonUsesDispatcherTrust(t *testing.T) {
	pki := newPKI(t)
	addr := netip.MustParseAddr("127.0.0.1")
	for _, transport := range []transportmanager.Transport{transportmanager.TCP, transportmanager.QUIC} {
		for _, tc := range []struct {
			name, san, want string
			revoke          bool
		}{
			{name: "accepted", san: addr.String()},
			{name: "wrong-route-SAN", san: "127.0.0.2", want: servertrust.CodeAddr},
			{name: "revoked", san: addr.String(), revoke: true, want: servertrust.CodeRevoked},
		} {
			t.Run(string(transport)+"/"+tc.name, func(t *testing.T) {
				g := newTrustGuard(pki.opts(t))
				if tc.revoke {
					g.setState(servertrust.State{Revoked: map[string]bool{servertrust.KeyID(pki.Ib.cert): true}})
				}
				now := time.Now().Truncate(time.Second)
				cert := pki.leaf(t, pki.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(time.Hour), tc.san)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				port, alpn := acceptManagedTrustPeer(t, ctx, transport, cert)
				d, err := transportmanager.NewPhotonSocketDriver(transportmanager.PhotonSocketConfig{
					Host: "pinned.invalid", TCPPort: port, QUICPort: port,
					PinnedAddresses: []netip.Addr{addr},
					PinnedTLS: func(route netip.Addr) (*tls.Config, error) {
						return trustTLSConfig(&tls.Config{}, g, route.String()), nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				p := &trustTestProtocol{alpn: alpn}
				cfg := transportmanager.DefaultConfig()
				cfg.AddressesPerFamily = 1
				m, err := transportmanager.New(cfg, managedTransportOnly{d, transport}, func(_ context.Context, _ uint64, s tls.ConnectionState) error {
					if !g.state().TFloor.Equal(s.PeerCertificates[0].NotBefore) {
						return transportmanager.ErrTrustScope
					}
					return nil
				}, p)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := m.Close(ctx); err != nil {
						t.Error(err)
					}
				}()
				var dns atomic.Int32
				m.UpdateNetwork(transportmanager.NetworkSnapshot{Generation: 1, Complete: true, IPv4: true, IPv6: true,
					Resolve: func(context.Context, string) ([]netip.Addr, error) {
						dns.Add(1)
						return nil, errors.New("pinned route must not use DNS")
					},
				})
				l, err := m.Acquire(ctx, transportmanager.Scope{Role: "local-trust-test"})
				if tc.want == "" {
					if err != nil {
						t.Fatal(err)
					}
					l.Release()
					if p.probes.Load() != 1 {
						t.Fatal("successful pinned TLS did not reach Probe")
					}
				} else if !errors.Is(err, transportmanager.ErrTrustScope) || codeOf(err) != tc.want || p.probes.Load() != 0 {
					t.Fatalf("want terminal %s before Probe, got %v", tc.want, err)
				}
				if dns.Load() != 0 {
					t.Fatal("pinned driver resolved hostname")
				}
			})
		}
	}
}

func acceptManagedTrustPeer(t *testing.T, ctx context.Context, transport transportmanager.Transport, cert tls.Certificate) (uint16, string) {
	t.Helper()
	conf := &tls.Config{Certificates: []tls.Certificate{cert}}
	done := make(chan struct{})
	if transport == transportmanager.QUIC {
		const alpn = "photon-quic-v1"
		conf.NextProtos = []string{alpn}
		listener, err := quic.ListenAddr("127.0.0.1:0", conf, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close(); <-done })
		go func() {
			defer close(done)
			peer, err := listener.Accept(ctx)
			if err == nil {
				select {
				case <-ctx.Done():
				case <-peer.Context().Done():
				}
				_ = peer.CloseWithError(0, "")
			}
		}()
		return uint16(listener.Addr().(*net.UDPAddr).Port), alpn
	}
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close(); <-done })
	go func() {
		defer close(done)
		raw, err := listener.Accept()
		if err != nil {
			return
		}
		peer, err := tcpadapter.Server(ctx, raw, conf, tcpadapter.Limits{})
		if err == nil {
			select {
			case <-ctx.Done():
			case <-peer.Done():
			}
			_ = peer.Close()
		}
	}()
	return uint16(listener.Addr().(*net.TCPAddr).Port), tcpadapter.ALPN
}
