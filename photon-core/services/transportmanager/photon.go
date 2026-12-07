package transportmanager

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"time"

	tcpadapter "github.com/wiloris/photon/photon-core/adapters/tcp"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/servertrust"
)

const photonQUICALPN = "photon-quic-v1"

type PhotonSocketConfig struct {
	Host                           string
	TCPPort, QUICPort              uint16
	TCPLimits                      tcpadapter.Limits
	QUICKeepAlive, QUICIdleTimeout time.Duration
	TLS                            *tls.Config
	// A pinned profile supplies exactly the policy that the caller uses
	// in Photon (VerifyConnection bound to the selected route address).
	// It is mutually exclusive with TLS. DNS is disabled in this mode.
	PinnedAddresses []netip.Addr
	PinnedTLS       func(netip.Addr) (*tls.Config, error)
}

// NewPhotonSocketDriver uses Photon ALPNs and bidirectional streams on
// both transports. It does not negotiate an application role. New still
// requires a trust gate and a separate Probe/Activation implementation.
func NewPhotonSocketDriver(cfg PhotonSocketConfig) (*SocketDriver, error) {
	pinned := cfg.PinnedTLS != nil
	if cfg.Host == "" || cfg.QUICPort == 0 || cfg.TCPPort == 0 ||
		cfg.QUICKeepAlive < 0 || cfg.QUICIdleTimeout < 0 ||
		pinned != (len(cfg.PinnedAddresses) != 0) || pinned == (cfg.TLS != nil) ||
		cfg.TLS != nil && cfg.TLS.InsecureSkipVerify {
		return nil, errors.New("invalid Photon socket configuration")
	}
	addresses := make([]netip.Addr, 0, len(cfg.PinnedAddresses))
	for _, address := range cfg.PinnedAddresses {
		if !address.IsValid() || address.IsUnspecified() {
			return nil, ErrProtocol
		}
		addresses = append(addresses, address.Unmap())
	}
	cfg.PinnedAddresses = addresses
	if cfg.TLS != nil {
		cfg.TLS = cfg.TLS.Clone()
	}
	return &SocketDriver{
		host: cfg.Host, port: strconv.Itoa(int(cfg.QUICPort)),
		photon: &cfg,
	}, nil
}

func (d *SocketDriver) allowNativeTCP() bool {
	return d.photon == nil || d.photon.PinnedTLS == nil
}

func (d *SocketDriver) routeTLS(route Route, target Target) (*tls.Config, error) {
	if d.photon == nil {
		return d.tlsConfig, nil
	}
	cfg := d.photon.TLS
	if d.photon.PinnedTLS != nil {
		if !slices.Contains(d.photon.PinnedAddresses, target.Address) {
			return nil, ErrTrustScope
		}
		pinned, err := d.photon.PinnedTLS(target.Address)
		if err != nil {
			return nil, trustError(err)
		}
		if pinned == nil || pinned.VerifyConnection == nil {
			return nil, ErrTrustScope
		}
		cfg = pinned
	}
	c := cfg.Clone()
	if c.ServerName == "" {
		c.ServerName = d.host
	}
	c.MinVersion, c.MaxVersion = tls.VersionTLS13, tls.VersionTLS13
	alpn := photonQUICALPN
	if route.Transport == TCP {
		alpn = tcpadapter.ALPN
	}
	c.NextProtos = []string{alpn}
	return c, nil
}

func trustError(err error) error {
	var chain *servertrust.ChainError
	if errors.As(err, &chain) {
		return errors.Join(ErrTrustScope, err)
	}
	return err
}

type photonTCPChannel struct {
	conn   *tls.Conn
	socket *ownedTCP
	mux    *tcpadapter.Conn
	limits tcpadapter.Limits
}

func (c *photonTCPChannel) prepare() error {
	mux, err := tcpadapter.AdoptVerifiedClient(c.conn, ports.Endpoint(c.conn.RemoteAddr().String()), c.limits)
	c.mux = mux
	return err
}

func (c *photonTCPChannel) peerIP() netip.Addr {
	return tcpPeer(c.conn)
}

func (c *photonTCPChannel) Done() <-chan struct{} {
	if c.mux == nil {
		return nil
	}
	return c.mux.Done()
}

func (c *photonTCPChannel) Close() error {
	err := c.socket.Close()
	if c.mux != nil {
		_ = c.mux.Close()
	}
	return err
}

// ownedTCP retains the result of the actual FD close when either the mux
// or the candidate owns shutdown. A prior mux close may still be in flight.
type ownedTCP struct {
	net.Conn
	once sync.Once
	err  error
}

func (c *ownedTCP) Close() error {
	c.once.Do(func() { c.err = socketClose(c.Conn.Close()) })
	return c.err
}

func (c *photonTCPChannel) ExchangeControl(ctx context.Context, exchange func(io.ReadWriter) error) error {
	if c.mux == nil {
		return ErrProtocol
	}
	stream, err := c.mux.OpenStream(ctx)
	if err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = stream.(*tcpadapter.Stream).SetWriteDeadline(deadline)
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = stream.Abort()
		close(interrupted)
	})
	err = exchangeScoped(ctx, stream, exchange)
	if !stop() {
		<-interrupted
	}
	if cause := ctx.Err(); cause != nil {
		err = cause
	}
	if err != nil {
		_ = stream.Abort()
		return err
	}
	// Match session's request/reply contract: a validated response is
	// definitive even if closing the local halves fails afterward.
	_ = stream.Close()
	_ = stream.StopReceiving()
	return nil
}

// PhotonTLSState exposes TLS state to a protocol adapter for channel binding.
// Secure and trust verification precede all Probe and Activation calls.
func PhotonTLSState(channel Channel) (tls.ConnectionState, bool) {
	switch c := channel.(type) {
	case *photonTCPChannel:
		return c.conn.ConnectionState(), c.mux != nil
	case *quicChannel:
		if c.conn != nil && c.photon {
			return c.conn.ConnectionState().TLS, true
		}
	}
	return tls.ConnectionState{}, false
}

func (c *photonTCPChannel) Secure(ctx context.Context) (tls.ConnectionState, error) {
	state, err := secureTCP(ctx, c.conn, tcpadapter.ALPN)
	return state, trustError(err)
}

func resolveAddress(addresses []netip.Addr, route Route) (Target, error) {
	seen := make(map[netip.Addr]bool)
	for _, addr := range addresses {
		addr = addr.Unmap()
		if !addr.IsValid() || seen[addr] || (route.Family == IPv4) != addr.Is4() {
			continue
		}
		seen[addr] = true
		if len(seen)-1 == route.AddressIndex {
			return Target{Address: addr}, nil
		}
	}
	return Target{}, ErrCandidates
}

func exchangeScoped(ctx context.Context, stream io.ReadWriter, exchange func(io.ReadWriter) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	access := &exchangeIO{ctx: ctx, stream: stream}
	defer access.finish()
	return exchange(access)
}
