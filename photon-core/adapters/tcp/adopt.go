package tcp

import (
	"crypto/tls"
	"net"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// AdoptVerifiedClient starts the existing Photon multiplexer on an
// already authenticated TLS connection. The caller is responsible for
// certificate policy and owns the TLS connection if this call fails.
func AdoptVerifiedClient(conn *tls.Conn, endpoint ports.Endpoint, limits Limits) (*Conn, error) {
	state := conn.ConnectionState()
	if !state.HandshakeComplete {
		return nil, ErrNoTLS
	}
	if err := checkState(state); err != nil {
		return nil, err
	}
	return newConn(conn, endpoint, true, limits), nil
}

// DialerWithUserTimeout applies the same platform TCP timeout as the
// existing adapter, without replacing the caller's network binding.
func DialerWithUserTimeout(dialer *net.Dialer, timeout time.Duration) *net.Dialer {
	if timeout <= 0 {
		return dialer
	}
	return withUserTimeout(dialer, timeout)
}
