//go:build linux

package tcp

import (
	"net"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// withUserTimeout — копия dialer, выставляющая TCP_USER_TIMEOUT каждому исходящему сокету (Linux и Android:
// GOOS=android собирается и с тегом linux). Прежний Control вызывающего сохраняется.
func withUserTimeout(d *net.Dialer, timeout time.Duration) *net.Dialer {
	c := *d
	prev := d.Control
	ms := int(timeout / time.Millisecond)
	c.Control = func(network, address string, raw syscall.RawConn) error {
		if prev != nil {
			if err := prev(network, address, raw); err != nil {
				return err
			}
		}
		var serr error
		if err := raw.Control(func(fd uintptr) {
			serr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, ms)
		}); err != nil {
			return err
		}
		return serr
	}
	return &c
}
