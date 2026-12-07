//go:build linux

package tcp

import (
	"crypto/tls"
	"net"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wiloris/photon/photon-core/ports"
)

// userTimeoutOf — TCP_USER_TIMEOUT сокета соединения в мс.
func userTimeoutOf(t *testing.T, c ports.Connection) int {
	t.Helper()
	tc, ok := c.(*Conn)
	if !ok {
		t.Fatalf("соединение не *Conn: %T", c)
	}
	raw := tc.conn
	if tl, ok := raw.(*tls.Conn); ok {
		raw = tl.NetConn()
	}
	sc, err := raw.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var v int
	var gerr error
	if err := sc.Control(func(fd uintptr) { v, gerr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT) }); err != nil {
		t.Fatal(err)
	}
	if gerr != nil {
		t.Fatal(gerr)
	}
	return v
}

// UserTimeout выставляет TCP_USER_TIMEOUT исходящему сокету; без него — значение ОС (0). Сам обрыв по
// неподтверждённым данным на loopback не воспроизвести без прав (ядро подтверждает всё) — проверен на устройстве.
func TestUserTimeoutSetOnDialedSocket(t *testing.T) {
	for _, tc := range []struct {
		ut   time.Duration
		want int
	}{{10 * time.Second, 10000}, {0, 0}} {
		p := newPairLimits(t, Limits{UserTimeout: tc.ut}, Limits{})
		if got := userTimeoutOf(t, p.client); got != tc.want {
			t.Fatalf("UserTimeout %v: TCP_USER_TIMEOUT сокета %d мс, ожидалось %d", tc.ut, got, tc.want)
		}
	}
}
