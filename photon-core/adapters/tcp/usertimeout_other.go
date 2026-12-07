//go:build !linux

package tcp

import (
	"net"
	"time"
)

// withUserTimeout — на этой ОС TCP_USER_TIMEOUT не выставляется: мёртвый путь обнаруживается сроком простоя.
func withUserTimeout(d *net.Dialer, _ time.Duration) *net.Dialer { return d }
