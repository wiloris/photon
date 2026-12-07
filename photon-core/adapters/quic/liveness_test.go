package quic

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/wiloris/photon/photon-core/ports"
)

// udpRelay — посредник клиент ↔ сервер; dead — молча отбрасывать все пакеты в обе стороны (тихо зависший путь:
// ни закрытия, ни ошибок — соединение формально живо).
type udpRelay struct {
	conn   *net.UDPConn
	server *net.UDPAddr
	dead   atomic.Bool
	mu     sync.Mutex
	client *net.UDPAddr
}

func newUDPRelay(t *testing.T, server string) *udpRelay {
	t.Helper()
	sa, err := net.ResolveUDPAddr("udp", server)
	if err != nil {
		t.Fatal(err)
	}
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	up, err := net.DialUDP("udp", nil, sa)
	if err != nil {
		t.Fatal(err)
	}
	r := &udpRelay{conn: c, server: sa}
	go func() { // клиент → сервер
		buf := make([]byte, 65535)
		for {
			n, from, err := c.ReadFromUDP(buf)
			if err != nil {
				return
			}
			r.mu.Lock()
			r.client = from
			r.mu.Unlock()
			if !r.dead.Load() {
				_, _ = up.Write(buf[:n])
			}
		}
	}()
	go func() { // сервер → клиент
		buf := make([]byte, 65535)
		for {
			n, err := up.Read(buf)
			if err != nil {
				return
			}
			r.mu.Lock()
			to := r.client
			r.mu.Unlock()
			if to != nil && !r.dead.Load() {
				_, _ = c.WriteToUDP(buf[:n], to)
			}
		}
	}()
	t.Cleanup(func() { _ = c.Close(); _ = up.Close() })
	return r
}

func (r *udpRelay) addr() string { return r.conn.LocalAddr().String() }

// dialViaRelay — соединение клиента через посредника; сервер держит соединение открытым и ничего не шлёт.
func dialViaRelay(t *testing.T, cfg Config) (ports.Connection, *udpRelay) {
	t.Helper()
	srv := newTestServer(t, func(c quicgo.Connection) { <-c.Context().Done() })
	relay := newUDPRelay(t, srv.addr)
	cfg.TLSConfig = srv.clientTLS()
	tr := New(cfg)
	t.Cleanup(func() { _ = tr.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := tr.Connect(ctx, ports.Endpoint(relay.addr()))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, relay
}

// died — закрылось ли соединение (AcceptStream вернул ошибку), и когда.
func died(conn ports.Connection) <-chan time.Time {
	ch := make(chan time.Time, 1)
	go func() {
		_, _ = conn.AcceptStream(context.Background())
		ch <- time.Now()
	}()
	return ch
}

// Объявленный клиентом срок простоя при keep-alive: живой путь соединение держит дольше срока простоя, тихо
// зависший — обрывает не позже срока простоя (с запасом на таймеры).
func TestMaxIdleTimeoutDetectsSilentPath(t *testing.T) {
	conn, relay := dialViaRelay(t, Config{KeepAlivePeriod: 100 * time.Millisecond, MaxIdleTimeout: 600 * time.Millisecond})
	d := died(conn)
	select {
	case <-d:
		t.Fatal("живое соединение с keep-alive оборвалось раньше срока")
	case <-time.After(1500 * time.Millisecond): // больше двух сроков простоя: keep-alive держит соединение
	}
	relay.dead.Store(true)
	t0 := time.Now()
	select {
	case at := <-d:
		if el := at.Sub(t0); el > 1500*time.Millisecond {
			t.Fatalf("тихо зависший путь обнаружен через %v при сроке простоя 600 мс", el)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("тихо зависший путь не обнаружен за 5 с при сроке простоя 600 мс")
	}
}

// Без объявленного срока (поведение до изменения) тихо зависший путь за то же время не обнаруживается: срок простоя
// quic-go по умолчанию — 30 с. Испытание показывает, что обнаружение даёт именно MaxIdleTimeout.
func TestWithoutMaxIdleTimeoutSilentPathOutlivesShortWindow(t *testing.T) {
	conn, relay := dialViaRelay(t, Config{KeepAlivePeriod: 100 * time.Millisecond})
	d := died(conn)
	relay.dead.Store(true)
	select {
	case <-d:
		t.Fatal("без MaxIdleTimeout соединение оборвалось за 3 с — ожидался срок по умолчанию (30 с)")
	case <-time.After(3 * time.Second):
	}
}
