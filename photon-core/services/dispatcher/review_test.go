package dispatcher

import (
	"context"
	"crypto/tls"
	"net"
	"strings"
	"testing"
	"time"
)

// Независимая проверка (ветка claude/photon-trust-review). Каждый тест здесь падал на 2865c73.

// R3: часы клиента отведены назад (подмена NTP атакующим на маршруте, который же блокирует новые утверждения):
// по настенным часам утверждение «свежо» бесконечно. В пределах процесса срок отсчитывается и по монотонным
// часам — отвод настенных его не продлевает.
func TestReview_ClockRollbackDoesNotExtendFreshness(t *testing.T) {
	p := newPKI(t)
	g := newTrustGuard(p.opts(t))
	wall := time.Now()
	g.now = func() time.Time { return wall }
	freshenGuard(t, g, p) // утверждение на 48 ч
	if err := g.freshErr(); err != nil {
		t.Fatalf("сразу после принятия: %v", err)
	}
	// Прошло 49 ч по монотонным часам, настенные стоят (отведены назад).
	g.since = func(time.Time) time.Duration { return 49 * time.Hour }
	if err := g.freshErr(); err == nil {
		t.Fatal("свежесть продлена отводом настенных часов")
	}
}

// R4: соединение, открытое мимо action-сессии и подписки (медиа 815/816, регистрация 830 — d.tr напрямую),
// тоже закрывается при истечении свежести: цикл обновления запускается любым доверенным подключением.
func TestReview_ExpiryClosesConnectionsOutsideActionSession(t *testing.T) {
	p := newPKI(t)
	p.freshTTL = 3 * time.Second
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = v1(t, p) })
	d := trustDispatcher(t, p, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := d.tr.Connect(ctx, d.cfg.Endpoint) // как mediaFileAction и deviceEnroll
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	b.set(func(b *trustBridge) { b.noFresh = true })
	deadline := time.Now().Add(10 * time.Second)
	for d.guard.liveConns() != 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if n := d.guard.liveConns(); n != 0 {
		t.Fatalf("после истечения свежести открыто %d соединений вне action-сессии", n)
	}
}

// leafIPs — лист I_bridge с IP SAN ips.
func leafIPs(t *testing.T, p *tpki, ips ...string) tls.Certificate {
	var nips []net.IP
	for _, s := range ips {
		nips = append(nips, net.ParseIP(s))
	}
	now := time.Now()
	l := mkCert(t, "leaf", false, now.Add(-time.Hour), now.Add(48*time.Hour), tOIDBridge, nips, p.Ib)
	return tls.Certificate{Certificate: [][]byte{l.cert.Raw, p.Ib.cert.Raw}, PrivateKey: l.key, Leaf: l.cert}
}

// freePortBoth — порт, свободный и на 127.0.0.1, и на ::1 (UDP и TCP), чтобы все ступени лестницы шли на один порт.
func freePortBoth(t *testing.T) string {
	for i := 0; i < 50; i++ {
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		_, port, _ := net.SplitHostPort(pc.LocalAddr().String())
		pc.Close()
		ok := true
		for _, a := range []string{"[::1]:" + port, "127.0.0.1:" + port} {
			if l, err := net.Listen("tcp", a); err != nil {
				ok = false
			} else {
				l.Close()
			}
			if u, err := net.ListenPacket("udp", a); err != nil {
				ok = false
			} else {
				u.Close()
			}
		}
		if ok {
			return port
		}
	}
	t.Fatal("нет общего свободного порта")
	return ""
}

func ladderAt(t *testing.T, p *tpki, port string) *Dispatcher {
	raw := `{"bridge":{"endpoint":"point.invalid:` + port + `","addresses":["127.0.0.1","::1"],"session_token":"sid","tcp_port":` + port +
		`,"connect_timeout_ms":4000,"call_timeout_ms":3000,"route_timeout_ms":400,"tls":{"trust":` + p.trustJSON() + `}}}`
	cfg, err := ParseConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	cfg.TrustRefresh = time.Hour
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	freshen(t, d, p)
	return d
}

// Ступени IPv6 на настоящих сокетах (::1): прежде лестница испытывалась только по 127.0.0.1.
func TestReview_LadderIPv6Order(t *testing.T) {
	p := newPKI(t)
	both := leafIPs(t, p, "127.0.0.1", "::1")

	// 1. На ::1 QUIC нет — IPv6 QUIC недоступен, выбран IPv4 QUIC.
	port := freePortBoth(t)
	startTrustBridgeAt(t, both, "127.0.0.1:"+port)
	d := ladderAt(t, p, port)
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("IPv4 QUIC после недоступного IPv6: %v", err)
	}
	if r := selectedRoute(t, d); r.TransportName != "quic" || !strings.HasPrefix(string(r.Endpoint), "127.0.0.1:") {
		t.Fatalf("выбран %s, want quic 127.0.0.1", r)
	}

	// 2. QUIC нет нигде; TCP и на ::1, и на 127.0.0.1 — IPv6 TCP раньше IPv4 TCP.
	port = freePortBoth(t)
	t6 := startTCPBridgeAt(t, both, "[::1]:"+port)
	t4 := startTCPBridgeAt(t, both, "127.0.0.1:"+port)
	d = ladderAt(t, p, port)
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("IPv6 TCP: %v", err)
	}
	if r := selectedRoute(t, d); r.TransportName != "tcp" || !strings.HasPrefix(string(r.Endpoint), "[::1]:") {
		t.Fatalf("выбран %s, want tcp ::1", r)
	}
	if n := t4.rawAccepts.Load(); n != 0 {
		t.Fatalf("IPv4 TCP пробовался при рабочем IPv6 TCP: %d", n)
	}
	_ = t6
}

// Отказ доверия на ступени IPv6 (лист без ::1 в SAN) — стоп: ни IPv4 QUIC, ни TCP не пробуются, хотя там
// рабочие серверы с годным листом.
func TestReview_LadderIPv6TrustFailureStops(t *testing.T) {
	p := newPKI(t)
	port := freePortBoth(t)
	only4 := leafIPs(t, p, "127.0.0.1")
	q6, _ := startTrustBridgeAt(t, only4, "[::1]:"+port)
	q4, _ := startTrustBridgeAt(t, leafIPs(t, p, "127.0.0.1", "::1"), "127.0.0.1:"+port)
	tcp4 := startTCPBridgeAt(t, leafIPs(t, p, "127.0.0.1", "::1"), "127.0.0.1:"+port)
	d := ladderAt(t, p, port)
	_, err := d.SendAction(211, []byte(`{}`))
	if err == nil || Classify(err) != ClassUntrustedServer {
		t.Fatalf("отказ доверия на IPv6: %v (класс %v)", err, Classify(err))
	}
	if _, a := q4.counts(); a != 0 {
		t.Fatalf("после отказа доверия на IPv6 установлено %d соединений IPv4 QUIC", a)
	}
	if n := tcp4.rawAccepts.Load(); n != 0 {
		t.Fatalf("после отказа доверия на IPv6 TCP-подключений: %d", n)
	}
	_ = q6
}
