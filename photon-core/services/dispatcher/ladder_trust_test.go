package dispatcher

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	tcpadapter "github.com/wiloris/photon/photon-core/adapters/tcp"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/servertrust"
	"github.com/wiloris/photon/photon-core/services/autodial"
)

// Лестница с ServerTrust на настоящих сокетах (docs/transport-trust.md §2, §3): QUIC и TLS поверх TCP,
// листы тестовой PKI, фальшивый Bridge на обоих транспортах. Ключевые свойства: TCP-ступень проверяется
// тем же ServerTrust, что и QUIC; отказ доверия на любой ступени — стоп, а не переход; статус доверия
// приходит по TCP, когда UDP закрыт.

// tcpBridge — тот же провод, что у trustBridge (trust_status_test.go), но поверх TLS+TCP. rawAccepts —
// принятые TCP-сокеты (до рукопожатия): ноль означает, что клиент к TCP не подходил вовсе.
type tcpBridge struct {
	*trustBridge
	port       string
	rawAccepts atomic.Int32
}

func startTCPBridge(t *testing.T, cert tls.Certificate) *tcpBridge {
	return startTCPBridgeAt(t, cert, "127.0.0.1:0")
}

// startTCPBridgeAt — фальшивый Bridge на TLS поверх TCP по адресу listen.
func startTCPBridgeAt(t *testing.T, cert tls.Certificate, listen string) *tcpBridge {
	t.Helper()
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	b := &tcpBridge{trustBridge: &trustBridge{}, port: port}
	conf := &tls.Config{Certificates: []tls.Certificate{cert}}
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			b.rawAccepts.Add(1)
			go func() {
				c, err := tcpadapter.Server(context.Background(), nc, conf, tcpadapter.Limits{})
				if err != nil {
					return
				}
				b.serve(c)
			}()
		}
	}()
	return b
}

func (b *tcpBridge) serve(c ports.Connection) {
	defer c.Close()
	ctx := context.Background()
	st, err := c.AcceptStream(ctx)
	if err != nil {
		return
	}
	dec := json.NewDecoder(st)
	var auth struct {
		Token string `json:"session_token"`
	}
	var mode struct {
		Mode string `json:"mode"`
	}
	if dec.Decode(&auth) != nil || dec.Decode(&mode) != nil {
		return
	}
	enc := json.NewEncoder(st)
	b.mu.Lock()
	status := b.status
	b.mu.Unlock()
	switch {
	case auth.Token == "" && mode.Mode == "trust_status":
		b.set(func(b *trustBridge) { b.trustCalls++ })
		if status == nil {
			_ = enc.Encode(map[string]any{"ok": false, "error": "trust_status_unavailable"})
		} else {
			_ = enc.Encode(map[string]any{"ok": true, "data": b.trustData(status)})
		}
		st.Close()
		time.Sleep(time.Second)
	case auth.Token == "sid" && mode.Mode == "action":
		b.set(func(b *trustBridge) { b.actionConns++ })
		_ = enc.Encode(map[string]any{"ok": true, "data": map[string]string{"status": "ready"}})
		st.Close()
		for {
			s, err := c.AcceptStream(ctx)
			if err != nil {
				return
			}
			go func() {
				d := json.NewDecoder(s)
				var h, p json.RawMessage
				if d.Decode(&h) == nil && d.Decode(&p) == nil {
					_ = json.NewEncoder(s).Encode(map[string]any{"ok": true, "data": map[string]string{}})
				}
				s.Close()
			}()
		}
	default:
		_ = enc.Encode(map[string]any{"ok": false, "error": "unauthorized"})
		st.Close()
		time.Sleep(200 * time.Millisecond)
	}
}

// closedUDPPort — номер порта, на котором заведомо нет UDP-слушателя: QUIC-ступени «недоступны».
func closedUDPPort(t *testing.T) string {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(pc.LocalAddr().String())
	pc.Close()
	return port
}

// ladderInstance — инстанс с trust; endpoint — QUIC-точка, tcpPort — TCP-ступень, extra — поля bridge.
func ladderInstance(t *testing.T, p *tpki, endpoint, tcpPort, extra string) *Dispatcher {
	t.Helper()
	raw := `{"bridge":{"endpoint":"` + endpoint + `","session_token":"sid","tcp_port":` + tcpPort +
		`,"connect_timeout_ms":4000,"call_timeout_ms":3000,"route_timeout_ms":400` + extra +
		`,"tls":{"trust":` + p.trustJSON() + `}}}`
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

func selectedRoute(t *testing.T, d *Dispatcher) autodial.Route {
	t.Helper()
	l, ok := d.tr.(*ladder)
	if !ok {
		t.Fatalf("транспорт инстанса не лестница: %T", d.tr)
	}
	r, ok := l.Selected(d.cfg.Endpoint)
	if !ok {
		t.Fatal("маршрут не выбран")
	}
	return r
}

// QUIC недоступен — действие идёт по TCP, и это фактически выбранный маршрут.
func TestLadderTrust_TCPWhenQUICUnavailable(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b := startTCPBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"))
	d := ladderInstance(t, p, "127.0.0.1:"+closedUDPPort(t), b.port, "")
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("действие через TCP-ступень: %v", err)
	}
	if r := selectedRoute(t, d); r.TransportName != "tcp" || r.Endpoint != ports.Endpoint("127.0.0.1:"+b.port) {
		t.Fatalf("выбран %v, want tcp 127.0.0.1:%s", r, b.port)
	}
	if _, action := b.counts(); action != 1 {
		t.Fatalf("action-соединений по TCP: %d", action)
	}
}

// TCP-ступень проверяется тем же ServerTrust, что и QUIC: чужой корень, лист другого IP — отказ с
// кодом, сервер не получает ни одного завершённого рукопожатия (сессии нет).
func TestLadderTrust_TCPRouteVerified(t *testing.T) {
	for _, c := range certCases() {
		t.Run(c.name, func(t *testing.T) {
			p := newPKI(t)
			b := startTCPBridgeP(t, p, c.cert(t, p))
			d := ladderInstance(t, p, "127.0.0.1:"+closedUDPPort(t), b.port, "")
			_, err := d.SendAction(211, []byte(`{}`))
			_, action := b.counts()
			if c.trusted {
				if err != nil || action != 1 {
					t.Fatalf("доверенный лист по TCP: err=%v action=%d", err, action)
				}
				return
			}
			if err == nil || action != 0 {
				t.Fatalf("недоверенный лист по TCP принят: err=%v action=%d", err, action)
			}
			if got := codeIn(err); got != c.wantCode {
				t.Fatalf("код %q, want %q: %v", got, c.wantCode, err)
			}
		})
	}
}

// Главное правило лестницы: отказ доверия на QUIC не переводит на TCP, хотя TCP-сервер с доверенным
// листом рядом и работает. TCP-сокет не открывается вовсе.
func TestLadderTrust_TrustFailureOnQUICDoesNotFallToTCP(t *testing.T) {
	now := time.Now()
	for _, c := range certCases()[1:] {
		t.Run(c.name, func(t *testing.T) {
			p := newPKI(t)
			q := countServer(t, "127.0.0.1", c.cert(t, p))
			b := startTCPBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"))
			d := ladderInstance(t, p, q.addr, b.port, "")
			_, err := d.SendAction(211, []byte(`{}`))
			if err == nil {
				t.Fatal("действие выполнено после отказа доверия на QUIC")
			}
			if got := codeIn(err); got != c.wantCode {
				t.Fatalf("код %q, want %q: %v", got, c.wantCode, err)
			}
			time.Sleep(200 * time.Millisecond)
			if n := b.rawAccepts.Load(); n != 0 {
				t.Fatalf("после отказа доверия лестница перешла на TCP: %d соединений", n)
			}
			if Classify(err) != ClassUntrustedServer {
				t.Fatalf("класс %v, want untrusted_server (ADR-137 п. 3)", Classify(err))
			}
		})
	}
}

// Статус доверия — через ту же лестницу: UDP закрыт, отзыв приходит по TCP, применяется, рвёт
// соединение, и переподключение (снова по TCP) отвергнуто revoked.
func TestLadderTrust_TrustStatusAndRevocationOverTCP(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	nb := now.Add(-2 * time.Hour).Truncate(time.Second)
	b := startTCPBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, nb, now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(tb *trustBridge) { tb.status = signedStatus(t, 1, now.Add(-time.Hour), nil, p.R1, p.R2) })
	d := ladderInstance(t, p, "127.0.0.1:"+closedUDPPort(t), b.port, "")

	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("первое действие: %v", err)
	}
	b.set(func(tb *trustBridge) {
		tb.status = signedStatus(t, 2, now.Add(23*time.Hour), []*tnode{p.Ib}, p.R1, p.R2)
	})
	if _, err := d.refreshTrust(context.Background()); err != nil && codeIn(err) != servertrust.CodeRevoked {
		t.Fatal(err)
	}
	st := waitVersion(t, d, 2)
	if !st.Revoked[servertrust.KeyID(p.Ib.cert)] {
		t.Fatalf("отзыв, полученный по TCP, не применён: %+v", st)
	}
	if trust, _ := b.counts(); trust == 0 {
		t.Fatal("статус получен не по TCP")
	}
	deadline := time.Now().Add(5 * time.Second)
	var err error
	// Соединение, прошедшее проверку до отзыва, рвётся на транспорте (trustGuard.connect): ближайшее
	// действие может получить connection lost, следующее подключение — revoked.
	for time.Now().Before(deadline) {
		if _, err = d.SendAction(211, []byte(`{}`)); codeIn(err) == servertrust.CodeRevoked {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if codeIn(err) != servertrust.CodeRevoked {
		t.Fatalf("после отзыва по TCP: %v, want revoked", err)
	}
	if _, action := b.counts(); action != 1 {
		t.Fatalf("action-соединений %d: после отзыва новое соединение установилось", action)
	}
	errs := make(chan error, 4)
	for range cap(errs) {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			conn, err := d.tr.Connect(ctx, d.cfg.Endpoint)
			if conn != nil {
				_ = conn.Close()
			}
			errs <- err
		}()
	}
	for range cap(errs) {
		if err := <-errs; codeIn(err) != servertrust.CodeRevoked {
			t.Fatalf("parallel connect accepted or misclassified a revoked issuer: %v", err)
		}
	}
}

// Имя в endpoint с bridge.addresses: DNS не участвует (имя .invalid не резолвится вообще), лестница идёт
// по адресам из конфигурации, проверка — по IP маршрута.
func TestLadderTrust_AddressesInsteadOfDNS(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b := startTCPBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"))
	d := ladderInstance(t, p, "bridge.invalid:"+closedUDPPort(t), b.port, `,"addresses":["127.0.0.1"]`)
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("действие по адресам точки: %v", err)
	}
	if r := selectedRoute(t, d); r.TransportName != "tcp" || !strings.HasPrefix(string(r.Endpoint), "127.0.0.1:") {
		t.Fatalf("выбран %v", r)
	}
}

// Все ступени недоступны — отказ «нет связи», не отказ доверия.
func TestLadderTrust_AllRoutesUnavailable(t *testing.T) {
	p := newPKI(t)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	_, tcpPort, _ := net.SplitHostPort(ln.Addr().String())
	ln.Close() // TCP-порт закрыт: отказ соединения
	d := ladderInstance(t, p, "127.0.0.1:"+closedUDPPort(t), tcpPort, "")
	_, err := d.SendAction(211, []byte(`{}`))
	var nr *autodial.ErrNoRoute
	if !errors.As(err, &nr) || nr.Stopped || len(nr.Attempts) != 2 {
		t.Fatalf("err = %v, want исчерпанную лестницу из двух ступеней (IPv4 QUIC, IPv4 TCP)", err)
	}
	var ce *servertrust.ChainError
	if errors.As(err, &ce) {
		t.Fatalf("недоступность выдана за отказ доверия: %v", err)
	}
	if Classify(err) != ClassNotConnected {
		t.Fatalf("класс %v, want not_connected", Classify(err))
	}
}

// trust вместе с подставленным транспортом — ошибка New, а не тихое отключение проверки.
func TestLadderTrust_TrustWithInjectedTransportRejected(t *testing.T) {
	p := newPKI(t)
	cfg, err := ParseConfig([]byte(`{"bridge":{"endpoint":"127.0.0.1:4443","tls":{"trust":` + p.trustJSON() + `}}}`))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Transport = newTransport(Config{}.withDefaults(), nil)
	defer cfg.Transport.Close()
	if _, err := New(cfg); !errors.Is(err, ErrTrustWithTransport) {
		t.Fatalf("New: %v, want ErrTrustWithTransport", err)
	}
}

func TestLadderConfig(t *testing.T) {
	p := newPKI(t)
	cfg, err := ParseConfig([]byte(`{"bridge":{"endpoint":"bridge.example:4443","addresses":["2001:db8::1","192.0.2.1"],"tcp_port":8443,"route_timeout_ms":700,"tls":{"trust":` + p.trustJSON() + `}}}`))
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	if len(cfg.Addresses) != 2 || cfg.TCPPort != "8443" || cfg.RouteTimeout != 700*time.Millisecond {
		t.Fatalf("cfg = %+v", cfg)
	}
	if d, _ := ParseConfig([]byte(`{"bridge":{"endpoint":"127.0.0.1:1"}}`)); d.RouteTimeout != DefaultRouteTimeout || d.TCPPort != "" {
		t.Fatalf("значения по умолчанию: %+v", d)
	}
	for name, raw := range map[string]string{
		"адрес не литерал":             `{"bridge":{"endpoint":"127.0.0.1:1","addresses":["bridge.example"]}}`,
		"addresses без endpoint":       `{"bridge":{"addresses":["127.0.0.1"]}}`,
		"tcp_port вне диапазона":       `{"bridge":{"endpoint":"127.0.0.1:1","tcp_port":70000}}`,
		"route_timeout_ms < 0":         `{"bridge":{"endpoint":"127.0.0.1:1","route_timeout_ms":-1}}`,
		"trust с именем без addresses": `{"bridge":{"endpoint":"bridge.example:4443","tls":{"trust":` + p.trustJSON() + `}}}`,
	} {
		if _, err := ParseConfig([]byte(raw)); err == nil {
			t.Errorf("%s: принято", name)
		}
	}
}

// Отказ ServerTrust, завернутый в сетевую ошибку (адрес маршрута не литерал — отказ ещё до сети), — стоп:
// без проверки ChainError в fallback он прошёл бы как net.Error.
func TestLadderFallback_ChainErrorStopsEvenAsNetError(t *testing.T) {
	ce := &servertrust.ChainError{Code: servertrust.CodeAddr, Err: errors.New("x")}
	if fallback(&net.OpError{Op: "dial", Net: "udp", Err: ce}) {
		t.Fatal("ChainError внутри net.OpError допустил переход")
	}
	if !fallback(&net.OpError{Op: "dial", Net: "udp", Err: errors.New("connection refused")}) {
		t.Fatal("отказ соединения не допустил переход")
	}
}

// Имя хоста, дошедшее до лестницы мимо ParseConfig (Config из Go), с trust не резолвится: адрес
// доверенной точки выбирает конфигурация, а не DNS (ADR ServerTrust §10.4). Сервер с доверенным листом
// для 127.0.0.1 рядом — и всё равно ни одного рукопожатия: с DNS «localhost» дал бы 127.0.0.1, и
// соединение прошло бы проверку по IP, выбранному резолвером.
func TestLadderTrust_HostnameNotResolvedWithTrust(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	s := countServer(t, "127.0.0.1", p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"))
	_, port, _ := net.SplitHostPort(s.addr)
	cfg := Config{
		Endpoint:     ports.Endpoint("localhost:" + port),
		SessionToken: "sid",
		TLS:          TLSOptions{Trust: p.opts(t)},
		TrustRefresh: time.Hour,
	}.withDefaults()
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	_, err = d.SendAction(211, []byte(`{}`))
	if !errors.Is(err, autodial.ErrDNSDisallowed) {
		t.Fatalf("err = %v, want ErrDNSDisallowed", err)
	}
	time.Sleep(200 * time.Millisecond)
	if n := s.accepted.Load(); n != 0 {
		t.Fatalf("имя разрешено через DNS: %d рукопожатий", n)
	}
}

// quicMute — QUIC-сервер с доверенным листом: рукопожатие QUIC проходит, на handshake протокола — ни
// байта (F11: частичная блокировка UDP, молчащий сервер).
func quicMute(t *testing.T, cert tls.Certificate) string {
	t.Helper()
	ln, err := quicgo.ListenAddr("127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"photon-quic-v1"}, MinVersion: tls.VersionTLS13}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept(context.Background())
			if err != nil {
				return
			}
			go func() {
				for {
					s, err := c.AcceptStream(context.Background())
					if err != nil {
						return
					}
					go io.Copy(io.Discard, s)
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// F11 (transport-trust.md §4): QUIC установлен, протокол молчит — маршрут понижен, действие выполнено по
// TCP в пределах того же вызова; следующий вызов по-прежнему идёт по TCP (QUIC понижен).
func TestLadderTrust_QUICUpButMuteFallsToTCP(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	leaf := p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1")
	q := quicMute(t, leaf)
	b := startTCPBridgeP(t, p, leaf)
	d := ladderInstance(t, p, q, b.port, "")
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("действие при молчащем QUIC: %v", err)
	}
	if r := selectedRoute(t, d); r.TransportName != "tcp" {
		t.Fatalf("выбран %v, want tcp", r)
	}
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("второе действие: %v", err)
	}
	if _, action := b.counts(); action != 1 {
		t.Fatalf("action-соединений по TCP %d, want 1 (второе действие — по тому же соединению)", action)
	}
}
