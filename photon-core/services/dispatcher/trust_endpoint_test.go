package dispatcher

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/wiloris/photon/photon-core/servertrust"
	"github.com/wiloris/photon/photon-core/services/session"
)

// Проверка ServerTrust на КАЖДОМ виде соединения и по адресу ФАКТИЧЕСКОЙ конечной точки (R-09 рецензии
// Фазы 2; servertrust-port-plan.md §3, тесты 4, 5, 7). Признак «TLS принят клиентом» — на стороне
// сервера: quic-go отдаёт соединение из Accept только после завершённого рукопожатия, а отказ
// VerifyConnection у клиента рукопожатие срывает.

type countingServer struct {
	addr     string
	accepted atomic.Int32
}

// countServer — QUIC-сервер на ip:0 с сертификатом cert; считает завершённые рукопожатия.
func countServer(t *testing.T, ip string, cert tls.Certificate) *countingServer {
	t.Helper()
	ln, err := quicgo.ListenAddr(ip+":0", &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"photon-quic-v1"}, MinVersion: tls.VersionTLS13}, nil)
	if err != nil {
		t.Fatalf("listen %s: %v", ip, err)
	}
	t.Cleanup(func() { ln.Close() })
	s := &countingServer{addr: ln.Addr().String()}
	go func() {
		for {
			c, err := ln.Accept(context.Background())
			if err != nil {
				return
			}
			s.accepted.Add(1)
			go func() { time.Sleep(200 * time.Millisecond); c.CloseWithError(0, "") }()
		}
	}()
	return s
}

func trustInstance(t *testing.T, p *tpki, endpoint string) *Dispatcher {
	t.Helper()
	ep := ""
	if endpoint != "" {
		ep = `"endpoint":"` + endpoint + `","session_token":"sid",`
	}
	cfg, err := ParseConfig([]byte(`{"bridge":{` + ep + `"connect_timeout_ms":1500,"call_timeout_ms":1500,"tls":{"trust":` + p.trustJSON() + `}}}`))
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

type certCase struct {
	name     string
	cert     func(t *testing.T, p *tpki) tls.Certificate
	trusted  bool
	wantCode string
}

func certCases() []certCase {
	now := time.Now()
	return []certCase{
		{"trusted", func(t *testing.T, p *tpki) tls.Certificate {
			return p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1")
		}, true, ""},
		{"foreign root", func(t *testing.T, p *tpki) tls.Certificate {
			return p.leaf(t, p.IF, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1")
		}, false, servertrust.CodeUntrusted},
		{"leaf for other IP", func(t *testing.T, p *tpki) tls.Certificate {
			return p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.9")
		}, false, servertrust.CodeAddr},
	}
}

// checkVerdict — trusted: рукопожатие дошло до сервера; иначе — ни одного рукопожатия и код в ошибке.
func checkVerdict(t *testing.T, c certCase, s *countingServer, err error) {
	t.Helper()
	time.Sleep(300 * time.Millisecond)
	n := s.accepted.Load()
	if c.trusted {
		if n == 0 {
			t.Fatalf("доверенный лист отвергнут клиентом: %v", err)
		}
		return
	}
	if n != 0 {
		t.Fatalf("сервер с листом «%s» принят клиентом (%d рукопожатий)", c.name, n)
	}
	if err != nil && !strings.Contains(err.Error(), c.wantCode) {
		t.Fatalf("ошибка без кода %q: %v", c.wantCode, err)
	}
}

// Тест 4 (action): SendAction к bridge.endpoint.
func TestTrustEndpoint_Action(t *testing.T) {
	for _, c := range certCases() {
		t.Run(c.name, func(t *testing.T) {
			p := newPKI(t)
			s := countServer(t, "127.0.0.1", c.cert(t, p))
			d := trustInstance(t, p, s.addr)
			_, err := d.SendAction(200, []byte(`{}`))
			if !c.trusted && err == nil {
				t.Fatal("действие выполнено через недоверенный сервер")
			}
			checkVerdict(t, c, s, err)
		})
	}
}

// Тест 4 (подписка 814): инстанс без bridge.endpoint, цель задана действием, насос подписки подключается.
func TestTrustEndpoint_SubscriptionTarget814(t *testing.T) {
	for _, c := range certCases() {
		t.Run(c.name, func(t *testing.T) {
			p := newPKI(t)
			s := countServer(t, "127.0.0.1", c.cert(t, p))
			d := trustInstance(t, p, "")
			if _, err := d.eventsTarget([]byte(`{"endpoint":"` + s.addr + `","session_token":"t"}`)); err != nil {
				t.Fatal(err)
			}
			if err := d.StartEvents(func([]byte) {}, nil); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
			checkVerdict(t, c, s, nil)
		})
	}
}

// Тест 4 (медиа 815/816): медиасоединение к цели 814.
func TestTrustEndpoint_Media815816(t *testing.T) {
	for _, c := range certCases() {
		t.Run(c.name, func(t *testing.T) {
			p := newPKI(t)
			s := countServer(t, "127.0.0.1", c.cert(t, p))
			d := trustInstance(t, p, "")
			if _, err := d.eventsTarget([]byte(`{"endpoint":"` + s.addr + `","session_token":"t"}`)); err != nil {
				t.Fatal(err)
			}
			_, err := d.mediaSession(context.Background())
			if !c.trusted && err == nil {
				t.Fatal("медиасоединение установлено с недоверенным сервером")
			}
			checkVerdict(t, c, s, err)
		})
	}
}

// Тест 4 (trust_status): получение статуса доверия.
func TestTrustEndpoint_TrustStatus(t *testing.T) {
	for _, c := range certCases() {
		t.Run(c.name, func(t *testing.T) {
			p := newPKI(t)
			s := countServer(t, "127.0.0.1", c.cert(t, p))
			d := trustInstance(t, p, s.addr)
			_, err := d.refreshTrust(context.Background())
			if err == nil {
				t.Fatal("статус «получен» от сервера без режима trust_status")
			}
			checkVerdict(t, c, s, err)
		})
	}
}

// Тест 5 (R-09): цель 814 на ДРУГОМ IP, чем bridge.endpoint. Проверка — по адресу цели: лист цели
// принимается; лист, верный для bridge.endpoint, но не для цели, — отвергается кодом addr.
func TestTrustEndpoint_TargetCheckedByItsOwnAddress(t *testing.T) {
	now := time.Now()
	p := newPKI(t)
	bridge := countServer(t, "127.0.0.1", p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"))
	d := trustInstance(t, p, bridge.addr)

	good := countServer(t, "127.0.0.2", p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.2"))
	if _, err := d.eventsTarget([]byte(`{"endpoint":"` + good.addr + `","session_token":"t"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.mediaSession(context.Background()); err != nil && good.accepted.Load() == 0 {
		t.Fatalf("лист цели с её собственным IP отвергнут: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if good.accepted.Load() == 0 {
		t.Fatal("цель 814 со своим листом не принята — проверка идёт не по адресу цели")
	}

	bad := countServer(t, "127.0.0.2", p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"))
	if _, err := d.eventsTarget([]byte(`{"endpoint":"` + bad.addr + `","session_token":"t"}`)); err != nil {
		t.Fatal(err)
	}
	_, err := d.mediaSession(context.Background())
	time.Sleep(300 * time.Millisecond)
	if bad.accepted.Load() != 0 {
		t.Fatal("лист для bridge.endpoint принят на другом адресе цели — проверка идёт по адресу конфигурации (R-09)")
	}
	if err == nil || !strings.Contains(err.Error(), servertrust.CodeAddr) {
		t.Fatalf("ожидался отказ addr, получено %v", err)
	}
}

// Тест 7: с trust цель 814 по имени хоста — ошибка действия, без соединений.
func TestTrustEndpoint_TargetHostnameRejected(t *testing.T) {
	p := newPKI(t)
	d := trustInstance(t, p, "")
	_, err := d.eventsTarget([]byte(`{"endpoint":"localhost:4443","session_token":"t"}`))
	if !errors.Is(err, session.ErrInvalidPayload) {
		t.Fatalf("цель по имени хоста: %v", err)
	}
}
