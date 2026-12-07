package autodial

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// Лестница docs/transport-trust.md §2: порядок, правило стопа, адреса из
// конфигурации, понижение сломанного маршрута, диагностика выбора.

// ladderLog — общий журнал попыток всех транспортов: порядок ступеней
// виден только в одном журнале, а не в двух раздельных.
type ladderLog struct {
	mu  sync.Mutex
	log []string
}

func (l *ladderLog) add(s string) {
	l.mu.Lock()
	l.log = append(l.log, s)
	l.mu.Unlock()
}

func (l *ladderLog) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.log...)
}

// scriptTransport отвечает по сценарию на каждый адрес: ошибка из карты или
// соединение. ignoreCtx — подключение «доходит» через delay даже после
// отмены (проверка: такое соединение закрывается).
type scriptTransport struct {
	name      string
	log       *ladderLog
	errs      map[ports.Endpoint]error
	delay     time.Duration
	ignoreCtx bool

	mu    sync.Mutex
	conns []*closeConn
}

type closeConn struct {
	fakeConnection
	mu     sync.Mutex
	closed bool
}

func (c *closeConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}

func (c *closeConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (s *scriptTransport) Connect(ctx context.Context, ep ports.Endpoint) (ports.Connection, error) {
	s.log.add(s.name + " " + string(ep))
	if s.delay > 0 {
		if s.ignoreCtx {
			time.Sleep(s.delay)
		} else {
			select {
			case <-time.After(s.delay):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	if err, ok := s.errs[ep]; ok {
		return nil, err
	}
	c := &closeConn{fakeConnection: fakeConnection{endpoint: ep, via: s.name}}
	s.mu.Lock()
	s.conns = append(s.conns, c)
	s.mu.Unlock()
	return c, nil
}

func (s *scriptTransport) Close() error { return nil }

func refused() error { return &net.OpError{Op: "dial", Net: "udp", Err: syscall.ECONNREFUSED} }

// trustErr — ошибка, которую адаптер помечает как отказ подлинности, и
// заодно net.Error (как ошибка QUIC с TLS-кодом): проверка безопасности
// обязана идти первой.
type trustErr struct{}

func (trustErr) SecurityFailure() bool { return true }
func (trustErr) Error() string         { return "trust: rejected" }
func (trustErr) Timeout() bool         { return false }
func (trustErr) Temporary() bool       { return false }

var _ net.Error = trustErr{}

const (
	v6 = "[2001:db8::1]:443"
	v4 = "192.0.2.1:443"
)

func ladder(t *testing.T, quicErrs, tcpErrs map[ports.Endpoint]error, mod func(*Config)) (*Dialer, *ladderLog, *scriptTransport, *scriptTransport) {
	t.Helper()
	log := &ladderLog{}
	q := &scriptTransport{name: "quic", log: log, errs: quicErrs}
	tc := &scriptTransport{name: "tcp", log: log, errs: tcpErrs}
	cfg := Config{
		Transports: []TransportEntry{
			{Name: "tcp", Transport: tc, Priority: 1},
			{Name: "quic", Transport: q, Priority: 0},
		},
		Resolver:      dualStackResolver(),
		StickySuccess: true,
	}
	if mod != nil {
		mod(&cfg)
	}
	return New(cfg), log, q, tc
}

func equalLog(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func all(err error) map[ports.Endpoint]error { return map[ports.Endpoint]error{v6: err, v4: err} }

// ── Порядок и переход ───────────────────────────────────────────────

// Все четыре ступени недоступны: порядок IPv6 QUIC → IPv4 QUIC → IPv6 TCP →
// IPv4 TCP в ОДНОМ журнале, перебор не остановлен, а исчерпан.
func TestLadder_FullOrderWhenAllUnavailable(t *testing.T) {
	d, log, _, _ := ladder(t, all(refused()), all(refused()), nil)
	_, err := d.Connect(context.Background(), "example.com:443")
	var nr *ErrNoRoute
	if !errors.As(err, &nr) || nr.Stopped {
		t.Fatalf("err = %v, want исчерпанный ErrNoRoute", err)
	}
	want := []string{"quic " + v6, "quic " + v4, "tcp " + v6, "tcp " + v4}
	if got := log.get(); !equalLog(got, want) {
		t.Fatalf("порядок = %v, want %v", got, want)
	}
}

// Каждая ступень берёт на себя отказ предыдущих.
func TestLadder_EachStepTakesOver(t *testing.T) {
	cases := []struct {
		name     string
		quic     map[ports.Endpoint]error
		tcp      map[ports.Endpoint]error
		selected string
	}{
		{"IPv6 QUIC недоступен → IPv4 QUIC", map[ports.Endpoint]error{v6: refused()}, nil, "quic/IPv4→" + v4},
		{"QUIC недоступен → IPv6 TCP", all(refused()), nil, "tcp/IPv6→" + v6},
		{"IPv6 TCP недоступен → IPv4 TCP", all(refused()), map[ports.Endpoint]error{v6: refused()}, "tcp/IPv4→" + v4},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d, _, _, _ := ladder(t, c.quic, c.tcp, nil)
			if _, err := d.Connect(context.Background(), "example.com:443"); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			r, ok := d.Selected("example.com:443")
			if !ok || r.String() != c.selected {
				t.Fatalf("выбран %v (%v), want %s", r, ok, c.selected)
			}
		})
	}
}

// Таймаут маршрута (чёрная дыра) — переход, а не стоп, хотя ошибка попытки —
// context.DeadlineExceeded.
func TestLadder_RouteTimeoutFallsBack(t *testing.T) {
	log := &ladderLog{}
	hole := &scriptTransport{name: "quic", log: log, delay: time.Hour}
	tc := &scriptTransport{name: "tcp", log: log}
	d := New(Config{
		Transports:      []TransportEntry{{Name: "quic", Transport: hole}, {Name: "tcp", Transport: tc, Priority: 1}},
		Resolver:        dualStackResolver(),
		PerRouteTimeout: 50 * time.Millisecond,
	})
	if _, err := d.Connect(context.Background(), "example.com:443"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if r, _ := d.Selected("example.com:443"); r.TransportName != "tcp" {
		t.Fatalf("выбран %v, want tcp", r)
	}
}

// ── Правило стопа ───────────────────────────────────────────────────

// Отказ доверия на первой ступени — стоп: остальные не пробуются, причина
// различима через errors.As.
func TestLadder_TrustFailureStops(t *testing.T) {
	d, log, _, _ := ladder(t, map[ports.Endpoint]error{v6: trustErr{}}, nil, nil)
	_, err := d.Connect(context.Background(), "example.com:443")
	var nr *ErrNoRoute
	if !errors.As(err, &nr) || !nr.Stopped {
		t.Fatalf("err = %v, want остановленный ErrNoRoute", err)
	}
	var te trustErr
	if !errors.As(err, &te) {
		t.Fatalf("причина не различима: %v", err)
	}
	if got := log.get(); len(got) != 1 {
		t.Fatalf("после отказа доверия пробовались ещё маршруты: %v", got)
	}
}

// Отказ доверия на ВТОРОЙ ступени тоже различим и тоже стоп: TCP не
// пробуется. Прежний Unwrap отдавал только первую ошибку — отказ соединения.
func TestLadder_TrustFailureOnSecondStepStopsAndIsVisible(t *testing.T) {
	d, log, _, _ := ladder(t, map[ports.Endpoint]error{v6: refused(), v4: trustErr{}}, nil, nil)
	_, err := d.Connect(context.Background(), "example.com:443")
	var te trustErr
	if !errors.As(err, &te) {
		t.Fatalf("отказ доверия второй ступени не виден: %v", err)
	}
	var nr *ErrNoRoute
	errors.As(err, &nr)
	if !errors.As(nr.Cause(), &te) {
		t.Fatalf("Cause = %v, want отказ доверия", nr.Cause())
	}
	want := []string{"quic " + v6, "quic " + v4}
	if got := log.get(); !equalLog(got, want) {
		t.Fatalf("попытки = %v, want %v", got, want)
	}
}

// Стандартные ошибки TLS и x509 — стоп и без пометки адаптера.
func TestLadder_TLSErrorsStop(t *testing.T) {
	for _, e := range []error{
		fmt.Errorf("tcp: connect: %w", tls.AlertError(42)),
		fmt.Errorf("x: %w", x509.UnknownAuthorityError{}),
		&tls.CertificateVerificationError{Err: errors.New("bad")},
		tls.RecordHeaderError{Msg: "not tls"},
		x509.HostnameError{Certificate: &x509.Certificate{}, Host: "x"},
		x509.CertificateInvalidError{Cert: &x509.Certificate{}, Reason: x509.Expired},
	} {
		d, log, _, _ := ladder(t, map[ports.Endpoint]error{v6: e}, nil, nil)
		if _, err := d.Connect(context.Background(), "example.com:443"); err == nil {
			t.Fatalf("%T: подключение прошло", e)
		}
		if got := log.get(); len(got) != 1 {
			t.Fatalf("%T: переход после ошибки TLS: %v", e, got)
		}
	}
}

// Неизвестная ошибка — стоп (классификация закрыта по умолчанию).
func TestLadder_UnknownErrorStops(t *testing.T) {
	d, log, _, _ := ladder(t, map[ports.Endpoint]error{v6: errors.New("что-то странное")}, nil, nil)
	if _, err := d.Connect(context.Background(), "example.com:443"); err == nil {
		t.Fatal("подключение прошло")
	}
	if got := log.get(); len(got) != 1 {
		t.Fatalf("переход после неизвестной ошибки: %v", got)
	}
}

// Отказ доверия сбрасывает запомненный маршрут и выбранный путь.
func TestLadder_TrustFailureResetsStickyAndSelected(t *testing.T) {
	d, log, q, _ := ladder(t, nil, nil, nil)
	ctx := context.Background()
	if _, err := d.Connect(ctx, "example.com:443"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	q.errs = map[ports.Endpoint]error{v6: trustErr{}}
	if _, err := d.Connect(ctx, "example.com:443"); err == nil {
		t.Fatal("отказ доверия не дошёл")
	}
	if _, ok := d.Selected("example.com:443"); ok {
		t.Fatal("выбранный маршрут остался после отказа доверия")
	}
	d.mu.Lock()
	_, sticky := d.best["example.com:443"]
	d.mu.Unlock()
	if sticky {
		t.Fatal("запомненный маршрут остался после отказа доверия")
	}
	_ = log
}

// ── Отмена ──────────────────────────────────────────────────────────

// Отмена вызывающего во время попытки — стоп, следующий маршрут не
// пробуется.
func TestLadder_CallerCancelStops(t *testing.T) {
	log := &ladderLog{}
	hole := &scriptTransport{name: "quic", log: log, delay: time.Hour}
	tc := &scriptTransport{name: "tcp", log: log}
	d := New(Config{
		Transports:      []TransportEntry{{Name: "quic", Transport: hole}, {Name: "tcp", Transport: tc, Priority: 1}},
		Resolver:        dualStackResolver(),
		PerRouteTimeout: time.Hour,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := d.Connect(ctx, "example.com:443")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if got := log.get(); len(got) != 1 {
		t.Fatalf("после отмены вызывающего пробовались маршруты: %v", got)
	}
	// В диагностике — только настоящая попытка, без непробованных маршрутов.
	var nr *ErrNoRoute
	if !errors.As(err, &nr) || !nr.Stopped || len(nr.Attempts) != 1 {
		t.Fatalf("попытки в ошибке: %+v", nr)
	}
}

// Соединение, установленное уже после отмены вызывающего, закрывается, а
// не возвращается: висящих предыдущих попыток не остаётся.
func TestLadder_ConnectionAfterCancelIsClosed(t *testing.T) {
	log := &ladderLog{}
	late := &scriptTransport{name: "quic", log: log, delay: 150 * time.Millisecond, ignoreCtx: true}
	d := New(Config{Transports: []TransportEntry{{Name: "quic", Transport: late}}, Resolver: dualStackResolver()})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	c, err := d.Connect(ctx, "example.com:443")
	if err == nil || c != nil {
		t.Fatalf("Connect после отмены вернул соединение: %v %v", c, err)
	}
	late.mu.Lock()
	defer late.mu.Unlock()
	if len(late.conns) != 1 || !late.conns[0].isClosed() {
		t.Fatal("опоздавшее соединение не закрыто")
	}
}

// ── Адреса из конфигурации ──────────────────────────────────────────

func TestLadder_PinnedAddressesBypassDNS(t *testing.T) {
	d, log, _, _ := ladder(t, all(refused()), all(refused()), func(c *Config) {
		c.Resolver = staticResolver{err: errors.New("DNS не должен вызываться")}
		c.Pinned = map[string][]net.IP{"photon.example": {net.ParseIP("192.0.2.1"), net.ParseIP("2001:db8::1")}}
		c.NoDNS = true
	})
	d.Connect(context.Background(), "photon.example:443")
	want := []string{"quic " + v6, "quic " + v4, "tcp " + v6, "tcp " + v4}
	if got := log.get(); !equalLog(got, want) {
		t.Fatalf("попытки = %v, want %v", got, want)
	}
}

// IP-литерал endpoint тоже разворачивается в адреса точки, если они заданы:
// литерал IPv4 не отменяет IPv6-ступеней.
func TestLadder_PinnedLiteralExpands(t *testing.T) {
	d, log, _, _ := ladder(t, all(refused()), all(refused()), func(c *Config) {
		c.Pinned = map[string][]net.IP{"192.0.2.1": {net.ParseIP("2001:db8::1"), net.ParseIP("192.0.2.1")}}
	})
	d.Connect(context.Background(), v4)
	if got := log.get(); len(got) != 4 || got[0] != "quic "+v6 {
		t.Fatalf("попытки = %v", got)
	}
}

func TestLadder_NoDNSRejectsNameWithoutNetwork(t *testing.T) {
	d, log, _, _ := ladder(t, nil, nil, func(c *Config) { c.NoDNS = true })
	_, err := d.Connect(context.Background(), "example.com:443")
	if !errors.Is(err, ErrDNSDisallowed) {
		t.Fatalf("err = %v, want ErrDNSDisallowed", err)
	}
	if got := log.get(); len(got) != 0 {
		t.Fatalf("попытки без адреса: %v", got)
	}
}

func TestLadder_PerTransportPort(t *testing.T) {
	d, log, _, _ := ladder(t, all(refused()), nil, func(c *Config) {
		c.Transports[0].Port = "8443" // tcp
	})
	d.Connect(context.Background(), "example.com:443")
	want := []string{"quic " + v6, "quic " + v4, "tcp [2001:db8::1]:8443"}
	if got := log.get(); !equalLog(got, want) {
		t.Fatalf("попытки = %v, want %v", got, want)
	}
}

// ── Понижение сломанного маршрута (§4) ──────────────────────────────

func TestLadder_ReportBrokenDemotesUntilCooldown(t *testing.T) {
	d, log, _, _ := ladder(t, nil, nil, func(c *Config) { c.BrokenCooldown = time.Minute })
	now := time.Unix(1000, 0)
	d.now = func() time.Time { return now }
	ctx := context.Background()

	d.Connect(ctx, "example.com:443") // quic v6
	d.ReportBroken("example.com:443")
	if _, ok := d.Selected("example.com:443"); ok {
		t.Fatal("выбранный маршрут остался после ReportBroken")
	}
	d.Connect(ctx, "example.com:443")
	if r, _ := d.Selected("example.com:443"); r.String() != "quic/IPv4→"+v4 {
		t.Fatalf("после понижения выбран %v, want quic IPv4", r)
	}

	// Понижен и IPv4 QUIC — дальше TCP, хотя QUIC «жив» (рукопожатие проходит).
	d.ReportBroken("example.com:443")
	d.Connect(ctx, "example.com:443")
	if r, _ := d.Selected("example.com:443"); r.TransportName != "tcp" {
		t.Fatalf("выбран %v, want tcp", r)
	}

	now = now.Add(2 * time.Minute) // понижение истекло
	d.ReportBroken("example.com:443")
	log.mu.Lock()
	log.log = nil
	log.mu.Unlock()
	d.Connect(ctx, "example.com:443")
	if got := log.get(); len(got) == 0 || got[0] != "quic "+v6 {
		t.Fatalf("после истечения понижения порядок = %v, want с quic IPv6", got)
	}
}

// Понижены все — пробуются все, в исходном порядке.
func TestLadder_AllBrokenStillTried(t *testing.T) {
	d, _, _, _ := ladder(t, nil, nil, nil)
	for _, r := range []string{"quic/IPv6→" + v6, "quic/IPv4→" + v4, "tcp/IPv6→" + v6, "tcp/IPv4→" + v4} {
		d.broken[r] = time.Now().Add(time.Hour)
	}
	if _, err := d.Connect(context.Background(), "example.com:443"); err != nil {
		t.Fatalf("Connect при всех пониженных: %v", err)
	}
	if r, _ := d.Selected("example.com:443"); r.String() != "quic/IPv6→"+v6 {
		t.Fatalf("выбран %v", r)
	}
}

// ── Классификация ───────────────────────────────────────────────────

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return false }

func TestDefaultFallback(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"отказ соединения", refused(), true},
		{"сеть недоступна", &net.OpError{Op: "dial", Err: syscall.ENETUNREACH}, true},
		{"таймаут сети", fmt.Errorf("quic: %w", timeoutErr{}), true},
		{"дедлайн ввода-вывода", fmt.Errorf("x: %w", &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}), true},
		{"отказ доверия, он же net.Error", trustErr{}, false},
		{"отказ доверия, обёрнут", fmt.Errorf("quic: %w", trustErr{}), false},
		{"TLS alert", tls.AlertError(40), false},
		{"удалённый alert (net.OpError)", fmt.Errorf("tcp: %w", &net.OpError{Op: "remote error", Err: errors.New("tls: bad certificate")}), false},
		{"отмена", context.Canceled, false},
		{"дедлайн вызывающего", context.DeadlineExceeded, false},
		{"неизвестная", errors.New("x"), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		if got := DefaultFallback(c.err); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// netTimeoutOnCancel — адаптер, отвечающий на отмену сетевым таймаутом, а не
// ошибкой контекста (так quic-go отдаёт HandshakeTimeoutError на дедлайне).
type netTimeoutOnCancel struct{ log *ladderLog }

func (n netTimeoutOnCancel) Connect(ctx context.Context, ep ports.Endpoint) (ports.Connection, error) {
	n.log.add("quic " + string(ep))
	<-ctx.Done()
	return nil, timeoutErr{}
}
func (netTimeoutOnCancel) Close() error { return nil }

// Отмена вызывающего — стоп, даже если адаптер выразил её сетевой ошибкой,
// допускающей переход: решает состояние ctx вызывающего, а не текст ошибки.
func TestLadder_CallerCancelStopsDespiteNetError(t *testing.T) {
	log := &ladderLog{}
	d := New(Config{
		Transports: []TransportEntry{{Name: "quic", Transport: netTimeoutOnCancel{log}}, {Name: "tcp", Transport: &scriptTransport{name: "tcp", log: log}, Priority: 1}},
		Resolver:   dualStackResolver(),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := d.Connect(ctx, "example.com:443")
	var nr *ErrNoRoute
	if !errors.As(err, &nr) || !nr.Stopped || len(nr.Attempts) != 1 {
		t.Fatalf("err = %v, want остановку после одной попытки", err)
	}
	if got := log.get(); len(got) != 1 {
		t.Fatalf("попытки = %v", got)
	}
}
