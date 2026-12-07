package dispatcher

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"time"

	quicadapter "github.com/wiloris/photon/photon-core/adapters/quic"
	tcpadapter "github.com/wiloris/photon/photon-core/adapters/tcp"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/servertrust"
	"github.com/wiloris/photon/photon-core/services/autodial"
)

// Фабрика транспорта — ЕДИНСТВЕННОЕ место services/, где создаются адаптеры QUIC и TCP, autodial.Dialer
// и tls.Config (структурный тест factory_structure_test.go). Через неё идут все соединения инстанса:
// action, подписка (в том числе по цели 814), медиа 815/816 и получение статуса доверия.
//
// Маршруты запускаются с небольшой задержкой в порядке приоритета. Каждый
// маршрут проходит собственное рукопожатие и одну и ту же проверку доверия.
//
// С bridge.tls.trust проверка ServerTrust (docs/server-trust.md §4) привязана к адресу МАРШРУТА, а не к
// адресу из конфигурации инстанса (R-09 рецензии Фазы 2): лестница подключается к IP-литералу маршрута, и
// на каждый такой адрес — свой адаптер с проверкой для этого IP. Один и тот же trustGuard у всех маршрутов
// и обоих транспортов: QUIC и TCP проверяются одним состоянием доверия. Адрес не IP-литералом — отказ без
// сети (ADR §4.5 п. 3); DNS для доверенной точки не используется (NoDNS), адреса задаёт bridge.addresses.
// Туннели и маскировка не поддерживаются до поправки ADR (PD-10).

// errTransportClosed — Connect после Close.
var errTransportClosed = errors.New("dispatcher: transport closed")

// ladder — транспорт инстанса: autodial.Dialer плюс адаптеры, которыми он владеет. Close закрывает и их:
// autodial вложенные транспорты не закрывает (их создал вызывающий), а здесь вызывающий — фабрика.
type ladder struct {
	*autodial.Dialer
	parts []ports.Transport
	g     *trustGuard // nil без trust
	// status — лестница получения статуса: соединение trust_status свежести не требует (ADR-135 п. 3) и не
	// учитывается как рабочее. Проверка цепочки §4.5 на нём та же (VerifyConnection маршрута).
	status bool
}

// Connect — маршрут лестницы; с trust соединение учитывается состоянием доверия и рвётся при его сужении.
func (l *ladder) Connect(ctx context.Context, ep ports.Endpoint) (ports.Connection, error) {
	if l.g == nil || l.status {
		return l.Dialer.Connect(ctx, ep)
	}
	return l.g.connect(ctx, l.Dialer, ep)
}

var _ ports.Transport = (*ladder)(nil)

func (l *ladder) Close() error {
	_ = l.Dialer.Close()
	var first error
	for _, p := range l.parts {
		if err := p.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// newTransport — транспорт инстанса по умолчанию. g — состояние доверия инстанса; nil без trust.
func newTransport(cfg Config, g *trustGuard) ports.Transport {
	return newLadder(cfg, g)
}

// Получение статуса проходит ту же проверку цепочки, но не требует ещё свежего статуса.
func statusTransport(cfg Config, g *trustGuard) ports.Transport {
	l := newLadder(cfg, g)
	l.status = true
	return l
}

// quicConfig — параметры QUIC маршрута: keep-alive и объявляемый срок простоя (обнаружение мёртвого соединения).
func quicConfig(cfg Config, tc *tls.Config, routeTimeout time.Duration) quicadapter.Config {
	return quicadapter.Config{TLSConfig: tc, HandshakeTimeout: routeTimeout, KeepAlivePeriod: cfg.KeepAlive, MaxIdleTimeout: cfg.Liveness}
}

// tcpLimits — параметры TCP+TLS маршрута. TCP_USER_TIMEOUT меньше срока на период PING: неподтверждённый PING,
// отправленный в худшем случае через KeepAlive после зависания, обрывает соединение не позже Liveness.
func tcpLimits(cfg Config) tcpadapter.Limits {
	return tcpadapter.Limits{KeepAlive: cfg.KeepAlive, UserTimeout: cfg.Liveness - cfg.KeepAlive}
}

func newLadder(cfg Config, g *trustGuard) *ladder {
	if cfg.TLS.Trust == nil {
		g = nil
	} else if g == nil {
		g = newTrustGuard(cfg.TLS.Trust) // без хранилища: пустое состояние, проверка всё равно строгая
	}
	base := baseTLS(cfg)
	routeTimeout := cfg.RouteTimeout
	if routeTimeout <= 0 || routeTimeout > cfg.ConnectTimeout {
		routeTimeout = cfg.ConnectTimeout
	}
	q := newRouteTransport(base, g, func(tc *tls.Config) ports.Transport {
		return quicadapter.New(quicConfig(cfg, tc, routeTimeout))
	})
	t := newRouteTransport(base, g, func(tc *tls.Config) ports.Transport {
		return tcpadapter.New(tcpadapter.Config{TLSConfig: tc, Limits: tcpLimits(cfg)})
	})
	var pinned map[string][]net.IP
	if len(cfg.Addresses) > 0 {
		if host, _, err := net.SplitHostPort(string(cfg.Endpoint)); err == nil {
			pinned = map[string][]net.IP{host: cfg.Addresses}
		}
	}
	d := autodial.New(autodial.Config{
		Transports: []autodial.TransportEntry{
			{Name: "quic", Transport: q, Priority: 0},
			{Name: "tcp", Transport: t, Priority: 1, Port: cfg.TCPPort},
		},
		PerRouteTimeout: routeTimeout,
		FallbackDelay:   200 * time.Millisecond,
		StickySuccess:   true,
		Pinned:          pinned,
		NoDNS:           g != nil,
		Fallback:        fallback,
	})
	return &ladder{Dialer: d, parts: []ports.Transport{q, t}, g: g}
}

// fallback — autodial.DefaultFallback плюс отказ ServerTrust: *servertrust.ChainError (цепочка, OID, IP,
// отзыв, срок) не допускает перехода, даже если адаптер не пометил его как отказ TLS.
func fallback(err error) bool {
	var ce *servertrust.ChainError
	if errors.As(err, &ce) {
		return false
	}
	return autodial.DefaultFallback(err)
}

// baseTLS — общие параметры TLS. InsecureSkipVerify с trust невозможен: ParseConfig отвергает сочетание.
func baseTLS(cfg Config) *tls.Config {
	return &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: cfg.TLS.InsecureSkipVerify && cfg.TLS.Trust == nil, //nolint:gosec // явное решение вызывающего, см. TLSOptions
		ServerName:         cfg.TLS.ServerName,
	}
}

// trustTLSConfig — единственное место, где стандартная проверка отключается, и только вместе с
// установкой проверки §4.5 для адреса addr (ADR §11.2). Системные CA не участвуют: при
// InsecureSkipVerify Go не строит путь по RootCAs, а VerifyChain строит его только по корням сборки.
// VerifyConnection, а не VerifyPeerCertificate: при возобновлении сессии Go вызывает только первый.
func trustTLSConfig(base *tls.Config, g *trustGuard, addr string) *tls.Config {
	c := base.Clone()
	c.InsecureSkipVerify = true //nolint:gosec // заменяется VerifyConnection ниже — проверка §4.5
	c.VerifyPeerCertificate = nil
	c.VerifyConnection = func(cs tls.ConnectionState) error {
		_, err := g.verify(cs, addr)
		return err
	}
	return c
}

// routeTransport — один вид транспорта (QUIC или TCP) лестницы. Без trust — один адаптер со стандартной
// проверкой. С trust — адаптер на каждый адрес маршрута, с проверкой ServerTrust для IP этого адреса.
type routeTransport struct {
	mk   func(*tls.Config) ports.Transport
	base *tls.Config
	g    *trustGuard

	mu     sync.Mutex
	plain  ports.Transport
	byEP   map[ports.Endpoint]ports.Transport
	closed bool
}

var _ ports.Transport = (*routeTransport)(nil)

func newRouteTransport(base *tls.Config, g *trustGuard, mk func(*tls.Config) ports.Transport) *routeTransport {
	return &routeTransport{mk: mk, base: base, g: g, byEP: map[ports.Endpoint]ports.Transport{}}
}

func (t *routeTransport) forEndpoint(ep ports.Endpoint) (ports.Transport, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, errTransportClosed
	}
	if t.g == nil {
		if t.plain == nil {
			t.plain = t.mk(t.base)
		}
		return t.plain, nil
	}
	if tr, ok := t.byEP[ep]; ok {
		return tr, nil
	}
	addr, err := endpointIP(string(ep))
	if err != nil {
		return nil, &servertrust.ChainError{Code: servertrust.CodeAddr, Err: err}
	}
	tr := t.mk(trustTLSConfig(t.base, t.g, addr))
	t.byEP[ep] = tr
	return tr, nil
}

func (t *routeTransport) Connect(ctx context.Context, ep ports.Endpoint) (ports.Connection, error) {
	tr, err := t.forEndpoint(ep)
	if err != nil {
		return nil, err
	}
	return tr.Connect(ctx, ep)
}

func (t *routeTransport) Close() error {
	t.mu.Lock()
	all := t.byEP
	plain := t.plain
	t.byEP, t.plain, t.closed = nil, nil, true
	t.mu.Unlock()
	var first error
	if plain != nil {
		first = plain.Close()
	}
	for _, tr := range all {
		if err := tr.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
