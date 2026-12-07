// Package autodial выбирает рабочий маршрут подключения, перебирая
// зарегистрированные транспорты и адреса по приоритету.
//
// Не порт, а сервис (ARCHITECTURE.md, раздел 5: "отдельный сервис,
// который оркестрирует адаптеры транспорта"). Зависит от
// ports.Transport, не расширяет его — тот же принцип, что у
// services/account (ADR-017/024): бизнес-логика поверх портов, а не
// новая внешняя зависимость.
//
// Сам реализует ports.Transport, поэтому подставляется всюду, где
// ожидается транспорт: вызывающий получает автоматический выбор
// маршрута, не зная об этом.
package autodial

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/diag"
)

// Config — параметры движка.
type Config struct {
	// Transports — зарегистрированные транспорты с приоритетами.
	// Порядок цепочки (QUIC перед TCP, маскирующий транспорт последним)
	// задаётся здесь, а не в коде autodial: это конфигурация развёртывания.
	// Последняя ступень названа по роли: конкретного адаптера нет, и
	// цепочка от его появления не зависит.
	Transports []TransportEntry

	// PerRouteTimeout — предел на одну попытку. 0 = без отдельного
	// предела (тогда действует только общий ctx вызывающего).
	//
	// Нужен именно per-route: без него первый же "чёрная дыра"-маршрут
	// (пакеты уходят, ответа нет) съел бы весь бюджет времени, и до
	// рабочего маршрута очередь не дошла бы.
	PerRouteTimeout time.Duration

	// FallbackDelay starts the next route while an earlier handshake is still
	// pending. Zero keeps sequential dialing.
	FallbackDelay time.Duration

	// Resolver — если nil, используется системный DNS.
	Resolver Resolver

	// StickySuccess — запоминать удачный маршрут и пробовать его первым
	// при следующем Connect к тому же endpoint. По умолчанию включено.
	//
	// Инвалидация: при неудаче запомненный маршрут сбрасывается, и
	// перебор идёт с начала цепочки. Это покрывает смену сети
	// (Wi-Fi → LTE), когда вчерашний рабочий маршрут больше не работает.
	StickySuccess bool

	// Fallback решает, допустим ли переход к следующему маршруту после
	// ошибки попытки (docs/transport-trust.md §2.1). nil — DefaultFallback.
	// Таймаут самой попытки (PerRouteTimeout при живом ctx вызывающего)
	// сюда не попадает: это всегда переход.
	Fallback func(error) bool

	// Pinned — адреса точки, заданные конфигурацией: хост → IP. Для хоста
	// из этой карты DNS не используется, даже если хост — IP-литерал (тогда
	// литерал заменяется списком).
	Pinned map[string][]net.IP

	// NoDNS — имя, которого нет в Pinned, не резолвится вовсе: отказ без
	// сети. Для доверенной точки адрес выбирает конфигурация, а не DNS
	// (ADR ServerTrust §10.4).
	NoDNS bool

	// BrokenCooldown — на сколько ReportBroken понижает маршрут. 0 —
	// DefaultBrokenCooldown.
	BrokenCooldown time.Duration
}

// DefaultBrokenCooldown — понижение маршрута, на котором соединение
// установилось, но не работало (docs/transport-trust.md §4).
const DefaultBrokenCooldown = 60 * time.Second
const routePreferenceLifetime = 45 * time.Second

// Dialer реализует ports.Transport, выбирая маршрут автоматически.
type Dialer struct {
	transports []TransportEntry
	timeout    time.Duration
	delay      time.Duration
	resolver   Resolver
	sticky     bool
	fallback   func(error) bool
	pinned     map[string][]net.IP
	noDNS      bool
	cooldown   time.Duration
	now        func() time.Time

	mu     sync.Mutex
	closed bool
	// best — последний удачный маршрут на endpoint.
	best   map[ports.Endpoint]Route
	bestAt map[ports.Endpoint]time.Time
	// stats — накопленная статистика по маршрутам, для диагностики.
	stats map[string]*RouteStats
	// selected — маршрут последнего установленного соединения на endpoint
	// (диагностика: какой путь фактически выбран).
	selected map[ports.Endpoint]Route
	// broken — маршрут → момент, до которого он понижен.
	broken        map[string]time.Time
	generation    uint64
	network       context.Context
	cancelNetwork context.CancelFunc
}

var _ ports.Transport = (*Dialer)(nil)

// RouteStats — наблюдаемое качество маршрута.
//
// Осознанно минимально: только то, что известно из самих попыток
// подключения. RTT-пробы, измерение пропускной способности и прочее не
// добавляются без подтверждённой потребности (ADR-013) — время
// установления соединения уже отвечает на вопрос "какой маршрут
// быстрее", ради которого оценка и нужна.
type RouteStats struct {
	Route     string
	Attempts  int
	Successes int
	Failures  int
	// LastDuration — длительность последней попытки (успешной или нет).
	LastDuration time.Duration
	// BestDuration — минимальное время успешного подключения.
	BestDuration time.Duration
	LastError    string
}

func New(cfg Config) *Dialer {
	res := cfg.Resolver
	if res == nil {
		res = systemResolver{}
	}
	fb := cfg.Fallback
	if fb == nil {
		fb = DefaultFallback
	}
	cd := cfg.BrokenCooldown
	if cd <= 0 {
		cd = DefaultBrokenCooldown
	}
	network, cancelNetwork := context.WithCancel(context.Background())
	return &Dialer{
		transports:    cfg.Transports,
		timeout:       cfg.PerRouteTimeout,
		delay:         cfg.FallbackDelay,
		resolver:      res,
		sticky:        cfg.StickySuccess,
		fallback:      fb,
		pinned:        cfg.Pinned,
		noDNS:         cfg.NoDNS,
		cooldown:      cd,
		now:           time.Now,
		best:          make(map[ports.Endpoint]Route),
		bestAt:        make(map[ports.Endpoint]time.Time),
		stats:         make(map[string]*RouteStats),
		selected:      make(map[ports.Endpoint]Route),
		broken:        make(map[string]time.Time),
		network:       network,
		cancelNetwork: cancelNetwork,
	}
}

// ErrNoRoute означает, что ни один маршрут не сработал. Оборачивает
// ошибки всех попыток — иначе диагностика "почему не подключились"
// сводилась бы к последней ошибке, которая часто наименее интересна.
type ErrNoRoute struct {
	Endpoint ports.Endpoint
	Attempts []RouteAttempt
	// Stopped — перебор остановлен ошибкой, не допускающей перехода
	// (Fallback вернул false, отмена вызывающего): последняя попытка —
	// причина остановки, оставшиеся маршруты не пробовались.
	Stopped bool
}

// RouteAttempt — результат одной попытки.
type RouteAttempt struct {
	Route    Route
	Err      error
	Duration time.Duration
}

func (e *ErrNoRoute) Error() string {
	var b strings.Builder
	verb := "no working route"
	if e.Stopped {
		verb = "stopped"
	}
	fmt.Fprintf(&b, "autodial: %s to %s (%d attempts)", verb, e.Endpoint, len(e.Attempts))
	for _, a := range e.Attempts {
		fmt.Fprintf(&b, "\n  %s: %v (%v)", a.Route, a.Err, a.Duration.Round(time.Millisecond))
	}
	return b.String()
}

// Unwrap возвращает ошибки всех попыток: errors.Is/As находят любую.
// Прежде возвращалась только первая — и отказ доверия на второй ступени
// (QUIC по IPv6 недоступен, IPv4 отверг сертификат) был не виден
// классификации вызывающего.
func (e *ErrNoRoute) Unwrap() []error {
	out := make([]error, 0, len(e.Attempts))
	for _, a := range e.Attempts {
		if a.Err != nil {
			out = append(out, a.Err)
		}
	}
	return out
}

// Cause — ошибка, остановившая перебор (Stopped), иначе первой попытки.
func (e *ErrNoRoute) Cause() error {
	if len(e.Attempts) == 0 {
		return nil
	}
	if e.Stopped {
		return e.Attempts[len(e.Attempts)-1].Err
	}
	return e.Attempts[0].Err
}

// Connect — см. ports.Transport. Перебирает маршруты по приоритету,
// возвращает соединение по первому успешному.
func (d *Dialer) Connect(ctx context.Context, endpoint ports.Endpoint) (ports.Connection, error) {
	d.mu.Lock()
	closed := d.closed
	gen := d.generation
	network := d.network
	d.mu.Unlock()
	if closed {
		return nil, errors.New("autodial: dialer is closed")
	}

	if len(d.transports) == 0 {
		return nil, errors.New("autodial: no transports registered")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(network, cancel)()

	routes, err := buildRoutes(ctx, d.resolver, d.pinned, d.noDNS, d.transports, endpoint)
	if err != nil {
		return nil, err
	}

	// Запомненный удачный маршрут — вперёд очереди, остальные сохраняют
	// исходный порядок как fallback. Пониженные — в конец: если понижены
	// все, пробуются все.
	if d.sticky {
		routes = d.promoteBest(endpoint, routes)
	}
	routes = d.demoteBroken(routes)
	if d.delay > 0 && len(routes) > 1 {
		return d.connectStaggered(ctx, endpoint, routes, gen)
	}

	attempts := make([]RouteAttempt, 0, len(routes))
	stopped := false
	for _, r := range routes {
		if err := ctx.Err(); err != nil {
			// Общий бюджет вызывающего исчерпан — дальше не пробуем.
			attempts = append(attempts, RouteAttempt{Route: r, Err: err})
			stopped = true
			break
		}

		conn, dur, routeTimeout, err := d.tryRoute(ctx, r)
		d.record(r, dur, err)

		if err == nil {
			if !d.selectedRoute(endpoint, r, gen) {
				_ = conn.Close()
				return nil, net.ErrClosed
			}
			diag.Route(ctx, diag.KindRouteSelected, r.Family.String(), r.TransportName, dur, nil)
			return conn, nil
		}
		attempts = append(attempts, RouteAttempt{Route: r, Err: err, Duration: dur})
		if ctx.Err() != nil || (!routeTimeout && !d.fallback(err)) {
			// Отказ, не допускающий перехода (доверие, TLS, неизвестное),
			// или отмена вызывающего: следующий маршрут не пробуется —
			// иначе он замаскировал бы причину.
			stopped = true
			break
		}
	}

	// Ни один маршрут не сработал или перебор остановлен — сбрасываем
	// запомненный, чтобы следующая попытка шла с начала цепочки, а не
	// упиралась в устаревший выбор (смена сети, отозванное доверие).
	d.mu.Lock()
	if gen == d.generation {
		delete(d.best, endpoint)
		delete(d.bestAt, endpoint)
		delete(d.selected, endpoint)
	}
	d.mu.Unlock()

	return nil, &ErrNoRoute{Endpoint: endpoint, Attempts: attempts, Stopped: stopped}
}

// tryRoute — одна попытка. routeTimeout — попытка оборвана собственным
// пределом при живом ctx вызывающего: это недоступность маршрута, а не
// отмена. Соединение, установленное уже после отмены вызывающего,
// закрывается, а не возвращается.
func (d *Dialer) tryRoute(ctx context.Context, r Route) (ports.Connection, time.Duration, bool, error) {
	attemptCtx := ctx
	var cancel context.CancelFunc
	if d.timeout > 0 {
		attemptCtx, cancel = context.WithTimeout(ctx, d.timeout)
		defer cancel()
	}

	start := time.Now()
	conn, err := r.Transport.Connect(attemptCtx, r.Endpoint)
	dur := time.Since(start)
	diag.Route(ctx, diag.KindRouteAttempt, r.Family.String(), r.TransportName, dur, err)
	if err == nil && ctx.Err() != nil {
		conn.Close()
		return nil, dur, false, ctx.Err()
	}
	// A TLS or unknown error arriving at the deadline is still terminal.
	routeTimeout := errors.Is(err, context.DeadlineExceeded) && !IsSecurityFailure(err) &&
		ctx.Err() == nil && attemptCtx.Err() == context.DeadlineExceeded
	return conn, dur, routeTimeout, err
}

func (d *Dialer) selectedRoute(endpoint ports.Endpoint, route Route, gen uint64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || gen != d.generation {
		return false
	}
	if d.sticky {
		now := d.now()
		if d.best[endpoint].String() != route.String() || now.Sub(d.bestAt[endpoint]) >= routePreferenceLifetime {
			d.bestAt[endpoint] = now
		}
		d.best[endpoint] = route
	}
	d.selected[endpoint] = route
	return true
}

func (d *Dialer) promoteBest(endpoint ports.Endpoint, routes []Route) []Route {
	d.mu.Lock()
	best, ok := d.best[endpoint]
	ok = ok && d.now().Sub(d.bestAt[endpoint]) < routePreferenceLifetime
	d.mu.Unlock()
	if !ok {
		return routes
	}

	out := make([]Route, 0, len(routes))
	var rest []Route
	for _, r := range routes {
		if r.TransportName == best.TransportName && r.Endpoint == best.Endpoint {
			out = append(out, r)
		} else {
			rest = append(rest, r)
		}
	}
	if len(out) == 0 {
		// Запомненного маршрута больше нет среди актуальных (сменился
		// DNS) — идём обычным порядком.
		return routes
	}
	return append(out, rest...)
}

func (d *Dialer) record(r Route, dur time.Duration, err error) {
	key := r.String()

	d.mu.Lock()
	defer d.mu.Unlock()

	st := d.stats[key]
	if st == nil {
		st = &RouteStats{Route: key}
		d.stats[key] = st
	}
	st.Attempts++
	st.LastDuration = dur
	if err != nil {
		st.Failures++
		st.LastError = err.Error()
		return
	}
	st.Successes++
	st.LastError = ""
	if st.BestDuration == 0 || dur < st.BestDuration {
		st.BestDuration = dur
	}
}

func (d *Dialer) demoteBroken(routes []Route) []Route {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.broken) == 0 {
		return routes
	}
	now := d.now()
	var ok, down []Route
	for _, r := range routes {
		if until, b := d.broken[r.String()]; b && now.Before(until) {
			down = append(down, r)
		} else {
			ok = append(ok, r)
		}
	}
	return append(ok, down...)
}

// ReportBroken понижает маршрут последнего соединения на endpoint на
// BrokenCooldown: соединение установилось, но не работает (рукопожатие
// протокола молчит, вызовы без единого байта ответа —
// docs/transport-trust.md §4). Запомненный маршрут сбрасывается, и
// следующий Connect начнёт с другого. Без соединения на endpoint — ничего.
func (d *Dialer) ReportBroken(endpoint ports.Endpoint) {
	d.mu.Lock()
	defer d.mu.Unlock()
	r, ok := d.selected[endpoint]
	if !ok {
		return
	}
	d.broken[r.String()] = d.now().Add(d.cooldown)
	delete(d.best, endpoint)
	delete(d.bestAt, endpoint)
	delete(d.selected, endpoint)
}

// ResetRoutes drops observations specific to the previous default network.
func (d *Dialer) ResetRoutes() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.generation++
	d.cancelNetwork()
	d.network, d.cancelNetwork = context.WithCancel(context.Background())
	if d.closed {
		d.cancelNetwork()
	}
	clear(d.best)
	clear(d.bestAt)
	clear(d.broken)
	clear(d.selected)
}

// Selected — маршрут последнего установленного соединения на endpoint:
// транспорт, семейство и адрес, фактически выбранные лестницей.
func (d *Dialer) Selected(endpoint ports.Endpoint) (Route, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	r, ok := d.selected[endpoint]
	return r, ok
}

// Stats возвращает копию накопленной статистики — для Developer Tools
// (Phase 16, Network Lab) и диагностики.
func (d *Dialer) Stats() []RouteStats {
	d.mu.Lock()
	defer d.mu.Unlock()

	out := make([]RouteStats, 0, len(d.stats))
	for _, st := range d.stats {
		out = append(out, *st)
	}
	return out
}

// Close — см. ports.Transport.
//
// Не закрывает вложенные транспорты: их создал и передал вызывающий,
// он же отвечает за их жизненный цикл. Двойное владение (autodial
// закрывает то, что ему передали) сделало бы неочевидным, кто именно
// обязан вызвать Close у quic/tcp адаптеров.
func (d *Dialer) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	d.cancelNetwork()
	return nil
}
