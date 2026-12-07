package dispatcher

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/servertrust"
	"github.com/wiloris/photon/photon-core/services/autodial"
	"github.com/wiloris/photon/photon-core/services/session"
	"github.com/wiloris/photon/photon-core/services/truststore"
)

// Доверие к серверу в Core — этап 3 ADR «Доверие к серверу» (§11.2, §4.5; нормативная проверка —
// docs/server-trust.md §4, реализация — servertrust.Verifier), перенесённый с claude/server-trust-stage1
// на рабочую линию с одним изменением модели: адрес проверки §4.5 п. 3 — адрес конечной точки каждого
// соединения (transport_factory.go), а не адрес из конфигурации инстанса. Иначе подписка и медиа к цели,
// заданной действием 814 во время работы, проверялись бы по чужому адресу (R-09 рецензии Фазы 2).
//
// Секция config_json `bridge.tls.trust` = {roots_pem, policy_oid, status_path, baseline_status_b64,
// state_path}. Статус (ADR ред. 11 §11.2, PC-3) — QUIC-режим trust_status по ОТДЕЛЬНОМУ соединению с той же
// проверкой; источник — bridge.endpoint, без него — текущая цель подписки 814.

// TrustOptions — разобранная секция bridge.tls.trust.
type TrustOptions struct {
	Verifier *servertrust.Verifier
	// Endpoint — точка "bridge" и её OID политики (ADR §4.2).
	Endpoint servertrust.Endpoint
	// StatusPath — путь status.dsse на точке (ADR §4.4). Core его не запрашивает (статус — QUIC trust_status).
	StatusPath string
	// Baseline — базовый статус сборки (ADR §4.4, §4.7); nil — нет. Проверен ApplyBaseline при разборе.
	Baseline []byte
	// StatePath — файл состояния доверия для инстанса без storage (ADR §4.7, desktop).
	StatePath string
	// BaselineDelegation — базовое делегирование ключей свежести сборки (ADR-135 п. 5); nil — нет.
	BaselineDelegation []byte
}

var (
	policyOIDRe  = regexp.MustCompile(`^[0-9]+(\.[0-9]+)+$`)
	errNoTrustIP = errors.New("dispatcher: bridge.tls.trust требует IP-литерал в адресе конечной точки (ADR §4.5 п. 3)")
)

type wireTrust struct {
	RootsPEM    []string `json:"roots_pem"`
	PolicyOID   string   `json:"policy_oid"`
	StatusPath  string   `json:"status_path"`
	BaselineB64 string   `json:"baseline_status_b64"`
	StatePath   string   `json:"state_path"`
	// BaselineDelegationB64 — базовое делегирование ключей свежести (ADR-135 п. 5).
	BaselineDelegationB64 string `json:"baseline_delegation_b64"`
	// Point — точка ServerTrust: "bridge" (по умолчанию) или "server" — Photon Server (ADR-134 п. 4).
	Point string `json:"point"`
}

// parseTrust строго проверяет секцию: любая ошибка — ошибка конфигурации, а не тихий откат к
// стандартной проверке (откат выдал бы непроверенное соединение за проверенное).
func parseTrust(w *wireTrust) (*TrustOptions, error) {
	// Порог статуса — 2 из 3 (ADR §0 п. 1); с одним корнем порог недостижим.
	if len(w.RootsPEM) < 2 {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.roots_pem: нужно не меньше двух корней, получено %d", len(w.RootsPEM))
	}
	roots := make([]*x509.Certificate, 0, len(w.RootsPEM))
	for i, s := range w.RootsPEM {
		b, rest := pem.Decode([]byte(s))
		if b == nil || b.Type != "CERTIFICATE" || strings.TrimSpace(string(rest)) != "" {
			return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.roots_pem[%d]: ожидается ровно один PEM CERTIFICATE", i)
		}
		c, err := x509.ParseCertificate(b.Bytes)
		if err != nil {
			return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.roots_pem[%d]: %w", i, err)
		}
		roots = append(roots, c)
	}
	v, err := servertrust.NewVerifier(roots)
	if err != nil {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust: %w", err)
	}
	if !policyOIDRe.MatchString(w.PolicyOID) {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.policy_oid: %q не OID в десятичной записи", w.PolicyOID)
	}
	if w.StatusPath != "" && !strings.HasPrefix(w.StatusPath, "/") {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.status_path: %q не абсолютный путь", w.StatusPath)
	}
	if w.StatePath != "" && !filepath.IsAbs(w.StatePath) {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.state_path: %q не абсолютный путь", w.StatePath)
	}
	point := w.Point
	switch point {
	case "":
		point = "bridge"
	case "bridge", "server":
	default:
		return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.point: %q — ожидается bridge или server", w.Point)
	}
	opts := &TrustOptions{
		Verifier:   v,
		Endpoint:   servertrust.Endpoint{Name: point, Policy: w.PolicyOID},
		StatusPath: w.StatusPath,
		StatePath:  w.StatePath,
	}
	if w.BaselineB64 != "" {
		b, err := base64.StdEncoding.Strict().DecodeString(w.BaselineB64)
		if err != nil {
			return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.baseline_status_b64: %v", err)
		}
		// Базовый статус обязан проходить §4.4 на пустом состоянии: неприменимый базовый — ошибка сборки.
		if res, _ := v.ApplyBaseline(servertrust.State{}, b, time.Now()); res.Outcome != servertrust.Applied {
			return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.baseline_status_b64: статус не применим: %s (%v)", res.Outcome, res.Err)
		}
		opts.Baseline = b
	}
	if w.BaselineDelegationB64 != "" {
		b, err := base64.StdEncoding.Strict().DecodeString(w.BaselineDelegationB64)
		if err != nil {
			return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.baseline_delegation_b64: %v", err)
		}
		if res, _ := v.ApplyDelegation(servertrust.State{}, servertrust.FreshState{}, b, time.Now()); res.Outcome != servertrust.Applied {
			return nil, fmt.Errorf("dispatcher: config_json: bridge.tls.trust.baseline_delegation_b64: делегирование не применимо: %s (%v)", res.Outcome, res.Err)
		}
		opts.BaselineDelegation = b
	}
	return opts, nil
}

// endpointIP — IP-литерал адреса конечной точки: по нему Go соединяется без разрешения имени, и он же —
// `addr` проверки §4.5 п. 3.
func endpointIP(endpoint string) (string, error) {
	host, _, err := net.SplitHostPort(endpoint)
	if err != nil {
		return "", errNoTrustIP
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return "", errNoTrustIP
	}
	return ip.String(), nil
}

// trustGuard — состояние доверия инстанса; адрес проверки задаёт каждое соединение.
type trustGuard struct {
	opts *TrustOptions
	now  func() time.Time

	mu sync.Mutex
	st servertrust.State
	// store — хранилище состояния (ADR §4.7); nil только в модульных тестах guard.
	store *truststore.Store
	// storeErr — последняя ошибка записи; состояние в памяти при этом уже новое (отзыв действует).
	storeErr error

	// gen — поколение состояния доверия: растёт, когда статус сужает доверие (отзыв, недоверие,
	// min_leaf_not_before). live — соединения, прошедшие §4.5 в текущем поколении (connect).
	gen  uint64
	live map[*trustedConn]struct{}

	// fs — состояние свежести (ADR-135), del — конверт текущего делегирования (для записи).
	fs  servertrust.FreshState
	del []byte
	// refresh — одно получение статуса (Dispatcher.refreshTrust); nil — только модульные тесты guard.
	// refreshing serializes on-demand refresh and lets canceled callers stop waiting.
	refresh    func(ctx context.Context) error
	refreshing chan struct{}
	// bundleRefresh serializes fetching and publishing the status and freshness
	// bundle across both the periodic and on-demand paths.
	bundleRefresh chan struct{}
	// onConnected — после каждого доверенного подключения (Dispatcher.startTrustRefresh): цикл обновления и
	// истечения свежести обязан работать при любом соединении — медиа и регистрация идут мимо action-сессии.
	onConnected func()

	// freshAt, freshLeft — монотонная граница свежести в пределах процесса: в момент принятия утверждения
	// (или чтения его из записи) запоминается, сколько ему осталось, и время отсчитывается по монотонным
	// часам (time.Since). Отвод настенных часов (подмена NTP атакующим, который же блокирует новые
	// утверждения) срок не продлевает. since — только ради тестов.
	freshAt   time.Time
	freshLeft time.Duration
	since     func(time.Time) time.Duration

	// clockFloor — нижняя граница времени между запусками (D-4): наибольшее наблюдённое время, но не дальше
	// expires_at последнего утверждения (ошибочный скачок часов вперёд не запирает клиента). Хранится в записи
	// свежести; T проверки свежести = max(часы, clockFloor).
	clockFloor time.Time
}

func newTrustGuard(opts *TrustOptions) *trustGuard {
	return &trustGuard{
		opts: opts, now: trustNow, since: time.Since, live: map[*trustedConn]struct{}{},
		fs: servertrust.FreshState{Revoked: map[string]bool{}}, refreshing: make(chan struct{}, 1),
		bundleRefresh: make(chan struct{}, 1),
	}
}

// trustNow — настенные часы проверки доверия; переменная — ради испытаний отката часов (D-4).
var trustNow = time.Now

// persistClock — записать состояние свежести с нижней границей времени (D-4).
func (g *trustGuard) persistClock() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.saveFreshLocked()
}

func (g *trustGuard) saveFreshLocked() {
	if g.store == nil {
		return
	}
	if err := g.store.SaveFresh(g.del, g.fs, g.clockFloor); err != nil {
		g.storeErr = err
	}
}

// clockLocked — время проверки свежести: часы, но не раньше нижней границы (D-4).
func (g *trustGuard) clockLocked() time.Time {
	c := g.now()
	if g.clockFloor.After(c) {
		return g.clockFloor
	}
	return c
}

// observeLocked — поднять нижнюю границу до наблюдённого времени, не дальше expires_at текущего утверждения.
func (g *trustGuard) observeLocked(c time.Time) {
	if g.fs.FreshEnv == nil {
		return
	}
	if lim := g.fs.Fresh.ExpiresAt; c.After(lim) {
		c = lim
	}
	if c.After(g.clockFloor) {
		g.clockFloor = c
	}
}

// ErrTrustStale — статус доверия не свеж (ADR-135 п. 3): подключения к точке нет, и следующая ступень лестницы
// не пробуется — это отказ доверия, а не сети.
var ErrTrustStale = errors.New("dispatcher: статус доверия не свеж (ADR-135)")

// freshErr — nil, если статус свеж сейчас (docs/server-trust-freshness.md §4.1) и по монотонной границе.
func (g *trustGuard) freshErr() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.freshLocked()
}

func (g *trustGuard) freshLocked() error {
	c := g.clockLocked()
	g.observeLocked(c)
	if err := servertrust.Fresh(g.st, g.fs, c); err != nil {
		return err
	}
	if !g.freshAt.IsZero() && g.since(g.freshAt) >= g.freshLeft {
		return fmt.Errorf("свежесть истекла по монотонным часам (%s с принятия)", g.freshLeft)
	}
	return nil
}

// markFreshLocked — запомнить монотонную границу для текущего утверждения. Вызывается под g.mu, когда
// утверждение принято или прочитано из записи.
func (g *trustGuard) markFreshLocked() {
	until, err := servertrust.FreshUntil(g.st, g.fs)
	if err != nil {
		g.freshAt, g.freshLeft = time.Time{}, 0
		return
	}
	t := g.clockLocked()
	if g.st.TFloor.After(t) {
		t = g.st.TFloor
	}
	g.freshAt, g.freshLeft = time.Now(), until.Sub(t)
}

// freshUntil — до какого момента статус свеж; нулевое — не свеж.
func (g *trustGuard) freshUntil() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	t, err := servertrust.FreshUntil(g.st, g.fs)
	if err != nil {
		return time.Time{}
	}
	if !g.freshAt.IsZero() {
		if m := g.clockLocked().Add(g.freshLeft - g.since(g.freshAt)); m.Before(t) {
			t = m
		}
	}
	return t
}

// ensureFresh — правило §6: без свежести одна попытка получить статус. Недоступность всех маршрутов при этом —
// сетевая ошибка (её и возвращаем: выдавать её за отказ доверия было бы неверной диагностикой); всё прочее —
// ErrTrustStale. Ни в одном случае лестница дальше не идёт: это решение до Connect.
func (g *trustGuard) ensureFresh(ctx context.Context) error {
	if g.freshErr() == nil {
		return nil
	}
	select {
	case g.refreshing <- struct{}{}:
		defer func() { <-g.refreshing }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if g.freshErr() == nil { // статус получило параллельное подключение
		return nil
	}
	var rerr error
	if g.refresh != nil {
		rerr = g.refresh(ctx)
	}
	ferr := g.freshErr()
	if ferr == nil {
		return nil
	}
	if rerr != nil && !isUntrustedServer(rerr) {
		var nr *autodial.ErrNoRoute
		if errors.As(rerr, &nr) && !nr.Stopped {
			return rerr
		}
		if ctx.Err() != nil {
			return rerr
		}
	}
	if rerr != nil {
		return fmt.Errorf("%w: %v; получение статуса: %w", ErrTrustStale, ferr, rerr)
	}
	return fmt.Errorf("%w: %v", ErrTrustStale, ferr)
}

// ErrTrustChanged — состояние доверия сузилось, пока шло подключение: соединение проверено по прежнему
// состоянию и закрыто, не возвращено. Повтор подключения проходит §4.5 заново.
var ErrTrustChanged = errors.New("dispatcher: состояние доверия изменилось во время подключения")

// connect — Connect под наблюдением состояния доверия (ADR §4.4 п. 7). Соединение, проверенное до сужения
// доверия, не переживает его: закрывается, если сужение пришло во время подключения, и закрывается
// applyStatus, если после. Так разрыв не зависит от того, какая сессия держит соединение и в каком она
// состоянии (подключение ещё идёт, медиасессия ещё не сохранена) — interruptSessions этого не покрывает.
func (g *trustGuard) connect(ctx context.Context, tr ports.Transport, ep ports.Endpoint) (ports.Connection, error) {
	if err := g.ensureFresh(ctx); err != nil {
		return nil, err
	}
	g.mu.Lock()
	gen := g.gen
	g.mu.Unlock()
	c, err := tr.Connect(ctx, ep)
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	if g.gen != gen {
		g.mu.Unlock()
		_ = c.Close()
		return nil, ErrTrustChanged
	}
	tc := &trustedConn{Connection: c, g: g}
	g.live[tc] = struct{}{}
	hook := g.onConnected
	g.mu.Unlock()
	if hook != nil {
		hook()
	}
	return tc, nil
}

// narrowedLocked — новое поколение: все живые соединения закрываются. Вызывается под g.mu; закрытие — вне его.
func (g *trustGuard) narrowedLocked() []*trustedConn {
	g.gen++
	out := make([]*trustedConn, 0, len(g.live))
	for c := range g.live {
		out = append(out, c)
	}
	g.live = map[*trustedConn]struct{}{}
	return out
}

// trustedConn — соединение, прошедшее §4.5; Close снимает его с учёта.
type trustedConn struct {
	ports.Connection
	g *trustGuard
}

func (c *trustedConn) MarkRouteBroken() bool {
	if route, ok := c.Connection.(interface{ MarkRouteBroken() bool }); ok {
		return route.MarkRouteBroken()
	}
	return false
}

// ExportKeyingMaterial — пробрасывает TLS exporter адаптера (session.ChannelBinder, ADR-136 п. 2): без него
// обёртка скрыла бы exporter, и вход устройства на доверенном соединении был бы невозможен.
func (c *trustedConn) ExportKeyingMaterial(label string, context []byte, length int) ([]byte, error) {
	b, ok := c.Connection.(session.ChannelBinder)
	if !ok {
		return nil, session.ErrNoChannelBinding
	}
	return b.ExportKeyingMaterial(label, context, length)
}

func (c *trustedConn) Close() error {
	c.g.mu.Lock()
	delete(c.g.live, c)
	c.g.mu.Unlock()
	return c.Connection.Close()
}

// liveConns — сколько доверенных соединений открыто (тесты).
func (g *trustGuard) liveConns() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.live)
}

// persist записывает новое состояние; вызывается под g.mu. Ошибка записи не откатывает состояние в
// памяти: ослаблять действующий отзыв из-за диска нельзя.
func (g *trustGuard) persist(st servertrust.State, statusSeen bool) {
	if g.store == nil {
		return
	}
	g.storeErr = g.store.Commit(st, statusSeen)
}

// verify — §4.5 по текущему состоянию для адреса addr; возвращает notBefore принятого листа.
func (g *trustGuard) verify(cs tls.ConnectionState, addr string) (time.Time, error) {
	// Пустой addr x509.Verify понял бы как «имя не проверять» — здесь это отказ, не пропуск шага 4.
	if addr == "" {
		return time.Time{}, &servertrust.ChainError{Code: servertrust.CodeAddr, Err: errNoTrustIP}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	st, nb, err := g.opts.Verifier.VerifyChain(g.st, cs.PeerCertificates, g.opts.Endpoint, addr, g.now())
	if err != nil {
		return time.Time{}, err
	}
	if !st.Equal(g.st) { // §4.6: t_floor поднят принятым соединением
		g.persist(st, false)
	}
	g.st = st
	return nb, nil
}

// applyStatus — §6 с U = leafNotBefore + 24 ч. trustChanged — изменилось что-то, способное отвергнуть уже
// принятую цепочку (отзыв, недоверие, min_leaf_not_before).
//
// При сужении доверия все соединения, прошедшие §4.5 по прежнему состоянию, закрываются здесь же.
func (g *trustGuard) applyStatus(env []byte, leafNotBefore time.Time) (res servertrust.Result, trustChanged bool) {
	var stale []*trustedConn
	defer func() {
		for _, c := range stale {
			_ = c.Close()
		}
	}()
	g.mu.Lock()
	defer g.mu.Unlock()
	res, ns := g.opts.Verifier.ApplyStatus(g.st, env, g.now(), leafNotBefore.Add(24*time.Hour))
	switch res.Outcome {
	case servertrust.Replay, servertrust.Stale:
		g.persist(g.st, true) // статус получен по проверенному соединению — reset_pending снимается
		return res, false
	case servertrust.Applied:
	default:
		return res, false
	}
	// Множества отзыва только растут (ApplyStatus шаг 7), поэтому сравнения длины достаточно.
	trustChanged = len(ns.Revoked) != len(g.st.Revoked) || len(ns.Distrusted) != len(g.st.Distrusted) ||
		!ns.MinLeafNotBefore.Equal(g.st.MinLeafNotBefore)
	g.persist(ns, true)
	g.st = ns
	if trustChanged {
		stale = g.narrowedLocked()
	}
	return res, trustChanged
}

// applyFresh — делегирование и утверждение свежести из того же ответа trust_status (§5: после статуса).
// Если статус перестал быть свежим (новая версия делегирования без утверждения, отзыв ключа F), соединения,
// открытые как свежие, закрываются — так же, как при сужении доверия.
func (g *trustGuard) applyFresh(delegation, freshness []byte) (dres, fres servertrust.Result) {
	var stale []*trustedConn
	defer func() {
		for _, c := range stale {
			_ = c.Close()
		}
	}()
	g.mu.Lock()
	defer g.mu.Unlock()
	was := g.freshLocked() == nil
	changed := false
	if delegation != nil {
		var ns servertrust.FreshState
		dres, ns = g.opts.Verifier.ApplyDelegation(g.st, g.fs, delegation, g.clockLocked())
		if dres.Outcome == servertrust.Applied {
			g.fs, g.del, changed = ns, append([]byte(nil), delegation...), true
		}
	}
	if freshness != nil {
		var ns servertrust.FreshState
		fres, ns = g.opts.Verifier.ApplyFreshness(g.st, g.fs, freshness, g.clockLocked())
		if fres.Outcome == servertrust.Accepted {
			g.fs, changed = ns, true
			g.markFreshLocked()
		}
	}
	if changed {
		g.observeLocked(g.clockLocked())
		g.saveFreshLocked()
	}
	if was && g.freshLocked() != nil {
		stale = g.narrowedLocked()
	}
	return dres, fres
}

// expire — свежесть истекла и не восстановлена: соединения, открытые как свежие, закрываются (§6). before
// вызывается до закрытия (прерывание сессий): иначе действие, попавшее между закрытием соединения и
// прерыванием сессии, получало бы сетевую ошибку записи вместо отказа доверия при переподключении.
func (g *trustGuard) expire(before func()) int {
	g.mu.Lock()
	if g.freshLocked() == nil || len(g.live) == 0 {
		g.mu.Unlock()
		return 0
	}
	g.mu.Unlock()
	// Сначала сессии: прерванная сессия старое соединение больше не отдаёт, и действие после истечения не уйдёт
	// по нему, пока соединения ещё учтены и открыты (иначе окно между снятием с учёта и прерыванием).
	if before != nil {
		before()
	}
	g.mu.Lock()
	stale := g.narrowedLocked()
	g.mu.Unlock()
	for _, c := range stale {
		_ = c.Close()
	}
	return len(stale)
}

func (g *trustGuard) state() servertrust.State {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.st.Clone()
}

// setState — только для тестов.
func (g *trustGuard) setState(st servertrust.State) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.st = st.Clone()
}

// Получение статуса доверия (ADR ред. 11 §11.2).
const (
	DefaultTrustRefresh = time.Hour
	trustRetry          = 30 * time.Second
)

var errNoTrustLeaf = errors.New("dispatcher: trust status: лист статусного соединения не зафиксирован")

// statusEndpoint — точка получения статуса: bridge.endpoint, без него — текущая цель подписки (814).
func (d *Dispatcher) statusEndpoint() ports.Endpoint {
	if d.cfg.Endpoint != "" {
		return d.cfg.Endpoint
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.target.endpoint
}

// refreshTrust — одно получение и применение статуса. Ошибка — «статус не получен»: состояние не меняется.
func (d *Dispatcher) refreshTrust(ctx context.Context) (servertrust.Result, error) {
	select {
	case d.guard.bundleRefresh <- struct{}{}:
		defer func() { <-d.guard.bundleRefresh }()
	case <-ctx.Done():
		return servertrust.Result{}, ctx.Err()
	}
	ep := d.statusEndpoint()
	if ep == "" {
		return servertrust.Result{}, ErrNoEndpoint
	}
	// Адрес проверки задаёт каждый маршрут лестницы (transport_factory.go); имя без bridge.addresses
	// отвергается там же, без сети.
	tr := statusTransport(d.cfg, d.guard)
	defer tr.Close()
	cctx, cancel := context.WithTimeout(ctx, d.cfg.ConnectTimeout+d.cfg.CallTimeout)
	defer cancel()
	b, err := session.FetchTrustBundle(cctx, tr, ep)
	if err != nil {
		return servertrust.Result{}, err
	}
	leafNB := b.LeafNotBefore
	if leafNB.IsZero() {
		return servertrust.Result{}, errNoTrustLeaf
	}
	res, changed := d.guard.applyStatus(b.Status, leafNB)
	if changed {
		d.interruptSessions()
	}
	d.guard.applyFresh(b.Delegation, b.Freshness)
	return res, nil
}

// interruptSessions рвёт action-, подписное и медиасоединение: они переподключатся и пройдут §4.5 по новому
// состоянию (ADR §4.4 п. 7). «Закрыть не прошедшие» выполняется как «закрыть все» — строже, не слабее.
func (d *Dispatcher) interruptSessions() {
	d.mu.Lock()
	sess, sub, media := d.sess, d.sub, d.mediaSess
	d.mu.Unlock()
	for _, s := range []*session.Session{sess, sub, media} {
		if s != nil {
			s.Interrupt()
		}
	}
}

// startTrustRefresh запускает цикл получения статуса один раз — после первой попытки подключения.
func (d *Dispatcher) startTrustRefresh() {
	if d.guard == nil {
		return
	}
	d.mu.Lock()
	if d.closed || d.trustLoop {
		d.mu.Unlock()
		return
	}
	d.trustLoop = true
	d.inflight.Add(1)
	d.mu.Unlock()
	go func() {
		defer d.inflight.Done()
		for {
			wait := d.cfg.TrustRefresh
			if _, err := d.refreshTrust(d.ctx); err != nil && trustRetry < wait {
				wait = trustRetry
			}
			d.guard.persistClock() // нижняя граница времени переживает перезапуск (D-4)
			// Истечение свежести — момент пробуждения: обновить статус, а не обновилось — закрыть соединения.
			d.guard.expire(d.interruptSessions)
			if until := d.guard.freshUntil(); !until.IsZero() {
				if left := time.Until(until) + time.Second; left > 0 && left < wait {
					wait = left
				}
			}
			select {
			case <-d.ctx.Done():
				return
			case <-time.After(wait):
			}
		}
	}()
}

// openTrustState открывает хранилище состояния доверия (ADR §4.7): namespace storage инстанса, иначе файл
// trust.state_path. Без места — ошибка: состояние в памяти потеряло бы отзывы при перезапуске.
func (d *Dispatcher) openTrustState() error {
	opts := d.cfg.TLS.Trust
	var b truststore.Backend
	switch {
	case d.st != nil:
		b = truststore.StorageBackend{St: d.st}
	case opts.StatePath != "":
		b = truststore.FileBackend{Path: opts.StatePath}
	default:
		return errors.New("dispatcher: bridge.tls.trust: состояние доверия негде хранить (ADR §4.7)")
	}
	store, l, err := truststore.Open(b, opts.Verifier, opts.Baseline, trustNow())
	if err != nil {
		return fmt.Errorf("dispatcher: %w", err)
	}
	fs, del, floor, ferr := store.LoadFresh(l.State, opts.BaselineDelegation, trustNow())
	d.guard.mu.Lock()
	d.guard.st, d.guard.store = l.State, store
	d.guard.fs, d.guard.del, d.guard.storeErr, d.guard.clockFloor = fs, del, ferr, floor
	d.guard.markFreshLocked()
	d.guard.mu.Unlock()
	return nil
}
