package transportmanager

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/netip"
	"sync"
	"time"
)

type Manager struct {
	mu                                    sync.Mutex
	cfg                                   Config
	driver                                Driver
	trust                                 VerifyTrust
	protocol                              Protocol
	network                               NetworkSnapshot
	trustGeneration                       uint64
	runs                                  map[Scope]*run
	quality                               map[Scope]*selector
	closing                               bool
	next                                  uint64
	changed                               chan struct{}
	waiters, sockets, workers, schedulers int
	trace                                 []Event
	traceNext                             int
	operations                            int
	closeErr                              error
}

type run struct {
	id                 uint64
	scope              Scope
	network            NetworkSnapshot
	trustGeneration    uint64
	ctx                context.Context
	cancel             context.CancelFunc
	deadline           time.Time
	start              time.Time
	waiters            map[uint64]context.Context
	leases, operations int
	winner             *candidate
	pending            map[uint64]*candidate
	err                error
	failure            error
	rejectedNative     netip.Addr
	activated          time.Time
	routes             []Route
	turn               uint64
	nextLaunch         time.Time
	dns                runDNS
}

type candidate struct {
	id      uint64
	route   Route
	channel Channel
	peer    netip.Addr
	cancel  context.CancelFunc
}

type Lease struct {
	manager   *Manager
	run       *run
	candidate *candidate
	state     *leaseState
}

// All copies of a Lease share the same state and release exactly one ownership.
type leaseState struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func New(cfg Config, driver Driver, trust VerifyTrust, protocol Protocol) (*Manager, error) {
	if driver == nil || trust == nil || protocol == nil || cfg.Overall <= 0 ||
		cfg.Stagger <= 0 || cfg.Stagger >= cfg.Overall || cfg.MaxSockets < 2 || cfg.MaxWaiters < 1 ||
		cfg.AddressesPerFamily < 1 || cfg.AddressesPerFamily > 8 || cfg.TraceCapacity < 1 {
		return nil, errors.New("invalid transport manager configuration")
	}
	for _, duration := range cfg.Budgets {
		if duration <= 0 {
			return nil, errors.New("phase budget must be positive")
		}
	}
	return &Manager{cfg: cfg, driver: driver, trust: trust, protocol: protocol, runs: make(map[Scope]*run),
		quality: make(map[Scope]*selector), changed: make(chan struct{}), trace: make([]Event, 0, cfg.TraceCapacity)}, nil
}

func (m *Manager) signal() {
	close(m.changed)
	m.changed = make(chan struct{})
}

func (m *Manager) UpdateNetwork(snapshot NetworkSnapshot) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing || snapshot.Generation <= m.network.Generation {
		return false
	}
	m.network = snapshot
	clear(m.quality)
	for _, r := range m.runs {
		m.stop(r, ErrNetwork)
	}
	m.signal()
	return true
}

func (m *Manager) UpdateTrust(generation uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing || generation <= m.trustGeneration {
		return false
	}
	m.trustGeneration = generation
	clear(m.quality)
	for _, r := range m.runs {
		m.stop(r, ErrTrustChanged)
	}
	m.signal()
	return true
}

func (m *Manager) stop(r *run, err error) {
	if r.err != nil {
		return
	}
	r.err = err
	if r.winner != nil {
		uptime := time.Since(r.activated)
		m.traceEvent(r, r.winner, 0, "active", "ended", reason(err), time.Time{}, uptime)
		if errors.Is(err, ErrCandidates) {
			q := m.selector(r.scope)
			q.lostAt = time.Now()
			key := path{r.winner.route.Transport, r.winner.route.Family}
			stats := q.stats[key]
			stats.Lifetime = blend(stats.Lifetime, uptime)
			q.stats[key] = stats
		}
	}
	r.cancel()
	if m.runs[r.scope] == r {
		delete(m.runs, r.scope)
	}
	m.traceEvent(r, nil, 0, "run", "stopped", reason(err), time.Time{}, 0)
	m.signal()
}

func (m *Manager) Acquire(ctx context.Context, scope Scope) (*Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if scope.Role == "" {
		return nil, ErrProtocol
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.closing {
		return nil, ErrClosed
	}
	if !m.network.Complete || m.network.Blocked || !m.network.IPv4 && !m.network.IPv6 ||
		m.network.Handle != 0 && (m.network.Bind == nil || m.network.Resolve == nil) {
		return nil, ErrNetwork
	}
	if m.waiters >= m.cfg.MaxWaiters || m.runs[scope] == nil && (len(m.runs) >= m.cfg.MaxWaiters || m.schedulers >= m.cfg.MaxWaiters) {
		return nil, ErrCapacity
	}
	m.next++
	id := m.next
	requestDeadline, _ := ctx.Deadline()
	r := m.runs[scope]
	if r != nil && r.channelLost() {
		m.stop(r, ErrCandidates)
		r = nil
	}
	if r == nil {
		start := time.Now()
		runContext, cancel := context.WithCancel(context.Background())
		r = &run{id: id, scope: scope, network: m.network, trustGeneration: m.trustGeneration,
			ctx: runContext, cancel: cancel, start: start, deadline: start.Add(m.cfg.Overall), pending: make(map[uint64]*candidate), waiters: make(map[uint64]context.Context)}
		r.routes = m.routes(r)
		r.turn = id
		r.nextLaunch = start
		m.runs[scope] = r
		m.schedulers++
		go m.schedule(r)
	}
	r.waiters[id] = ctx
	m.waiters++
	m.traceEvent(r, nil, id, "request", "waiting", "", requestDeadline, 0)
	var outcome error
	defer func() {
		delete(r.waiters, id)
		m.waiters--
		state := "leased"
		if outcome != nil {
			state = "ended"
		}
		m.traceEvent(r, nil, id, "request", state, reason(outcome), requestDeadline, 0)
		m.stopUnused(r)
	}()

	for {
		if outcome = ctx.Err(); outcome != nil {
			return nil, outcome
		}
		if outcome = r.err; outcome != nil {
			return nil, outcome
		}
		if r.channelLost() {
			m.stop(r, ErrCandidates)
			outcome = r.err
			return nil, outcome
		}
		if r.winner != nil {
			r.leases++
			lifetime, cancel := context.WithCancel(r.ctx)
			return &Lease{manager: m, run: r, candidate: r.winner, state: &leaseState{lifetime, cancel}}, nil
		}
		changed := m.changed
		m.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		m.mu.Lock()
	}
}

func (m *Manager) stopUnused(r *run) {
	if len(r.waiters) == 0 && r.leases == 0 && r.operations == 0 {
		m.stop(r, context.Canceled)
	}
}

func (l *Lease) Route() Route { return l.candidate.route }

// PeerFamily reports the connected family when the driver can observe it.
func (l *Lease) PeerFamily() Family { return peerFamily(l.candidate) }

func (l *Lease) Done() <-chan struct{} { return l.state.ctx.Done() }

// ExchangeControl borrows an exchange for the duration of a synchronous
// callback. The callback must finish using its reader/writer before returning.
// Release cancels that lease's operations, while a transport error classified
// as channel loss fences every lease before this call returns.
func (l *Lease) ExchangeControl(ctx context.Context, exchange func(io.ReadWriter) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m := l.manager
	m.mu.Lock()
	if l.state.ctx.Err() != nil || l.run.channelLost() {
		m.mu.Unlock()
		return ErrClosed
	}
	channel, ok := l.candidate.channel.(ControlChannel)
	if !ok || exchange == nil {
		m.mu.Unlock()
		return ErrProtocol
	}
	l.run.operations++
	m.operations++
	m.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(l.state.ctx, cancel)
	defer func() {
		stop()
		cancel()
		m.mu.Lock()
		l.run.operations--
		m.operations--
		m.stopUnused(l.run)
		m.signal()
		m.mu.Unlock()
	}()
	if l.state.ctx.Err() != nil {
		return ErrClosed
	}
	err := channel.ExchangeControl(ctx, exchange)
	m.mu.Lock()
	if errors.Is(err, ErrChannelLost) || l.run.channelLost() {
		// The operation retains this responsibility even after its lease
		// was released. It can only fence the run it actually used.
		m.stop(l.run, ErrCandidates)
	}
	m.mu.Unlock()
	return err
}

func (l *Lease) Release() {
	m := l.manager
	m.mu.Lock()
	defer m.mu.Unlock()
	if l.state.cancel == nil {
		return
	}
	l.state.cancel()
	l.state.cancel = nil
	l.run.leases--
	m.stopUnused(l.run)
}

// Invalidate fences this acquisition after the consumer observes channel loss.
// A stale lease cannot invalidate a new run for the same scope.
func (l *Lease) Invalidate() {
	m := l.manager
	m.mu.Lock()
	defer m.mu.Unlock()
	if l.state.cancel != nil {
		m.stop(l.run, ErrCandidates)
	}
}

func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closing = true
	for _, r := range m.runs {
		m.stop(r, ErrClosed)
	}
	for m.workers > 0 || m.schedulers > 0 || m.operations > 0 {
		changed := m.changed
		m.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		m.mu.Lock()
		if err := ctx.Err(); err != nil && (m.workers > 0 || m.schedulers > 0 || m.operations > 0) {
			return err
		}
	}
	return m.closeErr
}

func reason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, ErrTrustScope), errors.Is(err, ErrTrustChanged):
		return "trust"
	case errors.Is(err, ErrNetwork):
		return "network_generation"
	case errors.Is(err, ErrNotReady):
		return "not_ready"
	case errors.Is(err, ErrProtocol):
		return "protocol"
	case errors.Is(err, ErrClosed):
		return "shutdown"
	case errors.Is(err, ErrCandidates):
		return "unavailable"
	default:
		return "channel_error"
	}
}

func (m *Manager) traceEvent(r *run, c *candidate, request uint64, phase, state, why string, deadline time.Time, duration time.Duration) {
	e := Event{At: time.Now(), RequestID: request, RunID: r.id, Generation: r.network.Generation,
		TrustGeneration: r.trustGeneration, Phase: phase, State: state, Reason: why, Deadline: deadline, Duration: duration,
		SocketReservations: m.sockets, CandidateWorkers: m.workers, SchedulerWorkers: m.schedulers}
	if c != nil {
		e.Route, e.CandidateID, e.PeerFamily = c.route, c.id, peerFamily(c)
	}
	if len(m.trace) < cap(m.trace) {
		m.trace = append(m.trace, e)
		return
	}
	m.trace[m.traceNext] = e
	m.traceNext = (m.traceNext + 1) % cap(m.trace)
}

func (m *Manager) Events() []Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append(append([]Event(nil), m.trace[m.traceNext:]...), m.trace[:m.traceNext]...)
}

func (m *Manager) Quality(scope Scope, route Route) Quality {
	m.mu.Lock()
	defer m.mu.Unlock()
	if q := m.quality[scope]; q != nil {
		return q.stats[path{route.Transport, route.Family}]
	}
	return Quality{}
}

func (m *Manager) selector(scope Scope) *selector {
	q := m.quality[scope]
	if q == nil {
		if len(m.quality) >= m.cfg.MaxWaiters {
			for key := range m.quality {
				delete(m.quality, key)
				break
			}
		}
		q = &selector{stats: make(map[path]Quality)}
		m.quality[scope] = q
	}
	return q
}

func checkReply(want Challenge, got Reply, err error) error {
	if err != nil {
		return err
	}
	if got.Challenge != want {
		return ErrProtocol
	}
	if !got.Accepted {
		return ErrNotReady
	}
	return nil
}

func checkTLS(state tls.ConnectionState) error {
	if state.Version != tls.VersionTLS13 || !state.HandshakeComplete {
		return ErrTrustScope
	}
	return nil
}

func (r *run) channelLost() bool {
	if r.winner != nil {
		select {
		case <-r.winner.channel.Done():
			return true
		default:
		}
	}
	return false
}

func peerFamily(c *candidate) Family {
	if c.peer.Is4() {
		return IPv4
	}
	if c.peer.Is6() {
		return IPv6
	}
	return c.route.Family
}
