package transportmanager

import (
	"context"
	"crypto/tls"
	"errors"
	"net/netip"
	"slices"
	"time"
)

func (m *Manager) routes(r *run) []Route {
	var routes []Route
	n := r.network
	native := m.cfg.MaxSockets >= 3 && n.IPv4 && n.IPv6 && n.Resolve == nil && n.Bind == nil
	if driver, ok := m.driver.(interface{ allowNativeTCP() bool }); ok {
		native = native && driver.allowNativeTCP()
	}
	q := m.selector(r.scope)
	if n.IPv6 {
		routes = append(routes, Route{QUIC, IPv6, 0})
	}
	if native {
		routes = append(routes, Route{TCP, NativeTCP, 0})
	}
	if n.IPv4 {
		routes = append(routes, Route{QUIC, IPv4, 0})
	}
	if n.IPv4 {
		routes = append(routes, Route{TCP, IPv4, 0})
	}
	if n.IPv6 {
		routes = append(routes, Route{TCP, IPv6, 0})
	}
	// Put the opposite protocol immediately after the preferred path.
	if i := slices.IndexFunc(routes, func(r Route) bool {
		return path{r.Transport, r.Family} == q.preferred || r.Family == NativeTCP && q.preferred.transport == TCP
	}); i >= 0 {
		routes[0], routes[i] = routes[i], routes[0]
	}
	i := slices.IndexFunc(routes[1:], func(r Route) bool { return r.Transport != routes[0].Transport }) + 1
	if i > 1 {
		routes[1], routes[i] = routes[i], routes[1]
	}
	primary := slices.Clone(routes)
	for index := 1; index < m.cfg.AddressesPerFamily; index++ {
		for _, route := range primary {
			if route.Family != NativeTCP {
				route.AddressIndex = index
				routes = append(routes, route)
			}
		}
	}
	return routes
}

func (m *Manager) schedule(r *run) {
	m.mu.Lock()
	defer func() {
		m.schedulers--
		m.traceEvent(r, nil, 0, "scheduler", "ended", "", r.deadline, 0)
		m.signal()
		m.mu.Unlock()
	}()
	for r.err == nil && r.winner == nil {
		now := time.Now()
		if !now.Before(r.deadline) {
			m.stop(r, context.DeadlineExceeded)
			return
		}
		if len(r.routes) == 0 && len(r.pending) == 0 {
			m.stop(r, errors.Join(ErrCandidates, r.failure))
			return
		}
		wake := r.deadline
		index := m.eligible(r, now)
		if index >= 0 && m.firstEligible(r, now) {
			route := r.routes[index]
			r.routes = slices.Delete(r.routes, index, index+1)
			if route.Transport == TCP && route.Family != NativeTCP {
				// Explicit TCP has started. Do not start a second,
				// overlapping hostname race later in the same run.
				r.routes = slices.DeleteFunc(r.routes, func(r Route) bool { return r.Family == NativeTCP })
			}
			m.launch(r, route)
			r.turn = m.next
			r.nextLaunch = now.Add(m.cfg.Stagger)
			continue
		}
		if now.Before(r.nextLaunch) && len(r.pending) != 0 {
			wake = minTime(wake, r.nextLaunch)
		}
		changed := m.changed
		timer := time.NewTimer(time.Until(wake))
		m.mu.Unlock()
		select {
		case <-timer.C:
		case <-changed:
		}
		timer.Stop()
		m.mu.Lock()
	}
}

// firstEligible rotates successful admissions to the tail. A run waiting
// for more reservations (or for its stagger) cannot block eligible work.
func (m *Manager) firstEligible(r *run, now time.Time) bool {
	for _, older := range m.runs {
		if older.turn < r.turn && m.eligible(older, now) >= 0 {
			return false
		}
	}
	return true
}

func (m *Manager) eligible(r *run, now time.Time) int {
	if r.err != nil || r.winner != nil || !now.Before(r.deadline) ||
		len(r.pending) != 0 && now.Before(r.nextLaunch) || !r.hasWaiter() {
		return -1
	}
	free := m.cfg.MaxSockets - m.sockets
	nativeActive := false
	for _, c := range r.pending {
		nativeActive = nativeActive || c.route.Family == NativeTCP
	}
	nativePending := slices.Contains(r.routes, Route{TCP, NativeTCP, 0})
	if free == 1 && nativePending {
		// Native TCP costs two slots. Give its single-address replacement
		// the available slot rather than forcing it behind UDP.
		if i := slices.IndexFunc(r.routes, func(route Route) bool {
			return route.Transport == TCP && route.Family != NativeTCP
		}); i >= 0 {
			return i
		}
	}
	return slices.IndexFunc(r.routes, func(route Route) bool {
		explicitTCP := route.Transport == TCP && route.Family != NativeTCP
		return !(explicitTCP && (nativeActive || nativePending)) && route.sockets() <= free
	})
}

func (m *Manager) launch(r *run, route Route) {
	m.next++
	ctx, cancel := context.WithCancel(r.ctx)
	c := &candidate{id: m.next, route: route, cancel: cancel}
	r.pending[c.id] = c
	m.sockets += route.sockets()
	m.workers++
	m.traceEvent(r, c, 0, "candidate", "created", "", r.deadline, 0)
	go m.runCandidate(ctx, r, c)
	m.signal()
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

type attempt struct {
	m     *Manager
	r     *run
	c     *candidate
	ctx   context.Context
	times [phaseCount]time.Duration
}

func (a *attempt) phase(p Phase, fn func(context.Context) error) error {
	start := time.Now()
	budget := a.m.cfg.Budgets[p]
	if p == TLS && a.c.route.Transport == QUIC {
		// Native QUIC inseparably performs the transport and TLS handshake.
		budget = min(budget, a.m.cfg.Budgets[Connect])
	}
	deadline := minTime(start.Add(budget), a.r.deadline)
	ctx, cancel := context.WithDeadline(a.ctx, deadline)
	defer cancel()
	a.emit(p.String(), "started", "", deadline, 0)
	expired := make(chan struct{})
	stopTimer := context.AfterFunc(ctx, func() {
		if ctx.Err() == context.DeadlineExceeded {
			a.emit(p.String(), "budget_expired", "timeout", deadline, time.Since(start))
		}
		close(expired)
	})
	err := ctx.Err()
	if err == nil {
		err = fn(ctx)
		if end := ctx.Err(); end != nil && !errors.Is(err, ErrTrustScope) {
			err = end
		}
		if !errors.Is(err, context.Canceled) && !errors.Is(err, ErrTrustScope) && !time.Now().Before(deadline) {
			err = context.DeadlineExceeded
		}
	}
	if !stopTimer() {
		<-expired
	}
	a.times[p] = time.Since(start)
	state := "passed"
	if err != nil {
		state = "failed"
	}
	a.emit(p.String(), state, reason(err), deadline, a.times[p])
	return err
}

func (a *attempt) emit(phase, state, why string, deadline time.Time, duration time.Duration) {
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	a.m.traceEvent(a.r, a.c, 0, phase, state, why, deadline, duration)
}

func (a *attempt) validate() (Channel, error) {
	var target Target
	if err := a.phase(DNS, func(ctx context.Context) (err error) {
		network := a.r.network
		if a.c.route.Family != NativeTCP {
			network.Resolve = a.r.dns.resolve(network.Resolve)
		}
		target, err = a.m.driver.Resolve(ctx, network, a.c.route)
		if err == nil && a.c.route.Transport == TCP && target.Address.IsValid() {
			a.m.mu.Lock()
			alreadyTried := a.r.rejectedNative == target.Address
			a.m.mu.Unlock()
			if alreadyTried {
				return ErrCandidates
			}
		}
		return err
	}); err != nil {
		return nil, err
	}
	var channel Channel
	if err := a.phase(Connect, func(ctx context.Context) (err error) {
		channel, err = a.m.driver.Open(ctx, a.r.network, a.c.route, target)
		if err == nil && channel == nil {
			return ErrCandidates
		}
		return err
	}); err != nil {
		return channel, err
	}
	if addressed, ok := channel.(interface{ peerIP() netip.Addr }); ok {
		a.m.mu.Lock()
		a.c.peer = addressed.peerIP()
		a.m.mu.Unlock()
	}
	var state tls.ConnectionState
	if err := a.phase(TLS, func(ctx context.Context) (err error) {
		state, err = channel.Secure(ctx)
		if err != nil {
			return err
		}
		return checkTLS(state)
	}); err != nil {
		return channel, err
	}
	if err := a.phase(Trust, func(ctx context.Context) error {
		return a.m.trust(ctx, a.r.trustGeneration, state)
	}); err != nil {
		return channel, err
	}
	if framed, ok := channel.(interface{ prepare() error }); ok {
		if err := framed.prepare(); err != nil {
			return channel, err
		}
	}
	challenge := Challenge{Nonce: a.c.id, Role: a.r.scope.Role, Version: WireVersion}
	if err := a.phase(Probe, func(ctx context.Context) error {
		reply, err := a.m.protocol.Probe(ctx, channel, challenge)
		return checkReply(challenge, reply, err)
	}); err != nil {
		return channel, err
	}
	err := a.phase(Activation, func(ctx context.Context) error {
		reply, err := a.m.protocol.Activate(ctx, channel, challenge)
		return checkReply(challenge, reply, err)
	})
	return channel, err
}

func (m *Manager) runCandidate(ctx context.Context, r *run, c *candidate) {
	start := time.Now()
	a := attempt{m: m, r: r, c: c, ctx: ctx}
	channel, err := a.validate()
	m.mu.Lock()
	delete(r.pending, c.id)
	if c.route.Family == NativeTCP {
		r.rejectedNative = c.peer
	}
	if err == nil {
		select {
		case <-channel.Done():
			err = ErrCandidates
		default:
		}
	}
	won := err == nil && r.hasWaiter() && r.err == nil && r.winner == nil && ctx.Err() == nil && time.Now().Before(r.deadline)
	if won {
		c.channel = channel
		r.winner = c
		r.activated = time.Now()
		for _, other := range r.pending {
			other.cancel()
		}
		m.traceEvent(r, c, 0, "candidate", "active", "", r.deadline, time.Since(start))
	} else if err == nil {
		err = ctx.Err()
		if err == nil {
			err = context.DeadlineExceeded
		}
	}
	if r.err == nil && errors.Is(err, ErrTrustScope) {
		m.stop(r, err)
	}
	if r.err == nil && (won || r.winner == nil && !errors.Is(err, context.Canceled)) {
		if err != nil && !errors.Is(err, ErrCandidates) {
			r.failure = err
		}
		if !errors.Is(err, ErrNotReady) && !errors.Is(err, ErrProtocol) {
			q := m.selector(r.scope)
			var recovery time.Duration
			if won && !q.lostAt.IsZero() {
				recovery = time.Since(q.lostAt)
				q.lostAt = time.Time{}
			}
			q.record(path{c.route.Transport, c.route.Family}, time.Since(start), recovery, a.times, won, errors.Is(err, context.DeadlineExceeded))
		}
	}
	if !won {
		state := "failed"
		if ctx.Err() != nil {
			state = "cancelled"
		}
		m.traceEvent(r, c, 0, "candidate", state, reason(err), r.deadline, time.Since(start))
	}
	m.signal()
	m.mu.Unlock()

	if won {
		select {
		case <-ctx.Done():
		case <-channel.Done():
			m.mu.Lock()
			m.stop(r, ErrCandidates)
			m.mu.Unlock()
		}
	}
	c.cancel()
	if channel != nil {
		closeStart := time.Now()
		a.emit("resource", "closing", "", time.Time{}, 0)
		err := channel.Close()
		m.mu.Lock()
		m.workers--
		if err == nil {
			m.sockets -= c.route.sockets()
			m.traceEvent(r, c, 0, "resource", "closed", "", time.Time{}, time.Since(closeStart))
		} else {
			if m.closeErr == nil {
				m.closeErr = errors.Join(ErrUnconfirmedClose, err)
			}
			m.traceEvent(r, c, 0, "resource", "close_unconfirmed", "channel_error", time.Time{}, time.Since(closeStart))
		}
		m.signal()
		m.mu.Unlock()
		return
	}
	m.mu.Lock()
	m.workers--
	m.sockets -= c.route.sockets()
	m.signal()
	m.mu.Unlock()
}

func (r *run) hasWaiter() bool {
	for _, ctx := range r.waiters {
		if ctx.Err() == nil {
			return true
		}
	}
	return false
}
