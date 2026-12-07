package transportmanager

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

const tick = time.Millisecond

var testScope = Scope{"synthetic", "one"}
var quic4 = Route{QUIC, IPv4, 0}
var quic6 = Route{QUIC, IPv6, 0}
var tcp4 = Route{TCP, IPv4, 0}
var tcp6 = Route{TCP, IPv6, 0}

type step struct {
	delay time.Duration
	err   error
	late  bool
}

type script struct {
	stages      [phaseCount]step
	closeGate   <-chan struct{}
	closeErr    error
	badReply    bool
	tlsVersion  uint16
	openOnError bool
}

type simulation struct {
	routes                      map[Route]script
	channels                    []*fakeChannel
	mu                          sync.Mutex
	opened, closed, activations atomic.Int32
}

type fakeChannel struct {
	sim    *simulation
	plan   script
	route  Route
	done   chan struct{}
	probed bool // each channel has only one candidate worker
}

func (s step) run(ctx context.Context) error {
	if s.delay != 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		if s.late {
			<-timer.C
		} else {
			select {
			case <-timer.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return s.err
}

func (s *simulation) Resolve(ctx context.Context, _ NetworkSnapshot, route Route) (Target, error) {
	plan, ok := s.routes[route]
	if !ok {
		return Target{}, ErrCandidates
	}
	return Target{}, plan.stages[DNS].run(ctx)
}

func (s *simulation) Open(ctx context.Context, _ NetworkSnapshot, route Route, _ Target) (Channel, error) {
	plan := s.routes[route]
	err := plan.stages[Connect].run(ctx)
	if err != nil && !plan.openOnError {
		return nil, err
	}
	c := &fakeChannel{sim: s, plan: plan, route: route, done: make(chan struct{})}
	s.opened.Add(1)
	s.mu.Lock()
	s.channels = append(s.channels, c)
	s.mu.Unlock()
	return c, err
}

func (c *fakeChannel) Secure(ctx context.Context) (tls.ConnectionState, error) {
	version := c.plan.tlsVersion
	if version == 0 {
		version = tls.VersionTLS13
	}
	return tls.ConnectionState{Version: version, HandshakeComplete: true, ServerName: routeLabel(c.route)}, c.plan.stages[TLS].run(ctx)
}

func routeLabel(r Route) string {
	return fmt.Sprintf("%s/%d/%d", r.Transport, r.Family, r.AddressIndex)
}
func (s *simulation) trust(ctx context.Context, _ uint64, state tls.ConnectionState) error {
	for route, plan := range s.routes {
		if routeLabel(route) == state.ServerName {
			return plan.stages[Trust].run(ctx)
		}
	}
	return ErrTrustScope
}
func (c *fakeChannel) Done() <-chan struct{} { return c.done }
func (c *fakeChannel) Close() error {
	if c.plan.closeGate != nil {
		<-c.plan.closeGate
	}
	c.sim.closed.Add(1)
	return c.plan.closeErr
}
func (s *simulation) Probe(ctx context.Context, channel Channel, challenge Challenge) (Reply, error) {
	c := channel.(*fakeChannel)
	c.probed = true
	if c.plan.badReply {
		challenge.Role = "wrong"
	}
	return Reply{challenge, true}, c.plan.stages[Probe].run(ctx)
}
func (s *simulation) Activate(ctx context.Context, channel Channel, challenge Challenge) (Reply, error) {
	c := channel.(*fakeChannel)
	s.activations.Add(1)
	if !c.probed {
		return Reply{}, ErrProtocol
	}
	return Reply{challenge, true}, c.plan.stages[Activation].run(ctx)
}

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.Overall = 100 * tick
	cfg.Stagger = 5 * tick
	cfg.Budgets = [phaseCount]time.Duration{20 * tick, 20 * tick, 20 * tick, 20 * tick, 20 * tick, 20 * tick}
	cfg.AddressesPerFamily = 1
	return cfg
}
func fakeManager(t *testing.T, cfg Config, routes map[Route]script) (*Manager, *simulation) {
	t.Helper()
	s := &simulation{routes: routes}
	m, err := New(cfg, s, s.trust, s)
	if err != nil {
		t.Fatal(err)
	}
	var ipv4, ipv6 bool
	for route := range routes {
		ipv4 = ipv4 || route.Family == IPv4 || route.Family == NativeTCP
		ipv6 = ipv6 || route.Family == IPv6 || route.Family == NativeTCP
	}
	m.UpdateNetwork(NetworkSnapshot{Generation: 1, Complete: true, IPv4: ipv4, IPv6: ipv6, Resolve: fakeResolver})
	t.Cleanup(func() { closeManager(t, m) })
	return m, s
}
func fakeResolver(context.Context, string) ([]netip.Addr, error) { return nil, nil }
func delay(phase Phase, elapsed time.Duration, err error, late bool) script {
	var p script
	p.stages[phase] = step{elapsed, err, late}
	return p
}
func acquire(t *testing.T, m *Manager, ctx context.Context) *Lease {
	t.Helper()
	l, err := m.Acquire(ctx, testScope)
	if err != nil {
		t.Fatalf("%v; trace: %+v", err, m.Events())
	}
	return l
}
func closeManager(t *testing.T, m *Manager) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := m.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
func eventCount(m *Manager, phase, state, reason string) int {
	count := 0
	for _, e := range m.Events() {
		if e.Phase == phase && e.State == state && (reason == "" || e.Reason == reason) {
			count++
		}
	}
	return count
}

func TestRaceAndActivation(t *testing.T) {
	temporary := errors.New("temporary")
	cases := []struct {
		name          string
		first, second Route
		a, b          script
		want          Route
	}{
		{"quic_wins", quic4, tcp4, delay(Probe, 7*tick, nil, false), delay(Probe, 10*tick, nil, false), quic4},
		{"tcp_wins", quic4, tcp4, delay(Probe, 12*tick, nil, false), script{}, tcp4},
		{"ipv4_wins", quic6, quic4, delay(Probe, 18*tick, nil, false), script{}, quic4},
		{"ipv6_wins", quic6, quic4, delay(Activation, 7*tick, nil, false), delay(Activation, 11*tick, nil, false), quic6},
		{"first_unavailable", quic4, tcp4, delay(Connect, 0, temporary, false), script{}, tcp4},
		{"activate_hangs", quic4, tcp4, delay(Activation, 35*tick, nil, true), script{}, tcp4},
		{"activate_error", quic4, tcp4, delay(Activation, 1*tick, temporary, false), script{}, tcp4},
		{"simultaneous", quic4, tcp4, delay(Activation, 10*tick, nil, true), delay(Activation, 5*tick, nil, true), Route{}},
		{"probe_busy", quic4, tcp4, delay(Probe, 0, ErrNotReady, false), script{}, tcp4},
		{"malformed_probe", quic4, tcp4, script{badReply: true}, script{}, tcp4},
		{"read_error", quic4, tcp4, delay(Probe, 0, io.ErrUnexpectedEOF, false), script{}, tcp4},
		{"write_error", quic4, tcp4, delay(Activation, 0, io.ErrShortWrite, false), script{}, tcp4},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m, s := fakeManager(t, testConfig(), map[Route]script{c.first: c.a, c.second: c.b})
				start := time.Now()
				l := acquire(t, m, context.Background())
				if c.want.Transport != "" && l.Route() != c.want {
					t.Fatalf("route=%v want %v", l.Route(), c.want)
				}
				if c.name == "activate_hangs" && time.Since(start) >= testConfig().Budgets[Activation] {
					t.Fatal("TCP waited for timeout of activation")
				}
				if eventCount(m, "candidate", "active", "") != 1 {
					t.Fatal("multiple winners")
				}
				l.Release()
				closeManager(t, m)
				if s.opened.Load() != s.closed.Load() {
					t.Fatal("socket ownership not balanced")
				}
				if eventCount(m, "candidate", "active", "") != 1 {
					t.Fatal("late activation")
				}
			})
		})
	}
}

func TestPhaseBudgetsAndCancellation(t *testing.T) {
	for phase := DNS; phase < phaseCount; phase++ {
		for _, mode := range []string{"phase_timeout", "all_cancel", "generation", "partial_error"} {
			t.Run(phase.String()+"/"+mode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					p := delay(phase, 60*tick, nil, mode == "generation")
					if mode == "partial_error" {
						p = delay(phase, 0, io.ErrUnexpectedEOF, false)
						p.openOnError = true
					}
					m, s := fakeManager(t, testConfig(), map[Route]script{quic6: p})
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					result := make(chan error, 1)
					go func() {
						lease, err := m.Acquire(ctx, testScope)
						if lease != nil {
							lease.Release()
						}
						result <- err
					}()
					synctest.Wait()
					if eventCount(m, phase.String(), "started", "") == 0 {
						t.Fatal("target phase not started")
					}
					switch mode {
					case "all_cancel":
						cancel()
					case "generation":
						if !m.UpdateNetwork(NetworkSnapshot{Generation: 2, Handle: 12, Complete: true, IPv4: true, Bind: func(uint64, uintptr) error { return nil }, Resolve: fakeResolver}) ||
							m.UpdateNetwork(NetworkSnapshot{Generation: 1}) {
							t.Fatal("stale network generation")
						}
					}
					err := <-result
					if err == nil {
						t.Fatal("failed phase produced lease")
					}
					if mode == "generation" && !errors.Is(err, ErrNetwork) {
						t.Fatal(err)
					}
					closeManager(t, m)
					if s.opened.Load() != s.closed.Load() || eventCount(m, "candidate", "active", "") != 0 {
						t.Fatal("leak or late winner")
					}
					if mode == "phase_timeout" && eventCount(m, phase.String(), "failed", "timeout") != 1 {
						t.Fatal("phase timeout not recorded")
					}
				})
			})
		}
	}
}

func TestOverallDeadlineAndBlockedClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		cfg.Overall = 30 * tick
		cfg.MaxSockets = 2
		gate := make(chan struct{})
		p := delay(Activation, 60*tick, nil, true)
		p.closeGate = gate
		m, s := fakeManager(t, cfg, map[Route]script{quic6: p, tcp4: p})
		start := time.Now()
		if _, err := m.Acquire(context.Background(), testScope); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if time.Since(start) != cfg.Overall {
			t.Fatal("overall deadline did not bound waiter")
		}
		for i := 0; i < 5; i++ {
			_, err := m.Acquire(context.Background(), Scope{Role: "second", Partition: fmt.Sprint(i)})
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
		}
		if s.opened.Load() != 2 || s.closed.Load() != 0 || eventCount(m, "resource", "closing", "") != 2 {
			t.Fatal("closing sockets did not retain quota")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*tick)
		defer cancel()
		if err := m.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		close(gate)
		closeManager(t, m)
		if s.closed.Load() != 2 || eventCount(m, "resource", "closed", "") != 2 || eventCount(m, "candidate", "active", "") != 0 {
			t.Fatal("late callback or missing closure")
		}
	})
}

func TestWaiterOwnershipAndReuse(t *testing.T) {
	for _, order := range []string{"short_deadline", "short_cancel", "long_cancel", "both_cancel", "reuse"} {
		t.Run(order, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m, s := fakeManager(t, testConfig(), map[Route]script{quic6: delay(Probe, 10*tick, nil, false)})
				shortDeadline := 30 * tick
				if order == "short_deadline" {
					shortDeadline = 3 * tick
				}
				short, cancelShort := context.WithTimeout(context.Background(), shortDeadline)
				long, cancelLong := context.WithTimeout(context.Background(), 80*tick)
				defer cancelShort()
				defer cancelLong()
				type result struct {
					l   *Lease
					err error
				}
				a, b := make(chan result, 1), make(chan result, 1)
				submit := func(ctx context.Context, out chan<- result) {
					l, err := m.Acquire(ctx, testScope)
					out <- result{l, err}
				}
				go submit(short, a)
				synctest.Wait()
				go submit(long, b)
				synctest.Wait()
				switch order {
				case "short_cancel":
					cancelShort()
				case "long_cancel":
					cancelLong()
				case "both_cancel":
					cancelShort()
					cancelLong()
				}
				ra, rb := <-a, <-b
				wantA := order == "long_cancel" || order == "reuse"
				wantB := order != "long_cancel" && order != "both_cancel"
				if (ra.err == nil) != wantA || (rb.err == nil) != wantB {
					t.Fatalf("short=%v long=%v", ra.err, rb.err)
				}
				if order == "short_deadline" && !errors.Is(ra.err, context.DeadlineExceeded) {
					t.Fatal(ra.err)
				}
				if wantA && wantB {
					if ra.l.candidate != rb.l.candidate {
						t.Fatal("two owners activated separate candidates")
					}
					ra.l.Release()
					select {
					case <-rb.l.Done():
						t.Fatal("released other waiter")
					default:
					}
					reused := acquire(t, m, context.Background())
					if reused.candidate != rb.l.candidate {
						t.Fatal("failed to reuse active candidate")
					}
					reused.Release()
				}
				if wantA {
					ra.l.Release()
				}
				if wantB {
					rb.l.Release()
				}
				closeManager(t, m)
				if s.closed.Load() != s.opened.Load() || s.activations.Load() > 1 {
					t.Fatal("leak or double activation")
				}
			})
		})
	}
}

func TestNetworkAndTrustFences(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, s := fakeManager(t, testConfig(), map[Route]script{quic4: {}, quic6: {}, tcp4: {}, tcp6: {}})
		m.UpdateNetwork(NetworkSnapshot{Generation: 2, Complete: true, IPv4: true})
		l := acquire(t, m, context.Background())
		if l.Route().Family != IPv4 {
			t.Fatal(l.Route())
		}
		m.UpdateNetwork(NetworkSnapshot{Generation: 3, Handle: 11, Complete: true, IPv6: true,
			Resolve: fakeResolver, Bind: func(uint64, uintptr) error { return nil }})
		<-l.Done()
		next := acquire(t, m, context.Background())
		if next.Route().Family != IPv6 || next.candidate == l.candidate {
			t.Fatal("stale candidate")
		}
		l.Invalidate()
		select {
		case <-next.Done():
			t.Fatal("obsolete lease invalidated replacement")
		default:
		}
		m.UpdateTrust(2)
		<-next.Done()
		l.Release()
		next.Release()
		current := acquire(t, m, context.Background())
		s.mu.Lock()
		close(s.channels[len(s.channels)-1].done)
		s.mu.Unlock()
		<-current.Done()
		reconnected := acquire(t, m, context.Background())
		if reconnected.candidate == current.candidate {
			t.Fatal("reused lost channel")
		}
		current.Release()
		reconnected.Release()
		closeManager(t, m)
		if s.opened.Load() != s.closed.Load() {
			t.Fatal("resource leak")
		}
	})
}

func TestTransportRejections(t *testing.T) {
	for _, p := range []script{{tlsVersion: tls.VersionTLS12}, delay(Trust, 0, ErrTrustScope, false), delay(Trust, 0, errors.New("policy"), false)} {
		synctest.Test(t, func(t *testing.T) {
			m, s := fakeManager(t, testConfig(), map[Route]script{quic6: p})
			_, err := m.Acquire(context.Background(), testScope)
			if err == nil || s.activations.Load() != 0 || eventCount(m, "probe", "started", "") != 0 {
				t.Fatal("unsafe fallback")
			}
			closeManager(t, m)
		})
	}
}

func TestNativeTCPDoesNotRaceExplicitTCP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		native := Route{TCP, NativeTCP, 0}
		m, _ := fakeManager(t, testConfig(), map[Route]script{native: delay(Probe, 16*tick, ErrNotReady, false), tcp4: {}, tcp6: {}})
		m.UpdateNetwork(NetworkSnapshot{Generation: 2, Complete: true, IPv4: true, IPv6: true})
		l := acquire(t, m, context.Background())
		if l.Route().Transport != TCP || l.Route().Family == NativeTCP {
			t.Fatal(l.Route())
		}
		var nativeEnd, explicitStart time.Time
		for _, event := range m.Events() {
			if event.Route == native && event.Phase == "probe" && event.State == "failed" {
				nativeEnd = event.At
			}
			if event.Route == l.Route() && event.State == "created" {
				explicitStart = event.At
			}
		}
		if nativeEnd.IsZero() || explicitStart.IsZero() || explicitStart.Before(nativeEnd) {
			t.Fatal("duplicate TCP family race")
		}
		l.Release()
		closeManager(t, m)
	})
}

func TestCandidateStatisticsAndHysteresis(t *testing.T) {
	q := selector{stats: map[path]Quality{}}
	tcp, quic := path{TCP, IPv4}, path{QUIC, IPv4}
	phases := [phaseCount]time.Duration{tick, tick, tick, tick, tick, tick}
	for range 5 {
		q.record(tcp, 20*tick, 30*tick, phases, true, false)
	}
	q.record(tcp, time.Second, time.Second, phases, true, false)
	if q.stats[tcp].Latency != 28*tick || q.stats[tcp].PhaseLatency[Probe] != tick {
		t.Fatal(q.stats[tcp])
	}
	for range 4 {
		q.record(quic, 5*tick, 10*tick, phases, true, false)
	}
	if q.preferred != tcp {
		t.Fatal("outlier flipped preference")
	}
	q.record(quic, 5*tick, 10*tick, phases, true, false)
	if q.preferred != quic {
		t.Fatal("stable gain ignored")
	}
	q.record(quic, 40*tick, 0, phases, false, true)
	if q.stats[quic].Timeout != .2 || q.stats[quic].Success != .8 {
		t.Fatal(q.stats[quic])
	}
}

func TestConcurrentRacesAndNoAddressInTrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, s := fakeManager(t, testConfig(), map[Route]script{quic6: delay(Activation, 10*tick, nil, false), tcp4: {}})
		for range 30 {
			var group sync.WaitGroup
			for range 12 {
				group.Go(func() {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					lease, err := m.Acquire(ctx, testScope)
					if err != nil {
						t.Error(err)
						return
					}
					time.Sleep(2 * tick)
					lease.Release()
				})
			}
			group.Wait()
			synctest.Wait()
			m.mu.Lock()
			if m.workers != 0 || m.sockets != 0 || m.schedulers != 0 {
				t.Error("workers did not converge")
			}
			m.mu.Unlock()
		}
		closeManager(t, m)
		if s.opened.Load() != s.closed.Load() {
			t.Fatal("resources accumulated")
		}
		if strings.Contains(fmt.Sprint(m.Events()), testScope.Role) {
			t.Fatal("request scope leaked in diagnostics")
		}
	})
}

func TestSameFamilyPostConnectFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		second := Route{TCP, IPv4, 1}
		cfg := testConfig()
		cfg.AddressesPerFamily = 2
		m, _ := fakeManager(t, cfg, map[Route]script{tcp4: delay(Probe, 30*tick, nil, false), second: {}})
		now := time.Now()
		l := acquire(t, m, context.Background())
		if l.Route() != second || time.Since(now) >= cfg.Overall {
			t.Fatal("second address not considered")
		}
		l.Release()
	})
}

func TestWaiterCancelAndNetworkChangeConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, s := fakeManager(t, testConfig(), map[Route]script{quic6: delay(Activation, 16*tick, nil, true), tcp4: {}})
		m.UpdateNetwork(NetworkSnapshot{Generation: 2, Complete: true, IPv6: true})
		ctx, cancel := context.WithCancel(context.Background())
		results := make(chan error, 8)
		for range 8 {
			go func() {
				lease, err := m.Acquire(ctx, testScope)
				if lease != nil {
					lease.Release()
				}
				results <- err
			}()
		}
		synctest.Wait()
		go cancel()
		go m.UpdateNetwork(NetworkSnapshot{Generation: 3, Complete: true, IPv4: true})
		for range 8 {
			err := <-results
			if !errors.Is(err, context.Canceled) && !errors.Is(err, ErrNetwork) {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		l := acquire(t, m, context.Background())
		if l.Route() != tcp4 {
			t.Fatal(l.Route())
		}
		l.Release()
		closeManager(t, m)
		if s.closed.Load() != s.opened.Load() || eventCount(m, "candidate", "active", "") != 1 {
			t.Fatal("stale epoch won or leaked")
		}
	})
}

func TestCloseErrorQuarantinesReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		cfg.MaxSockets = 2
		closeErr := errors.New("unconfirmed driver close")
		s := &simulation{routes: map[Route]script{tcp4: {closeErr: closeErr}}}
		m, err := New(cfg, s, s.trust, s)
		if err != nil {
			t.Fatal(err)
		}
		m.UpdateNetwork(NetworkSnapshot{Generation: 1, Complete: true, IPv4: true})
		for range 2 {
			l := acquire(t, m, context.Background())
			l.Release()
			synctest.Wait()
		}
		if _, err := m.Acquire(context.Background(), testScope); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		for range 2 {
			if err := m.Close(context.Background()); !errors.Is(err, ErrUnconfirmedClose) || !errors.Is(err, closeErr) {
				t.Fatalf("close: %v", err)
			}
		}
		if s.opened.Load() != 2 || s.closed.Load() != 2 || m.sockets != 2 || m.workers != 0 {
			t.Fatal("unconfirmed reservations were reused or closed twice")
		}
	})
}

func TestLeaseCopiesReleaseOnce(t *testing.T) {
	m, _ := fakeManager(t, testConfig(), map[Route]script{tcp4: {}})
	first := acquire(t, m, context.Background())
	second := acquire(t, m, context.Background())
	defer second.Release()
	var group sync.WaitGroup
	for range 32 {
		copied := *first
		group.Go(copied.Release)
	}
	group.Wait()
	first.Release()
	select {
	case <-second.Done():
		t.Fatal("copies released an independent lease")
	default:
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if second.run.leases != 1 {
		t.Fatalf("remaining leases: %d", second.run.leases)
	}
}
