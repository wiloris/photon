package transportmanager

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/netip"
	"testing"
	"testing/synctest"
)

func TestSchedulerUsesAvailableTCP(t *testing.T) {
	for _, free := range []int{1, 2, 4} {
		t.Run(fmt.Sprint(free), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := testConfig()
				cfg.MaxSockets = 2 + free
				native := Route{TCP, NativeTCP, 0}
				m, _ := fakeManager(t, cfg, map[Route]script{
					quic4: delay(Connect, 0, ErrCandidates, false),
					quic6: delay(Connect, 0, ErrCandidates, false),
					tcp4:  {}, native: {},
				})
				gate := make(chan struct{})
				defer close(gate)
				// The prior IPv4-only generation holds two TCP reservations
				// until the controlled driver confirms resource release.
				m.driver.(*simulation).routes[tcp4] = script{closeGate: gate}
				m.UpdateNetwork(NetworkSnapshot{Generation: 2, Complete: true, IPv4: true})
				for _, name := range []string{"existing-1", "existing-2"} {
					l, err := m.Acquire(context.Background(), Scope{Role: name})
					if err != nil {
						t.Fatal(err)
					}
					defer l.Release()
				}
				m.UpdateNetwork(NetworkSnapshot{Generation: 3, Complete: true, IPv4: true, IPv6: true})
				got := acquire(t, m, context.Background())
				defer got.Release()
				switch free {
				case 1:
					if got.Route() != tcp4 {
						t.Fatalf("single reservation used by %v", got.Route())
					}
				case 2:
					// QUIC can still hold one reservation while its failed
					// Open returns. Both these TCP admissions are valid.
					if got.Route() != tcp4 && got.Route() != native {
						t.Fatalf("two reservations used by %v", got.Route())
					}
				case 4:
					if got.Route() != native {
						t.Fatalf("native TCP should fit alongside QUIC, got %v", got.Route())
					}
				}
				for _, event := range m.Events() {
					if event.SocketReservations > cfg.MaxSockets {
						t.Fatalf("socket budget exceeded: %+v", event)
					}
				}
			})
		})
	}
}

func TestSchedulerAdmissionsAcrossWaitingScopes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		cfg.MaxSockets = 2
		m, _ := fakeManager(t, cfg, map[Route]script{tcp4: {}})
		heldA := acquire(t, m, context.Background())
		heldB, err := m.Acquire(context.Background(), Scope{Role: "held"})
		if err != nil {
			t.Fatal(err)
		}
		defer heldA.Release()
		defer heldB.Release()

		type result struct {
			lease *Lease
			err   error
		}
		add := func(ctx context.Context, role string) <-chan result {
			out := make(chan result, 1)
			go func() {
				l, err := m.Acquire(ctx, Scope{Role: role})
				out <- result{l, err}
			}()
			synctest.Wait()
			return out
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		canceled := add(ctx, "canceled")
		first := add(context.Background(), "first")
		second := add(context.Background(), "second")
		cancel()
		if got := <-canceled; got.err != context.Canceled {
			t.Fatalf("canceled scope: %+v", got)
		}
		heldA.Release()
		synctest.Wait()
		select {
		case got := <-first:
			if got.err != nil {
				t.Fatal(got.err)
			}
			select {
			case <-second:
				t.Fatal("reserved more than the released slot")
			default:
			}
			got.lease.Release()
		default:
			t.Fatal("oldest eligible scope did not receive released slot")
		}
		got := <-second
		if got.err != nil {
			t.Fatal(got.err)
		}
		got.lease.Release()
	})
}

func TestRunDNSKeepsAddressIndicesStable(t *testing.T) {
	a, b := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")
	calls := 0
	lookup := func(context.Context, string) ([]netip.Addr, error) {
		calls++
		if calls == 1 {
			return []netip.Addr{a, b}, nil
		}
		return []netip.Addr{b, a}, nil
	}
	d, err := NewSocketDriver("synthetic.invalid", 123, &tls.Config{NextProtos: []string{"test"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	dns := &runDNS{}
	snap := NetworkSnapshot{Resolve: dns.resolve(lookup)}
	genA, errA := d.Resolve(ctx, snap, tcp4)
	genB, errB := d.Resolve(ctx, snap, Route{TCP, IPv4, 1})
	if errA != nil || errB != nil || genA.Address != a || genB.Address != b || calls != 1 {
		t.Fatalf("unstable resolution: %v %v %v %v, %d calls", genA, genB, errA, errB, calls)
	}
}
