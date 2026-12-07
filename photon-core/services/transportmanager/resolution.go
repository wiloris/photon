package transportmanager

import (
	"context"
	"net"
	"net/netip"
	"slices"
	"sync"
)

// runDNS freezes successful answers for a hostname within one run. Each
// waiter keeps its own phase context. A failed lookup can be tried again.
type runDNS struct {
	mu      sync.Mutex
	lookups map[string]*dnsLookup
}

type dnsLookup struct {
	done      chan struct{}
	addresses []netip.Addr
	err       error
}

func (d *runDNS) resolve(lookup func(context.Context, string) ([]netip.Addr, error)) func(context.Context, string) ([]netip.Addr, error) {
	if lookup == nil {
		lookup = func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		}
	}
	return func(ctx context.Context, host string) ([]netip.Addr, error) {
		d.mu.Lock()
		if d.lookups == nil {
			d.lookups = make(map[string]*dnsLookup)
		}
		entry := d.lookups[host]
		if entry != nil {
			d.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-entry.done:
				return slices.Clone(entry.addresses), entry.err
			}
		}

		entry = &dnsLookup{done: make(chan struct{})}
		d.lookups[host] = entry
		d.mu.Unlock()

		addresses, err := lookup(ctx, host)
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		d.mu.Lock()
		if err != nil {
			delete(d.lookups, host)
		}
		entry.addresses, entry.err = slices.Clone(addresses), err
		close(entry.done)
		d.mu.Unlock()
		return addresses, err
	}
}
