package autodial

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/diag"
)

const maxPendingRoutes = 4

type routeResult struct {
	RouteAttempt
	conn     ports.Connection
	timedOut bool
}

// Race only connection establishment. Application data goes on the single
// selected connection after its own TLS verification. A terminal result stops
// the race, and every unselected connection is canceled or closed.
func (d *Dialer) connectStaggered(ctx context.Context, endpoint ports.Endpoint, routes []Route, gen uint64) (ports.Connection, error) {
	race, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan routeResult)
	report := &ErrNoRoute{Endpoint: endpoint}
	next, pending := 0, 0
	timer := time.NewTimer(d.delay)
	defer timer.Stop()

	start := func() {
		route := routes[next]
		next++
		pending++
		go func() {
			conn, duration, timedOut, err := d.tryRoute(race, route)
			result := routeResult{RouteAttempt: RouteAttempt{Route: route, Duration: duration, Err: err}, conn: conn, timedOut: timedOut}
			select {
			case results <- result:
			case <-race.Done():
				if conn != nil {
					_ = conn.Close()
				}
			}
		}()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start()
	for pending > 0 {
		var stagger <-chan time.Time
		if next < len(routes) && pending < maxPendingRoutes {
			stagger = timer.C
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-stagger:
			start()
			timer.Reset(d.delay)
		case result := <-results:
			pending--
			d.record(result.Route, result.Duration, result.Err)
			if err := ctx.Err(); err != nil {
				if result.conn != nil {
					_ = result.conn.Close()
				}
				return nil, err
			}
			if result.Err == nil {
				if !d.selectedRoute(endpoint, result.Route, gen) {
					_ = result.conn.Close()
					return nil, net.ErrClosed
				}
				diag.Route(ctx, diag.KindRouteSelected, result.Route.Family.String(), result.Route.TransportName, result.Duration, nil)
				return &routeConnection{Connection: result.conn, dialer: d, endpoint: endpoint, route: result.Route, gen: gen}, nil
			}
			report.Attempts = append(report.Attempts, result.RouteAttempt)
			if !result.timedOut && !d.fallback(result.Err) {
				report.Stopped = true
				return nil, report
			}
			if pending == 0 && next < len(routes) {
				start()
				timer.Reset(d.delay)
			}
		}
	}
	return nil, report
}

type routeConnection struct {
	ports.Connection
	dialer   *Dialer
	endpoint ports.Endpoint
	route    Route
	gen      uint64
}

func (c *routeConnection) MarkRouteBroken() bool {
	d := c.dialer
	d.mu.Lock()
	defer d.mu.Unlock()
	if c.gen != d.generation {
		return true
	}
	key := c.route.String()
	d.broken[key] = d.now().Add(d.cooldown)
	if d.best[c.endpoint].String() == key {
		delete(d.best, c.endpoint)
		delete(d.bestAt, c.endpoint)
	}
	return true
}

func (c *routeConnection) ConnectionState() tls.ConnectionState {
	if secured, ok := c.Connection.(interface{ ConnectionState() tls.ConnectionState }); ok {
		return secured.ConnectionState()
	}
	return tls.ConnectionState{}
}

func (c *routeConnection) ExportKeyingMaterial(label string, context []byte, length int) ([]byte, error) {
	binder, ok := c.Connection.(interface {
		ExportKeyingMaterial(string, []byte, int) ([]byte, error)
	})
	if !ok {
		return nil, errors.New("autodial: connection has no TLS exporter")
	}
	return binder.ExportKeyingMaterial(label, context, length)
}
