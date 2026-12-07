package autodial

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

type dialFunc func(context.Context, ports.Endpoint) (ports.Connection, error)

func (dial dialFunc) Connect(ctx context.Context, endpoint ports.Endpoint) (ports.Connection, error) {
	return dial(ctx, endpoint)
}
func (dialFunc) Close() error { return nil }

func TestStaggeredBothDirectionsCloseLateConnections(t *testing.T) {
	for _, first := range []string{"quic", "tcp"} {
		t.Run(first, func(t *testing.T) {
			late, winner := &closeConn{}, &closeConn{}
			canceled := make(chan struct{})
			d := New(Config{FallbackDelay: time.Millisecond, Transports: []TransportEntry{
				{Name: first, Transport: dialFunc(func(ctx context.Context, _ ports.Endpoint) (ports.Connection, error) {
					<-ctx.Done()
					close(canceled)
					return late, nil
				})},
				{Name: "other", Priority: 1, Transport: dialFunc(func(context.Context, ports.Endpoint) (ports.Connection, error) {
					return winner, nil
				})},
			}})
			defer d.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			conn, err := d.Connect(ctx, v4)
			if err != nil || conn.(*routeConnection).Connection != winner {
				t.Fatalf("fallback did not finish: %v", err)
			}
			select {
			case <-canceled:
			case <-ctx.Done():
				t.Fatal("losing handshake was not canceled")
			}
			for !late.isClosed() && ctx.Err() == nil {
				time.Sleep(time.Millisecond)
			}
			if !late.isClosed() || winner.isClosed() {
				t.Fatal("unexpected connection ownership")
			}
			conn.Close()
		})
	}
}

func TestStaggeredSecurityFailureStopsRace(t *testing.T) {
	d := New(Config{FallbackDelay: time.Hour, Transports: []TransportEntry{
		{Name: "quic", Transport: dialFunc(func(context.Context, ports.Endpoint) (ports.Connection, error) {
			return nil, trustErr{}
		})},
		{Name: "tcp", Priority: 1, Transport: dialFunc(func(context.Context, ports.Endpoint) (ports.Connection, error) {
			t.Error("TLS rejection opened the fallback route")
			return nil, errors.New("unexpected fallback")
		})},
	}})
	defer d.Close()
	if _, err := d.Connect(context.Background(), v4); !IsSecurityFailure(err) {
		t.Fatalf("expected a trust error, got %v", err)
	}
}

func TestResetRoutesCancelsOldGeneration(t *testing.T) {
	dialing := make(chan struct{})
	result := make(chan error, 1)
	d := New(Config{Transports: []TransportEntry{{Name: "tcp", Transport: dialFunc(func(ctx context.Context, _ ports.Endpoint) (ports.Connection, error) {
		close(dialing)
		<-ctx.Done()
		return nil, ctx.Err()
	})}}})
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go func() { _, err := d.Connect(ctx, v4); result <- err }()
	<-dialing
	d.ResetRoutes()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("old network attempt survived: %v", err)
	}
}
