// Package nettrace passes local transport timing to an optional diagnostic observer.
package nettrace

import (
	"context"
	"crypto/tls"
	"time"
)

type observerKey struct{}

type observer func(stage string, duration time.Duration, err error)

func WithObserver(ctx context.Context, record func(string, time.Duration, error)) context.Context {
	return context.WithValue(ctx, observerKey{}, observer(record))
}

func observe(ctx context.Context) observer {
	record, _ := ctx.Value(observerKey{}).(observer)
	return record
}

func Stage(ctx context.Context, stage string, duration time.Duration, err error) {
	if record := observe(ctx); record != nil {
		record(stage, duration, err)
	}
}

// ObserveTLS records the peer verification callback independently of the
// handshake. The same callback and validation result remain authoritative.
func ObserveTLS(ctx context.Context, config *tls.Config) *tls.Config {
	if observe(ctx) == nil || config.VerifyConnection == nil {
		return config
	}
	copy := config.Clone()
	verify := copy.VerifyConnection
	copy.VerifyConnection = func(state tls.ConnectionState) error {
		started := time.Now()
		err := verify(state)
		Stage(ctx, "server_trust", time.Since(started), err)
		return err
	}
	return copy
}
