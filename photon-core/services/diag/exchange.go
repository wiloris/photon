package diag

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/wiloris/photon/photon-core/internal/nettrace"
)

type exchangeKey struct{}

type exchangeTrace struct {
	diag *Diag
	id   int64
}

var exchangeSequence atomic.Int64

func StartExchange(ctx context.Context, d *Diag) context.Context {
	if d == nil || ctx.Value(exchangeKey{}) != nil {
		return ctx
	}
	return attachExchange(ctx, exchangeTrace{d, exchangeSequence.Add(1)})
}

// LinkExchange forwards correlation without inheriting the caller's lifetime.
func LinkExchange(dst, src context.Context) context.Context {
	if src == nil {
		return dst
	}
	if trace, ok := src.Value(exchangeKey{}).(exchangeTrace); ok {
		return attachExchange(dst, trace)
	}
	return dst
}

func attachExchange(ctx context.Context, trace exchangeTrace) context.Context {
	traced := context.WithValue(ctx, exchangeKey{}, trace)
	return nettrace.WithObserver(traced, func(stage string, duration time.Duration, err error) {
		NetworkStage(traced, stage, duration, err)
	})
}

func NetworkStage(ctx context.Context, stage string, duration time.Duration, err error) {
	if trace, ok := ctx.Value(exchangeKey{}).(exchangeTrace); ok {
		trace.diag.Record(CompTransport, KindExchangeStage, ConnNone,
			Num(KeyCorrelation, trace.id), Str(KeyStage, stage), Num(KeyDurUS, duration.Microseconds()), Str(KeyClass, networkClass(err)))
	}
}

func ActionComplete(ctx context.Context, action int32, class string) {
	if trace, ok := ctx.Value(exchangeKey{}).(exchangeTrace); ok {
		trace.diag.Record(CompTransport, KindExchangeStage, ConnNone,
			Num(KeyCorrelation, trace.id), Str(KeyStage, "action_complete"), Num(KeyAction, int64(action)), Str(KeyClass, class))
	}
}

func Route(ctx context.Context, kind Kind, family, transport string, duration time.Duration, err error) {
	if trace, ok := ctx.Value(exchangeKey{}).(exchangeTrace); ok {
		trace.diag.Record(CompAutodial, kind, ConnNone,
			Num(KeyCorrelation, trace.id), Str(KeyFamily, family), Str(KeyTransport, transport),
			Num(KeyDurUS, duration.Microseconds()), Str(KeyClass, networkClass(err)))
	}
}

func networkClass(err error) string {
	var security interface{ SecurityFailure() bool }
	if errors.As(err, &security) && security.SecurityFailure() {
		return "security"
	}
	switch {
	case errors.Is(err, syscall.ENETUNREACH), errors.Is(err, syscall.EHOSTUNREACH):
		return "unreachable"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	case errors.Is(err, syscall.ECONNRESET):
		return "reset"
	}
	return dialClass(err)
}
