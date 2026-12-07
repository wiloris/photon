//go:build linux && !android

package transportmanager

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

func TestCanceledExchangePreservesOtherLease(t *testing.T) {
	pki := makePKI(t, false)
	peer, port := startPeer(t, "127.0.0.1", pki)
	m, _ := makeSocketManager(t, port, "127.0.0.1", pki, TCP, fixtureProtocol{}, false)
	first := acquire(t, m, context.Background())
	defer first.Release()
	second := acquire(t, m, context.Background())
	defer second.Release()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := first.ExchangeControl(ctx, func(io.ReadWriter) error {
		t.Error("canceled exchange entered callback")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := controlFrame(context.Background(), second, 3, 10); err != nil {
		t.Fatalf("independent owner lost channel: %v", err)
	}
	if peer.data.Load() != 1 {
		t.Fatal("only the second exchange should have been written")
	}
}

func TestReleaseDuringPartialTCPExchangeFencesChannel(t *testing.T) {
	pki := makePKI(t, false)
	_, port := startPeer(t, "127.0.0.1", pki)
	m, driver := makeSocketManager(t, port, "127.0.0.1", pki, TCP, fixtureProtocol{}, false)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first := acquire(t, m, ctx)
	defer first.Release()
	second := acquire(t, m, ctx)
	defer second.Release()
	started, proceed := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-proceed:
		default:
			close(proceed)
		}
	})
	done := make(chan error, 1)
	go func() {
		done <- first.ExchangeControl(ctx, func(stream io.ReadWriter) error {
			// The peer waits for the remaining frame. The raw synthetic byte
			// stream cannot be reused after this partial write.
			if _, err := stream.Write([]byte{3}); err != nil {
				return err
			}
			close(started)
			<-proceed
			_, err := io.ReadFull(stream, make([]byte, 1))
			return err
		})
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first exchange did not start")
	}
	first.Release()
	last := make(chan error, 1)
	go func() { last <- controlFrame(ctx, second, 3, 11) }()
	close(proceed)
	select {
	case err := <-done:
		if !errors.Is(err, ErrChannelLost) {
			t.Fatalf("partial exchange: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := <-last; err == nil {
		t.Fatal("broken stream reused")
	}
	closeManager(t, m)
	if sockets := driver.observe(); len(sockets) != 1 || !sockets[0].closed() {
		t.Fatal("lost TCP socket remained open")
	}
}

func TestQueuedCancellationAndLastOwnerDrain(t *testing.T) {
	pki := makePKI(t, false)
	_, port := startPeer(t, "127.0.0.1", pki)
	m, driver := makeSocketManager(t, port, "127.0.0.1", pki, TCP, fixtureProtocol{}, false)
	first := acquire(t, m, context.Background())
	defer first.Release()
	second := acquire(t, m, context.Background())
	defer second.Release()
	started, proceed := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-proceed:
		default:
			close(proceed)
		}
	}()
	done := make(chan error, 1)
	go func() {
		done <- second.ExchangeControl(context.Background(), func(io.ReadWriter) error {
			close(started)
			<-proceed
			return nil
		})
	}()
	<-started
	now, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := first.ExchangeControl(now, func(io.ReadWriter) error {
		t.Error("queued exchange started")
		return nil
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	first.Release()
	if sockets := driver.observe(); len(sockets) != 1 || sockets[0].closed() {
		t.Fatal("canceled exchange closed peer's channel")
	}
	close(proceed)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := controlFrame(context.Background(), second, 3, 12); err != nil {
		t.Fatal(err)
	}
	second.Release()
	closeManager(t, m)
	if !driver.observe()[0].closed() {
		t.Fatal("last release left socket open")
	}
}

func TestLastReleaseWaitsForBorrowedExchange(t *testing.T) {
	pki := makePKI(t, false)
	_, port := startPeer(t, "127.0.0.1", pki)
	m, driver := makeSocketManager(t, port, "127.0.0.1", pki, TCP, fixtureProtocol{}, false)
	lease := acquire(t, m, context.Background())
	defer lease.Release()
	entered, proceed := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(proceed) })
	defer unblock()
	done := make(chan error, 1)
	go func() {
		done <- lease.ExchangeControl(context.Background(), func(_ io.ReadWriter) error {
			close(entered)
			<-proceed
			return nil
		})
	}()
	<-entered
	lease.Release()
	if err := lease.ExchangeControl(context.Background(), func(io.ReadWriter) error {
		t.Error("released lease admitted a new exchange")
		return nil
	}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if fds := driver.observe(); len(fds) != 1 || fds[0].closed() {
		t.Fatal("last release closed a socket while exchange was borrowed")
	}
	unblock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("borrowed exchange did not return")
	}
	select {
	case <-lease.run.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("run stayed alive after last exchange drained")
	}
	closeManager(t, m)
	if !driver.observe()[0].closed() {
		t.Fatal("drained exchange leaked a socket")
	}
}
