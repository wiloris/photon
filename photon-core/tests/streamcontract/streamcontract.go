// Package streamcontract — общий набор проверок контракта ports.Stream
// (ADR-144, docs/stream-contract.md), прогоняемый против каждого адаптера.
//
// Один набор, а не три похожих: различия транспортов выражены не разными
// тестами, а возможностями (Caps) — ровно той таблицей, что записана в
// stream-contract.md §6. Тест, который транспорт пройти не может по природе,
// проверяет записанную деградацию, а не пропускается.
//
// Production-код этот пакет не импортирует; он — тестовая оснастка для
// adapters/quic, adapters/tcp и adapters/pion.
package streamcontract

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// Opener — то, что нужно набору от соединения: открыть и принять поток.
// Ему отвечают ports.Connection и ports.Session.
type Opener interface {
	OpenStream(ctx context.Context) (ports.Stream, error)
	AcceptStream(ctx context.Context) (ports.Stream, error)
}

// Conns — два конца одного соединения. A открывает потоки, B принимает.
// CloseB закрывает соединение стороны B: для A это обрыв.
type Conns struct {
	A, B   Opener
	CloseB func()
}

// Caps — возможности транспорта, stream-contract.md §6.
type Caps struct {
	// RemoteAbort — пир различает Abort (Read пира — ErrStreamAborted, а не io.EOF).
	RemoteAbort bool
	// AbortBothWays — Abort прерывает поток и в обратную сторону (TCP: RESET двунаправлен).
	AbortBothWays bool
	// StopNotifiesWhileSending — StopReceiving уведомляет пира, пока своя отправка открыта.
	StopNotifiesWhileSending bool
	// StopNotifiesAfterSend — StopReceiving уведомляет пира, когда своя отправка завершена.
	StopNotifiesAfterSend bool
	// AbortUnblocksStalledWrite — Abort будит Write, вставший на backpressure молчащего пира.
	// TCP — нет: запись кадра в сокет не прерывается (stream-contract.md §5).
	AbortUnblocksStalledWrite bool
	// ConnLossExact — обрыв всегда ErrConnectionClosed; pion — best effort.
	ConnLossExact bool
	// StreamLimit — пир ограничивает число одновременных потоков; проверяется возврат кредита.
	StreamLimit int
	// WriteNeverBlocks — Write не блокируется на медленном пире (SCTP без BlockWrite): запись может
	// закончиться раньше Abort, и тогда ошибки у неё нет.
	WriteNeverBlocks bool
}

const quick = 2 * time.Second

func openPair(t *testing.T, c Conns) (a, b ports.Stream) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, err := c.A.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	// Первый байт делает поток видимым пиру (QUIC не сообщает о пустом).
	if _, err := a.Write([]byte{0x7f}); err != nil {
		t.Fatalf("первый байт: %v", err)
	}
	b, err = c.B.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("AcceptStream: %v", err)
	}
	one := make([]byte, 1)
	if _, err := io.ReadFull(b, one); err != nil || one[0] != 0x7f {
		t.Fatalf("первый байт у пира: %v %x", err, one)
	}
	return a, b
}

// within — fn вернулась за d.
func within(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); fn() }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s: не вернулось за %v", what, d)
	}
}

// readUntilErr читает до первой ошибки; возвращает её и число байт.
func readUntilErr(r io.Reader) (int64, error) {
	buf := make([]byte, 64<<10)
	var n int64
	for {
		k, err := r.Read(buf)
		n += int64(k)
		if err != nil {
			return n, err
		}
	}
}

// Run прогоняет набор. newConns создаёт свежее соединение на каждый тест.
func Run(t *testing.T, caps Caps, newConns func(t *testing.T) Conns) {
	t.Run("CloseIsGracefulHalfClose", func(t *testing.T) {
		a, b := openPair(t, newConns(t))
		payload := make([]byte, 1<<20)
		for i := range payload {
			payload[i] = byte(i)
		}
		go func() { _, _ = a.Write(payload); _ = a.Close() }()
		got, err := io.ReadAll(b)
		if err != nil || len(got) != len(payload) {
			t.Fatalf("пир: %d байт, %v; want %d и io.EOF", len(got), err, len(payload))
		}
		// Приём A открыт после его Close: ответ доходит.
		if _, err := b.Write([]byte("resp")); err != nil {
			t.Fatalf("ответ после half-close: %v", err)
		}
		_ = b.Close()
		resp, err := io.ReadAll(a)
		if err != nil || string(resp) != "resp" {
			t.Fatalf("A прочитал %q, %v", resp, err)
		}
	})

	t.Run("AbortUnblocksWriteInProgress", func(t *testing.T) {
		a, b := openPair(t, newConns(t))
		var stop atomic.Bool
		go func() { // пир читает медленно: Write идёт, но не кончается
			buf := make([]byte, 32<<10)
			for !stop.Load() {
				if _, err := b.Read(buf); err != nil {
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
		defer stop.Store(true)
		errc := make(chan error, 1)
		go func() { _, err := a.Write(make([]byte, 256<<20)); errc <- err }()
		time.Sleep(200 * time.Millisecond)
		if err := a.Abort(); err != nil {
			t.Fatalf("Abort: %v", err)
		}
		select {
		case err := <-errc:
			// Транспорт без блокирующей записи мог закончить её до Abort — тогда ошибки нет.
			// Остальные обязаны прервать ИДУЩУЮ запись: 256 MiB к медленному пиру за 200 мс не уходят.
			if (err != nil || !caps.WriteNeverBlocks) && !errors.Is(err, ports.ErrStreamAborted) {
				t.Fatalf("идущий Write после Abort: %v, want ErrStreamAborted", err)
			}
		case <-time.After(quick):
			t.Fatal("идущий Write не проснулся после Abort")
		}
		if _, err := a.Write([]byte("x")); !errors.Is(err, ports.ErrStreamAborted) {
			t.Fatalf("Write после Abort: %v, want ErrStreamAborted", err)
		}
	})

	if caps.AbortUnblocksStalledWrite {
		t.Run("AbortUnblocksWriteStalledOnSilentPeer", func(t *testing.T) {
			a, _ := openPair(t, newConns(t))
			errc := make(chan error, 1)
			go func() { _, err := a.Write(make([]byte, 64<<20)); errc <- err }()
			time.Sleep(200 * time.Millisecond)
			_ = a.Abort()
			select {
			case err := <-errc:
				if !errors.Is(err, ports.ErrStreamAborted) {
					t.Fatalf("Write = %v, want ErrStreamAborted", err)
				}
			case <-time.After(quick):
				t.Fatal("Write, вставший на flow control молчащего пира, не проснулся после Abort")
			}
		})
	}

	t.Run("AbortRemoteVisibility", func(t *testing.T) {
		a, b := openPair(t, newConns(t))
		if _, err := a.Write(make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
		_ = a.Abort()
		var n int64
		var err error
		within(t, quick, "Read пира после Abort", func() { n, err = readUntilErr(b) })
		if caps.RemoteAbort {
			if !errors.Is(err, ports.ErrStreamAborted) {
				t.Fatalf("пир: %v после %d байт, want ErrStreamAborted", err, n)
			}
		} else if err != io.EOF {
			// Записанная деградация (SCTP): пир видит конец потока.
			t.Fatalf("пир: %v, want io.EOF (транспорт без удалённого прерывания)", err)
		}
		if caps.AbortBothWays {
			var werr error
			within(t, quick, "Write пира после RESET", func() {
				for werr == nil {
					_, werr = b.Write(make([]byte, 1024))
					time.Sleep(time.Millisecond)
				}
			})
			if !errors.Is(werr, ports.ErrStreamAborted) {
				t.Fatalf("Write пира: %v, want ErrStreamAborted", werr)
			}
			var rerr error
			within(t, quick, "Read прервавшего", func() { _, rerr = a.Read(make([]byte, 8)) })
			if !errors.Is(rerr, ports.ErrStreamAborted) {
				t.Fatalf("Read прервавшего на двунаправленном RESET: %v", rerr)
			}
		} else {
			// Abort — прерывание ОТПРАВКИ: обратное направление живо.
			if _, err := b.Write([]byte("back")); err != nil {
				t.Fatalf("ответ пира после Abort отправки: %v", err)
			}
			_ = b.Close()
			got, err := io.ReadAll(a)
			if err != nil || string(got) != "back" {
				t.Fatalf("приём прервавшего: %q, %v", got, err)
			}
		}
	})

	t.Run("StopReceivingUnblocksRead", func(t *testing.T) {
		a, _ := openPair(t, newConns(t))
		errc := make(chan error, 1)
		go func() { _, err := a.Read(make([]byte, 16)); errc <- err }()
		time.Sleep(100 * time.Millisecond)
		if err := a.StopReceiving(); err != nil {
			t.Fatalf("StopReceiving: %v", err)
		}
		select {
		case err := <-errc:
			if !errors.Is(err, ports.ErrStreamAborted) {
				t.Fatalf("Read = %v, want ErrStreamAborted", err)
			}
		case <-time.After(quick):
			t.Fatal("идущий Read не проснулся после StopReceiving")
		}
		if _, err := a.Read(make([]byte, 16)); !errors.Is(err, ports.ErrStreamAborted) {
			t.Fatalf("Read после StopReceiving: %v", err)
		}
	})

	t.Run("StopReceivingRemoteVisibility", func(t *testing.T) {
		a, b := openPair(t, newConns(t))
		var sent atomic.Int64
		werr := make(chan error, 1)
		var once sync.Once
		go func() {
			chunk := make([]byte, 32<<10)
			for {
				n, err := b.Write(chunk)
				sent.Add(int64(n))
				if err != nil {
					once.Do(func() { werr <- err })
					return
				}
			}
		}()
		time.Sleep(50 * time.Millisecond)
		_ = a.StopReceiving()
		if caps.StopNotifiesWhileSending {
			select {
			case err := <-werr:
				if !errors.Is(err, ports.ErrStreamAborted) {
					t.Fatalf("Write пира: %v, want ErrStreamAborted", err)
				}
			case <-time.After(quick):
				t.Fatal("пир продолжает слать после StopReceiving")
			}
			return
		}
		// Отказ только локальный: пир пишет дальше, а у нас данные
		// отбрасываются — он не встаёт на backpressure.
		before := sent.Load()
		time.Sleep(300 * time.Millisecond)
		if sent.Load()-before < 1<<20 {
			t.Fatalf("после локального отказа пир встал: передано %d байт за 300 мс", sent.Load()-before)
		}
		_ = b.Abort() // освободить писателя-пира
	})

	if caps.StopNotifiesAfterSend {
		t.Run("StopReceivingAfterCloseNotifiesPeer", func(t *testing.T) {
			a, b := openPair(t, newConns(t))
			_ = a.Close() // своя отправка завершена штатно
			if _, err := readUntilErr(b); err != io.EOF {
				t.Fatalf("пир: %v, want io.EOF после Close", err)
			}
			werr := make(chan error, 1)
			go func() {
				for {
					if _, err := b.Write(make([]byte, 32<<10)); err != nil {
						werr <- err
						return
					}
				}
			}()
			time.Sleep(50 * time.Millisecond)
			_ = a.StopReceiving()
			select {
			case err := <-werr:
				if !errors.Is(err, ports.ErrStreamAborted) {
					t.Fatalf("Write пира: %v, want ErrStreamAborted", err)
				}
			case <-time.After(quick):
				t.Fatal("пир не уведомлён об отказе от приёма")
			}
		})
	}

	t.Run("CompletionCallsAreIdempotent", func(t *testing.T) {
		a, _ := openPair(t, newConns(t))
		for i := 0; i < 2; i++ {
			if err := a.Abort(); err != nil {
				t.Fatalf("Abort #%d: %v", i, err)
			}
			if err := a.StopReceiving(); err != nil {
				t.Fatalf("StopReceiving #%d: %v", i, err)
			}
		}
		if err := a.Close(); err != nil {
			t.Fatalf("Close после Abort: %v, want nil", err)
		}
	})

	t.Run("ConcurrentAbortAndStop", func(t *testing.T) {
		a, b := openPair(t, newConns(t))
		go func() { _, _ = readUntilErr(b) }()
		var wg sync.WaitGroup
		wg.Add(4)
		go func() { defer wg.Done(); _, _ = a.Write(make([]byte, 8<<20)) }()
		go func() { defer wg.Done(); _, _ = a.Read(make([]byte, 8)) }()
		go func() { defer wg.Done(); time.Sleep(10 * time.Millisecond); _ = a.Abort() }()
		go func() { defer wg.Done(); time.Sleep(10 * time.Millisecond); _ = a.StopReceiving() }()
		within(t, quick*2, "Write/Read при параллельных Abort и StopReceiving", wg.Wait)
	})

	t.Run("NoDataAfterEnd", func(t *testing.T) {
		for i := 0; i < 10; i++ {
			a, b := openPair(t, newConns(t))
			go func() { _, _ = a.Write(make([]byte, 16<<20)) }()
			time.Sleep(2 * time.Millisecond)
			_ = a.Abort()
			buf := make([]byte, 64<<10)
			var endErr error
			within(t, quick*2, "конец потока у пира", func() {
				for endErr == nil {
					_, endErr = b.Read(buf)
				}
			})
			deadline := time.Now().Add(200 * time.Millisecond)
			for time.Now().Before(deadline) {
				if n, _ := b.Read(buf); n > 0 {
					t.Fatalf("итерация %d: %d байт ПОСЛЕ конца потока (%v)", i, n, endErr)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
	})

	t.Run("ConnectionLossIsNotEOF", func(t *testing.T) {
		c := newConns(t)
		a, _ := openPair(t, c)
		errc := make(chan error, 1)
		go func() { _, err := a.Read(make([]byte, 16)); errc <- err }()
		time.Sleep(50 * time.Millisecond)
		c.CloseB()
		var err error
		select {
		case err = <-errc:
		case <-time.After(5 * time.Second):
			t.Fatal("Read не проснулся после обрыва соединения")
		}
		if caps.ConnLossExact {
			if err == io.EOF || !errors.Is(err, ports.ErrConnectionClosed) {
				t.Fatalf("Read при обрыве: %v, want ErrConnectionClosed и не io.EOF", err)
			}
			var werr error
			within(t, quick, "Write после обрыва", func() {
				for werr == nil {
					_, werr = a.Write(make([]byte, 1024))
				}
			})
			if !errors.Is(werr, ports.ErrConnectionClosed) {
				t.Fatalf("Write при обрыве: %v, want ErrConnectionClosed", werr)
			}
		} else if err == nil {
			t.Fatal("Read при обрыве вернул nil")
		}
	})

	if caps.StreamLimit > 0 {
		t.Run("AbortedStreamsReleaseCredit", func(t *testing.T) {
			c := newConns(t)
			for i := 0; i < caps.StreamLimit+20; i++ {
				a, b := openPair(t, c)
				_ = a.Abort()
				_ = a.StopReceiving()
				_, _ = readUntilErr(b) // пир видит прерывание и завершает свою половину
				_ = b.Close()
			}
		})
	}
}
