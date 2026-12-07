package session

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// Внутренние свойства lifecycle.go, которые сквозным сценарием на настоящем
// транспорте детерминированно не поставить.

// Поздняя ошибка операции, начатой на ПРЕЖНЕМ соединении, не объявляет
// потерянным текущее, уже переподключённое.
func TestLifecycle_StaleConnectionDoesNotMarkCurrentLost(t *testing.T) {
	old, cur := newFakeConn(t, nil), newFakeConn(t, nil)
	s := &Session{state: StateReady, conn: cur, closeCh: make(chan struct{})}

	if err := s.markLost(old, errors.New("late failure")); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("markLost должен классифицировать ошибку: %v", err)
	}
	if s.state != StateReady || s.lost {
		t.Fatalf("ошибка прежнего соединения перевела сессию в %s (lost=%v)", s.state, s.lost)
	}
	_ = s.markLost(cur, errors.New("current died"))
	if s.state != StateFailed || !s.lost {
		t.Fatalf("ошибка текущего соединения не перевела сессию в failed: %s", s.state)
	}
}

// Классификация — по ошибке потока и sentinel порта, не по обёртке кодека.
func TestLifecycle_LostAfterUsesStreamError(t *testing.T) {
	conn := newFakeConn(t, nil)
	cases := []struct {
		name     string
		streamEr error
		lost     bool
	}{
		{"ErrConnectionClosed", fmt.Errorf("tcp: %w", ports.ErrConnectionClosed), true},
		{"ErrStreamAborted", fmt.Errorf("quic: %w", ports.ErrStreamAborted), false},
		{"plain", errors.New("stream 4 canceled by remote with error code 1796"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := &Session{state: StateReady, conn: conn, closeCh: make(chan struct{})}
			op := &observedStream{}
			op.record(c.streamEr)
			codecErr := fmt.Errorf("%w: response: %v", ErrMalformedFrame, "cause lost by %v")
			err := s.lostAfter(conn, op, codecErr)
			if got := errors.Is(err, ErrConnectionLost); got != c.lost {
				t.Fatalf("lost = %v, want %v (%v)", got, c.lost, err)
			}
			if !errors.Is(err, ErrMalformedFrame) {
				t.Fatalf("исходная причина потеряна: %v", err)
			}
			if wantState := map[bool]State{true: StateFailed, false: StateReady}[c.lost]; s.state != wantState {
				t.Fatalf("State = %s, want %s", s.state, wantState)
			}
		})
	}
	op := &observedStream{}
	op.record(io.EOF)
	if op.err != nil {
		t.Fatalf("io.EOF записан как транспортная ошибка: %v", op.err)
	}
}

// После close() обращений к body/sink нет; close() дожидается идущего вызова.
func TestLifecycle_FenceWaitsForCallInProgress(t *testing.T) {
	f := &fence{}
	entered, release := make(chan struct{}), make(chan struct{})
	r := fencedReader{f: f, r: readerFunc(func(p []byte) (int, error) {
		close(entered)
		<-release
		return len(p), nil
	})}
	go func() { _, _ = r.Read(make([]byte, 8)) }()
	<-entered
	closed := make(chan struct{})
	go func() { f.close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("close() вернулся, пока вызов body ещё шёл")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	<-closed
	if _, err := r.Read(make([]byte, 8)); !errors.Is(err, errAbandoned) {
		t.Fatalf("Read после close() = %v, want errAbandoned", err)
	}
	if _, err := (fencedWriter{f: f, w: io.Discard}).Write([]byte("x")); !errors.Is(err, errAbandoned) {
		t.Fatalf("Write после close() = %v, want errAbandoned", err)
	}
}

// Ошибка источника запоминается первой и не путается с io.EOF.
func TestLifecycle_FenceRecordsSourceError(t *testing.T) {
	f := &fence{}
	disk := errors.New("disk")
	r := fencedReader{f: f, r: io.MultiReader(strings.NewReader("ab"), readerFunc(func([]byte) (int, error) { return 0, disk }))}
	if _, err := io.Copy(io.Discard, r); !errors.Is(err, disk) || !errors.Is(f.sourceErr(), disk) {
		t.Fatalf("Copy = %v, sourceErr = %v", err, f.sourceErr())
	}
	f2 := &fence{}
	if _, err := io.Copy(io.Discard, fencedReader{f: f2, r: strings.NewReader("ab")}); err != nil || f2.sourceErr() != nil {
		t.Fatalf("штатный EOF принят за ошибку источника: %v / %v", err, f2.sourceErr())
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }
