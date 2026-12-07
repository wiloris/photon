package session

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// docs/transport-trust.md §4: соединение установлено, а протокол не работает. Сессия понижает маршрут
// (BrokenReporter) и переподключается — со следующего маршрута лестницы.

// routeTransport — транспорт-лестница в миниатюре: Connect отдаёт соединение текущего «маршрута»,
// ReportBroken переключает на следующий. routes[i] == nil — маршрут молчит (silentConn).
type routeTransport struct {
	mu      sync.Mutex
	routes  []func() ports.Connection
	cur     int
	reports int
	connect int
}

func (r *routeTransport) Connect(ctx context.Context, _ ports.Endpoint) (ports.Connection, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.connect++
	return r.routes[r.cur%len(r.routes)](), nil
}
func (r *routeTransport) Close() error { return nil }
func (r *routeTransport) ReportBroken(ports.Endpoint) {
	r.mu.Lock()
	r.reports++
	r.cur++
	r.mu.Unlock()
}
func (r *routeTransport) counts() (connects, reports int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.connect, r.reports
}

func silent() ports.Connection { return &silentConn{} }

func working(t *testing.T) func() ports.Connection {
	return func() ports.Connection {
		return newFakeConn(t, okHandshake(map[string]any{"ok": true, "data": map[string]any{}}))
	}
}

// Первый маршрут молчит на handshake — маршрут понижен, Connect удаётся по второму в пределах того же ctx.
func TestBrokenRoute_HandshakeStallMovesToNextRoute(t *testing.T) {
	tr := &routeTransport{routes: []func() ports.Connection{silent, working(t)}}
	s, _ := New(Config{Transport: tr, Endpoint: "e", SessionToken: "t", Mode: ModeAction, HandshakeStall: 100 * time.Millisecond})
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := s.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if c, r := tr.counts(); c != 2 || r != 1 {
		t.Fatalf("connects=%d reports=%d, want 2/1", c, r)
	}
}

// Без BrokenReporter — ErrHandshakeStall сразу, без повторов по тому же маршруту.
func TestBrokenRoute_StallWithoutReporterFails(t *testing.T) {
	conn := &silentConn{}
	s, _ := New(Config{Transport: &silentTransport{conn}, Endpoint: "e", SessionToken: "t", Mode: ModeAction, HandshakeStall: 100 * time.Millisecond})
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := s.Connect(ctx)
	if !errors.Is(err, ErrHandshakeStall) {
		t.Fatalf("Connect: %v, want ErrHandshakeStall", err)
	}
	if conn.closeCount() == 0 {
		t.Fatal("молчащее соединение не закрыто")
	}
}

// Молчат все маршруты — повторов не больше maxStallRetries даже при ctx без дедлайна.
func TestBrokenRoute_AllStallBounded(t *testing.T) {
	tr := &routeTransport{routes: []func() ports.Connection{silent}}
	s, _ := New(Config{Transport: tr, Endpoint: "e", SessionToken: "t", Mode: ModeAction, HandshakeStall: 30 * time.Millisecond})
	defer s.Close()
	err := s.Connect(context.Background())
	if !errors.Is(err, ErrHandshakeStall) {
		t.Fatalf("Connect: %v", err)
	}
	if c, _ := tr.counts(); c != maxStallRetries+1 {
		t.Fatalf("connects=%d, want %d", c, maxStallRetries+1)
	}
}

// Предел ctx вызывающего раньше HandshakeStall — это таймаут вызывающего, не молчание маршрута: маршрут
// не понижается.
func TestBrokenRoute_CallerDeadlineIsNotStall(t *testing.T) {
	tr := &routeTransport{routes: []func() ports.Connection{silent, working(t)}}
	s, _ := New(Config{Transport: tr, Endpoint: "e", SessionToken: "t", Mode: ModeAction, HandshakeStall: time.Hour})
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := s.Connect(ctx)
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrHandshakeStall) {
		t.Fatalf("Connect: %v, want DeadlineExceeded", err)
	}
	if _, r := tr.counts(); r != 0 {
		t.Fatal("маршрут понижен по таймауту вызывающего")
	}
}

// silentAfterHandshake — handshake проходит, на действия сервер не отвечает ни байтом.
func silentAfterHandshake(t *testing.T) *fakeConn {
	return newFakeConn(t, func(t *testing.T, idx int, srv io.ReadWriteCloser) {
		if idx == 0 {
			okHandshake(nil)(t, 0, srv)
			return
		}
		io.Copy(io.Discard, srv)
	})
}

// Два вызова подряд истекли без единого байта ответа — соединение сломано: закрыто, сессия в обрыве,
// маршрут понижен. Один такой вызов — ещё нет.
func TestBrokenRoute_TwoSilentCallsBreakConnection(t *testing.T) {
	conn := silentAfterHandshake(t)
	tr := &routeTransport{routes: []func() ports.Connection{func() ports.Connection { return conn }, working(t)}}
	s, _ := New(Config{Transport: tr, Endpoint: "e", SessionToken: "t", Mode: ModeAction})
	defer s.Close()
	if err := s.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	call := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, err := s.Do(ctx, 211, []byte(`{}`))
		return err
	}
	if err := call(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("первый вызов: %v", err)
	}
	if s.State() != StateReady || conn.closeCount() != 0 {
		t.Fatal("одного молчащего вызова хватило, чтобы объявить соединение сломанным")
	}
	call()
	if s.State() != StateFailed {
		t.Fatalf("после двух молчащих вызовов состояние %v, want Failed", s.State())
	}
	if conn.closeCount() == 0 {
		t.Fatal("сломанное соединение не закрыто")
	}
	if _, r := tr.counts(); r != 1 {
		t.Fatalf("reports=%d, want 1", r)
	}
	if _, err := s.Do(context.Background(), 211, []byte(`{}`)); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("после поломки: %v, want ErrConnectionLost (следующий Connect переподключится)", err)
	}
	if err := s.Connect(context.Background()); err != nil {
		t.Fatalf("переподключение по следующему маршруту: %v", err)
	}
	if _, err := s.Do(context.Background(), 211, []byte(`{}`)); err != nil {
		t.Fatalf("действие по новому маршруту: %v", err)
	}
}

// Ответ между молчащими вызовами сбрасывает счёт; отмена вызывающим (не дедлайн) не считается молчанием.
func TestBrokenRoute_AnswerOrCancelResetsSilence(t *testing.T) {
	var mu sync.Mutex
	answer := false
	conn := newFakeConn(t, func(t *testing.T, idx int, srv io.ReadWriteCloser) {
		if idx == 0 {
			okHandshake(nil)(t, 0, srv)
			return
		}
		mu.Lock()
		a := answer
		mu.Unlock()
		if a {
			okHandshake(map[string]any{"ok": true})(t, idx, srv)
			return
		}
		io.Copy(io.Discard, srv)
	})
	tr := &routeTransport{routes: []func() ports.Connection{func() ports.Connection { return conn }}}
	s, _ := New(Config{Transport: tr, Endpoint: "e", SessionToken: "t", Mode: ModeAction})
	defer s.Close()
	s.Connect(context.Background())
	timeout := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancel()
		s.Do(ctx, 211, []byte(`{}`))
	}
	timeout()
	mu.Lock()
	answer = true
	mu.Unlock()
	if _, err := s.Do(context.Background(), 211, []byte(`{}`)); err != nil {
		t.Fatalf("ответ: %v", err)
	}
	mu.Lock()
	answer = false
	mu.Unlock()
	timeout()
	if s.State() != StateReady {
		t.Fatal("ответ между молчащими вызовами не сбросил счёт")
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	s.Do(ctx, 211, []byte(`{}`))
	if s.State() != StateReady {
		t.Fatal("отмена вызывающим засчитана как молчание")
	}
	if _, r := tr.counts(); r != 0 {
		t.Fatalf("reports=%d", r)
	}
}
