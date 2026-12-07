package dispatcher

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// Соединения, прошедшие §4.5 по прежнему состоянию, не переживают сужения доверия (ADR §4.4 п. 7) — независимо
// от того, какая сессия их держит и в каком она состоянии (trustGuard.connect).

type liveFakeConn struct {
	ports.Connection
	closed atomic.Bool
}

func (c *liveFakeConn) Close() error { c.closed.Store(true); return nil }

type liveFakeTransport struct {
	conns  []*liveFakeConn
	during func() // вызывается внутри Connect, после «проверки» соединения
}

func (t *liveFakeTransport) Connect(context.Context, ports.Endpoint) (ports.Connection, error) {
	c := &liveFakeConn{}
	t.conns = append(t.conns, c)
	if t.during != nil {
		t.during()
	}
	return c, nil
}
func (t *liveFakeTransport) Close() error { return nil }

func TestTrustGuard_NarrowingClosesLiveConnections(t *testing.T) {
	p := newPKI(t)
	g := newTrustGuard(p.opts(t))
	freshenGuard(t, g, p)
	tr := &liveFakeTransport{}
	nb := time.Now().Add(-2 * time.Hour)
	issued := time.Now().Add(-time.Minute)

	a, err := g.connect(context.Background(), tr, "e")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := g.connect(context.Background(), tr, "e")
	if g.liveConns() != 2 {
		t.Fatalf("учтено %d соединений", g.liveConns())
	}

	// Статус без сужения доверия — соединения живут.
	if res, changed := g.applyStatus(signedStatus(t, 2, issued, nil, p.R1, p.R2), nb); changed {
		t.Fatalf("статус без отзыва засчитан сужением: %+v", res)
	}
	if tr.conns[0].closed.Load() || tr.conns[1].closed.Load() {
		t.Fatal("статус без сужения разорвал соединения")
	}

	// Отзыв промежуточного — все соединения прежнего поколения закрыты.
	if _, changed := g.applyStatus(signedStatus(t, 3, issued, []*tnode{p.Ib}, p.R1, p.R2), nb); !changed {
		t.Fatal("отзыв не засчитан сужением")
	}
	if !tr.conns[0].closed.Load() || !tr.conns[1].closed.Load() {
		t.Fatal("соединения, проверенные до отзыва, не закрыты")
	}
	if g.liveConns() != 0 {
		t.Fatalf("после отзыва учтено %d", g.liveConns())
	}
	_ = a.Close()
	_ = b.Close()

	// Новое поколение (со свежестью о новом статусе): соединение учитывается, Close снимает его с учёта.
	freshenGuard(t, g, p)
	c, err := g.connect(context.Background(), tr, "e")
	if err != nil || g.liveConns() != 1 {
		t.Fatalf("новое соединение: %v, учтено %d", err, g.liveConns())
	}
	_ = c.Close()
	if g.liveConns() != 0 {
		t.Fatal("закрытое соединение осталось в учёте")
	}
}

// Сужение доверия пришло, пока шло подключение: соединение проверено по прежнему состоянию — закрыто и не
// возвращено; отказ — «нет соединения», а не внутренняя ошибка.
func TestTrustGuard_NarrowingDuringConnect(t *testing.T) {
	p := newPKI(t)
	g := newTrustGuard(p.opts(t))
	freshenGuard(t, g, p)
	env := signedStatus(t, 2, time.Now().Add(-time.Minute), []*tnode{p.Ib}, p.R1, p.R2)
	tr := &liveFakeTransport{during: func() { g.applyStatus(env, time.Now().Add(-2*time.Hour)) }}

	c, err := g.connect(context.Background(), tr, "e")
	if c != nil || !errors.Is(err, ErrTrustChanged) {
		t.Fatalf("connect: %v %v, want ErrTrustChanged", c, err)
	}
	if !tr.conns[0].closed.Load() {
		t.Fatal("соединение, проверенное до отзыва, не закрыто")
	}
	if g.liveConns() != 0 {
		t.Fatal("соединение учтено")
	}
	if Classify(err) != ClassUntrustedServer {
		t.Fatalf("класс %v, want untrusted_server (ADR-137 п. 3)", Classify(err))
	}
}

// Рабочая фабрика ведёт доверенные соединения через учёт guard: иначе разрыв при отзыве держался бы только
// на interruptSessions.
func TestLadderTrust_ConnectionsAreTracked(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b := startTCPBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"))
	d := ladderInstance(t, p, "127.0.0.1:"+closedUDPPort(t), b.port, "")
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("действие: %v", err)
	}
	if n := d.guard.liveConns(); n == 0 {
		t.Fatal("соединение лестницы не учтено состоянием доверия")
	}
}
