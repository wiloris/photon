package dispatcher

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	bboltadapter "github.com/wiloris/photon/photon-core/adapters/bbolt"
	"github.com/wiloris/photon/photon-core/services/truststore"
)

// D-4: откат настенных часов между запусками не продлевает свежесть. Первый запуск наблюдал время T0+47 ч
// (утверждение действует 48 ч), второй запуск стартует с часами, отведёнными на T0+1 ч: остаток свежести — не
// больше часа (по сохранённой нижней границе), а не 47 ч.
func TestD4_ClockRollbackAcrossRestart(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(72*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = v1(t, p) })
	db := filepath.Join(t.TempDir(), "photon.db")

	wall := now
	old := trustNow
	trustNow = func() time.Time { return wall }
	defer func() { trustNow = old }()

	d1 := newInstance(t, persistCfg(t, p, addr, db, nil))
	if _, err := d1.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	wall = now.Add(47 * time.Hour) // процесс работал, часы шли
	if err := d1.guard.freshErr(); err != nil {
		t.Fatalf("за час до истечения: %v", err)
	}
	d1.guard.persistClock()
	d1.Close()

	b.set(func(b *trustBridge) { b.status = nil }) // статус больше не получить
	wall = now.Add(time.Hour)                      // часы отведены назад
	d2 := newInstance(t, persistCfg(t, p, addr, db, nil))
	defer d2.Close()
	d2.guard.mu.Lock()
	left := d2.guard.freshLeft
	d2.guard.mu.Unlock()
	if left > 2*time.Hour {
		t.Fatalf("после перезапуска с отведёнными часами остаток свежести %v — откат часов продлил её", left)
	}
}

// Повреждённая запись свежести: после перезапуска — не свежо (закрытый отказ) до получения статуса, без падения.
func TestD4_CorruptFreshRecordFailsClosed(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(72*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = v1(t, p) })
	db := filepath.Join(t.TempDir(), "photon.db")
	d1 := newInstance(t, persistCfg(t, p, addr, db, nil))
	if _, err := d1.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	d1.Close()
	st, err := bboltadapter.New(db, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := (truststore.StorageBackend{St: st}).SaveFresh([]byte("{испорчено")); err != nil {
		t.Fatal(err)
	}
	st.Close(context.Background())
	b.set(func(b *trustBridge) { b.noFresh = true })
	d2 := newInstance(t, persistCfg(t, p, addr, db, nil))
	defer d2.Close()
	if err := d2.guard.freshErr(); err == nil {
		t.Fatal("после повреждения записи свежести статус считается свежим")
	}
	if _, err := d2.SendAction(211, []byte(`{}`)); !errors.Is(err, ErrTrustStale) {
		t.Fatalf("действие: %v, want ErrTrustStale", err)
	}
}

// Ошибочный скачок часов вперёд не запирает клиента: граница не уходит дальше expires_at утверждения, и после
// исправления часов новое утверждение принимается и свежо.
func TestD4_ForwardJumpDoesNotBrick(t *testing.T) {
	p := newPKI(t)
	g := newTrustGuard(p.opts(t))
	wall := time.Now()
	g.now = func() time.Time { return wall }
	freshenGuard(t, g, p)
	wall = wall.Add(10 * 24 * time.Hour) // часы ушли на 10 сут вперёд
	_ = g.freshErr()
	g.mu.Lock()
	floor, exp := g.clockFloor, g.fs.Fresh.ExpiresAt
	g.mu.Unlock()
	if floor.After(exp) {
		t.Fatalf("граница %v ушла дальше expires_at %v", floor, exp)
	}
	wall = time.Now() // часы исправлены
	g.since = func(time.Time) time.Duration { return 0 }
	freshenGuard(t, g, p) // новое утверждение (выпущено сейчас, на 48 ч)
	if err := g.freshErr(); err != nil {
		t.Fatalf("после исправления часов клиент заперт: %v", err)
	}
}

// Порядок истечения: сессии прерываются, пока соединения ещё учтены и открыты, и только затем соединения
// снимаются с учёта и закрываются (иначе действие после истечения уходит по ещё открытому соединению).
func TestD4_ExpireInterruptsBeforeClosing(t *testing.T) {
	p := newPKI(t)
	g := newTrustGuard(p.opts(t))
	wall := time.Now()
	g.now = func() time.Time { return wall }
	freshenGuard(t, g, p)
	tr := &liveFakeTransport{}
	if _, err := g.connect(context.Background(), tr, "e"); err != nil {
		t.Fatal(err)
	}
	wall = wall.Add(49 * time.Hour)
	var liveAtInterrupt int
	var closedAtInterrupt bool
	g.expire(func() {
		liveAtInterrupt = g.liveConns()
		closedAtInterrupt = tr.conns[0].closed.Load()
	})
	if liveAtInterrupt != 1 || closedAtInterrupt {
		t.Fatalf("к прерыванию сессий учтено %d, закрыто %v — прерывание после закрытия", liveAtInterrupt, closedAtInterrupt)
	}
	if !tr.conns[0].closed.Load() || g.liveConns() != 0 {
		t.Fatal("соединение не закрыто после истечения")
	}
}
