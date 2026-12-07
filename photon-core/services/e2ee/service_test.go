package e2ee

// Правила Service, которые не зависят от MLS и с настоящей библиотекой не
// воспроизводятся: mls-go при отказе ничего не пишет, поэтому защита «записи
// движка при отказе отбрасываются» проверяется движком, который пишет и затем
// отказывает. Сквозные сценарии с mls-go — в модуле e2ee-mlsgo.

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	bboltadapter "github.com/wiloris/photon/photon-core/adapters/bbolt"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	bolt "go.etcd.io/bbolt"
)

// writingEngine пишет в Store на каждом Process и возвращает заданную ошибку.
type writingEngine struct {
	Engine // остальные методы не вызываются
	fail   error
}

func (w *writingEngine) Authenticator(context.Context, Store, []byte) (uint64, []byte, error) {
	return 0, []byte("auth"), nil
}

func (w *writingEngine) CreateGroup(_ context.Context, st Store) ([]byte, error) {
	return []byte("g"), st.Put("state", []byte("v0"))
}

func (w *writingEngine) Process(_ context.Context, st Store, _, _ []byte) (Processed, error) {
	if err := st.Put("state", []byte("touched")); err != nil {
		return Processed{}, err
	}
	if w.fail != nil {
		return Processed{}, w.fail
	}
	return Processed{Kind: KindApplication, Sender: Identity("x", "d")}, nil
}

// seedDirectory — справочник группы с действующим устройством x/d (отправитель прикладных сообщений
// writingEngine): правило ADR-147 §3 отвергает сообщения недействующих устройств.
func seedDirectory(t *testing.T, st ports.Storage, conv string) {
	t.Helper()
	set := devlog.Set{"x": {Account: "x", Gen: 1, Devices: map[string]devlog.Device{"d": {Active: true}}}}
	if err := st.Update(context.Background(), func(tx ports.WriteTx) error { return putJSON(tx, convDirPrefix+conv, set) }); err != nil {
		t.Fatal(err)
	}
}

func newTestService(t *testing.T, eng Engine) (*Service, ports.Storage) {
	t.Helper()
	ctx := context.Background()
	st, err := bboltadapter.New(filepath.Join(t.TempDir(), "e2ee.db"), []bboltadapter.Migration{{Version: 1, Up: func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(Namespace))
		return err
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Migrate(ctx, 1); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close(ctx) })
	key, _ := aesgcm.New().GenerateKey(ctx)
	svc, err := New(ctx, Config{Storage: st, Crypto: aesgcm.New(), Key: key, Engine: eng})
	if err != nil {
		t.Fatal(err)
	}
	return svc, st
}

func storedState(t *testing.T, s *Service) string {
	t.Helper()
	var v []byte
	err := s.st.View(context.Background(), func(tx ports.ReadTx) error {
		var err error
		v, err = (&opStore{ctx: context.Background(), s: s, tx: tx, writes: map[string][]byte{}}).Get("state")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(v)
}

// Отказ по содержимому: seq занимает место, записи движка отброшены.
func TestRejectedMessageDiscardsEngineWrites(t *testing.T) {
	eng := &writingEngine{fail: errors.Join(ErrInvalidMessage, errors.New("signature"))}
	svc, _ := newTestService(t, eng)
	ctx := context.Background()
	if _, err := svc.CreateGroup(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	_, err := svc.Receive(ctx, "c", 1, []byte("m"))
	if !errors.Is(err, ErrRejected) || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("Receive: %v, ожидался ErrRejected", err)
	}
	if got := storedState(t, svc); got != "v0" {
		t.Fatalf("отвергнутое сообщение изменило состояние движка: %q", got)
	}
	c, _ := svc.State(ctx, "c")
	if c.Seq != 1 || c.Rejected != 1 {
		t.Fatalf("seq %d, отвергнуто %d; ожидалось 1 и 1", c.Seq, c.Rejected)
	}
}

// Локальный сбой движка: ни seq, ни состояние не меняются — сообщение можно
// применить повторно, когда сбой пройдёт.
func TestLocalFailureDoesNotAdvanceSequence(t *testing.T) {
	eng := &writingEngine{fail: errors.New("disk full")}
	svc, st := newTestService(t, eng)
	ctx := context.Background()
	if _, err := svc.CreateGroup(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	seedDirectory(t, st, "c")
	if _, err := svc.Receive(ctx, "c", 1, []byte("m")); err == nil || errors.Is(err, ErrRejected) {
		t.Fatalf("Receive при локальном сбое: %v", err)
	}
	if c, _ := svc.State(ctx, "c"); c.Seq != 0 || c.Rejected != 0 {
		t.Fatalf("локальный сбой сдвинул seq: %+v", c)
	}
	if got := storedState(t, svc); got != "v0" {
		t.Fatalf("локальный сбой изменил состояние: %q", got)
	}
	eng.fail = nil
	if _, err := svc.Receive(ctx, "c", 1, []byte("m")); err != nil {
		t.Fatalf("повтор после сбоя: %v", err)
	}
	if got := storedState(t, svc); got != "touched" {
		t.Fatalf("успешное применение не записало состояние: %q", got)
	}
}

// Значения движка в хранилище зашифрованы и привязаны к своему ключу:
// перестановка значений между ключами не расшифровывается.
func TestStateValuesBoundToKey(t *testing.T) {
	svc, st := newTestService(t, &writingEngine{})
	ctx := context.Background()
	if _, err := svc.CreateGroup(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	err := st.Update(ctx, func(tx ports.WriteTx) error {
		v, err := tx.Get(Namespace, []byte(statePrefix+"state"))
		if err != nil {
			return err
		}
		return tx.Put(Namespace, []byte(statePrefix+"other"), v)
	})
	if err != nil {
		t.Fatal(err)
	}
	err = st.View(ctx, func(tx ports.ReadTx) error {
		_, err := (&opStore{ctx: ctx, s: svc, tx: tx, writes: map[string][]byte{}}).Get("other")
		return err
	})
	if err == nil {
		t.Fatal("значение, перенесённое под другой ключ, расшифровалось")
	}
}

func TestConfigRequired(t *testing.T) {
	if _, err := New(context.Background(), Config{}); err == nil {
		t.Fatal("Service создан без зависимостей")
	}
}

// Dependent-state invalidation and the E2EE reset must commit together. A failed
// composition hook leaves the previous encrypted records and marker untouched.
func TestStateResetHookAtomicity(t *testing.T) {
	svc, st := newTestService(t, &writingEngine{})
	ctx := context.Background()
	var old []byte
	if err := st.View(ctx, func(tx ports.ReadTx) error {
		var err error
		old, err = tx.Get(Namespace, []byte(keyCheckKey))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("dependent state unavailable")
	key, _ := aesgcm.New().GenerateKey(ctx)
	calls := 0
	cfg := Config{AllowStateReset: true, Storage: st, Crypto: aesgcm.New(), Key: key, Engine: svc.engine, OnStateReset: func(tx ports.WriteTx) error {
		calls++
		if err := tx.Put(Namespace, []byte("dependent"), []byte("blocked")); err != nil {
			return err
		}
		return failure
	}}
	if _, err := New(ctx, cfg); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if err := st.View(ctx, func(tx ports.ReadTx) error {
		got, err := tx.Get(Namespace, []byte(keyCheckKey))
		if err != nil {
			return err
		}
		if string(got) != string(old) {
			t.Fatal("reset escaped rollback")
		}
		if _, err = tx.Get(Namespace, []byte("dependent")); !errors.Is(err, ports.ErrNotFound) {
			t.Fatal("hook escaped rollback")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	cfg.OnStateReset = func(tx ports.WriteTx) error { calls++; return nil }
	if _, err := New(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatal("reset callback count", calls)
	}
	if _, err := New(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatal("reset without key change")
	}
}

func TestAppliedOriginSurvivesProcessRestart(t *testing.T) {
	eng := &writingEngine{}
	first, store := newTestService(t, eng)
	ctx := context.Background()
	if _, err := first.CreateGroup(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	seedDirectory(t, store, "c")
	if _, err := first.Receive(ctx, "c", 1, []byte("origin")); err != nil {
		t.Fatal(err)
	}
	second := &Service{st: store, key: first.key, crypto: first.crypto,
		engine: &writingEngine{fail: errors.New("replay must not call engine")}}
	if err := second.CheckReceivedReplay(ctx, "c", 1, []byte("origin"), BindingContext{}); err != nil {
		t.Fatalf("same origin: %v", err)
	}
	if _, err := second.Receive(ctx, "c", 1, []byte("origin")); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("same origin re-applied: %v", err)
	}
	if err := second.CheckReceivedReplay(ctx, "c", 1, []byte("different origin"), BindingContext{}); !errors.Is(err, ErrEventConflict) {
		t.Fatalf("conflicting origin: %v", err)
	}
	if messages, err := second.Messages(ctx, "c", 0, 10); err != nil || len(messages) != 1 {
		t.Fatalf("replay repeated the effect: %d %v", len(messages), err)
	}
	if state, err := second.State(ctx, "c"); err != nil || state.Seq != 1 {
		t.Fatalf("replay moved the committed position: %+v %v", state, err)
	}
}

func TestTrackedEventReceiptLossAndLegacy(t *testing.T) {
	s, st := newTestService(t, &writingEngine{})
	ctx := context.Background()
	if _, err := s.CreateGroup(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	seedDirectory(t, st, "c")
	// Simulate data written by a version that only recorded sequence 1.
	if err := st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, "c")
		if err != nil {
			return err
		}
		c.Seq, c.ReceiptFrom = 1, 0
		return writeConv(tx, "c", c)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.CheckReceivedReplay(ctx, "c", 1, []byte("legacy"), BindingContext{}); !errors.Is(err, ErrLegacyEventReceipt) {
		t.Fatalf("legacy position must be distinguishable: %v", err)
	}
	event := []byte("origin")
	if _, err := s.Receive(ctx, "c", 2, event); err != nil {
		t.Fatal(err)
	}
	c, err := s.State(ctx, "c")
	if err != nil || c.ReceiptFrom != 2 {
		t.Fatalf("state=%+v err=%v", c, err)
	}
	key := appliedEventKey("c", c.GroupID, 2)
	if err := st.Update(ctx, func(tx ports.WriteTx) error { return tx.Put(Namespace, key, []byte("truncated")) }); err != nil {
		t.Fatal(err)
	}
	if err := s.CheckReceivedReplay(ctx, "c", 2, event, BindingContext{}); !errors.Is(err, ErrCorruptEventReceipt) {
		t.Fatalf("corrupt receipt accepted: %v", err)
	}
	if err := st.Update(ctx, func(tx ports.WriteTx) error { return tx.Delete(Namespace, key) }); err != nil {
		t.Fatal(err)
	}
	reopened := &Service{st: st, key: s.key, crypto: s.crypto, engine: &writingEngine{fail: errors.New("must not reapply")}}
	if err := reopened.CheckReceivedReplay(ctx, "c", 2, event, BindingContext{}); !errors.Is(err, ErrMissingEventReceipt) {
		t.Fatalf("missing receipt accepted: %v", err)
	}
	if _, err := reopened.Receive(ctx, "c", 2, event); !errors.Is(err, ErrMissingEventReceipt) {
		t.Fatalf("retry must fail before entering engine: %v", err)
	}
	if err := reopened.Skip(ctx, "c", 2); !errors.Is(err, ErrMissingEventReceipt) {
		t.Fatalf("tombstone must not mask receipt loss: %v", err)
	}
	if msgs, err := reopened.Messages(ctx, "c", 0, 10); err != nil || len(msgs) != 1 {
		t.Fatalf("existing effect was changed: %d %v", len(msgs), err)
	}
}
