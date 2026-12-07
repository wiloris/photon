package e2ee

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
)

type rejectMessageStorage struct{ ports.Storage }
type rejectMessageTx struct{ ports.WriteTx }

var errTombstoneWrite = errors.New("injected message write failure")

func (s rejectMessageStorage) Update(ctx context.Context, fn func(ports.WriteTx) error) error {
	return s.Storage.Update(ctx, func(tx ports.WriteTx) error { return fn(rejectMessageTx{tx}) })
}
func (tx rejectMessageTx) Put(ns string, key, value []byte) error {
	if ns == Namespace && strings.HasPrefix(string(key), msgPrefix) {
		return errTombstoneWrite
	}
	return tx.WriteTx.Put(ns, key, value)
}
func TestTombstoneAtomicAndIdempotentWithoutRatchetRewind(t *testing.T) {
	ctx := context.Background()
	s, st := newTestService(t, &writingEngine{})
	if _, err := s.CreateGroup(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	if err := s.AckSent(ctx, "c", 1); err != nil {
		t.Fatal(err)
	}
	if err := st.Update(ctx, func(tx ports.WriteTx) error {
		return s.putMessage(ctx, tx, "c", Message{Seq: 1, Text: []byte("private"), Binding: BindingContext{Version: 1, IntentID: "intent", MediaIDs: []string{"media"}}})
	}); err != nil {
		t.Fatal(err)
	}
	before := storedState(t, s)
	if err := s.Skip(ctx, "c", 1); err != nil {
		t.Fatal(err)
	}
	if err := s.Skip(ctx, "c", 1); err != nil {
		t.Fatal(err)
	}
	messages, err := s.Messages(ctx, "c", 0, 1)
	if err != nil || len(messages) != 1 || messages[0].View().Status != "deleted" || messages[0].View().Text != "" || len(messages[0].Binding.MediaIDs) != 1 {
		t.Fatal("tombstone did not preserve private cleanup authority", err)
	}
	s.st = rejectMessageStorage{st}
	if err := s.Skip(ctx, "c", 2); !errors.Is(err, errTombstoneWrite) {
		t.Fatal(err)
	}
	s.st = st
	state, err := s.State(ctx, "c")
	if err != nil || state.Seq != 1 {
		t.Fatal("sequence advanced without tombstone", err)
	}
	if storedState(t, s) != before {
		t.Fatal("MLS ratchet changed")
	}
	if err := s.Skip(ctx, "c", 3); !errors.Is(err, ErrSequenceGap) {
		t.Fatal("gap accepted", err)
	}
	if err := s.Skip(ctx, "c", 2); err != nil {
		t.Fatal(err)
	}
	if err := s.CheckReceivedReplay(ctx, "c", 2, []byte("late application event"), BindingContext{}); !errors.Is(err, ErrEventTombstoned) {
		t.Fatalf("old message must not replace its tombstone: %v", err)
	}
	messages, err = s.Messages(ctx, "c", 1, 1)
	if err != nil || len(messages) != 1 || !messages[0].Deleted {
		t.Fatal("new tombstone not stored", err)
	}
}
