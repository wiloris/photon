package e2ee

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/eventdelivery"
)

type failDeliveryAckStore struct {
	ports.Storage
	fail bool
}

type failDeliveryAckTx struct {
	ports.WriteTx
	fail bool
}

var errTestDeliveryWrite = errors.New("test: ack storage unavailable")

func (s *failDeliveryAckStore) Update(ctx context.Context, write func(ports.WriteTx) error) error {
	return s.Storage.Update(ctx, func(tx ports.WriteTx) error {
		return write(failDeliveryAckTx{tx, s.fail})
	})
}

func (tx failDeliveryAckTx) Put(ns string, key, value []byte) error {
	if tx.fail && strings.HasPrefix(string(key), "delivery/v2/ack/") {
		return errTestDeliveryWrite
	}
	return tx.WriteTx.Put(ns, key, value)
}

func TestDeliveryAtomicApply(t *testing.T) {
	ctx := context.Background()
	engine := &writingEngine{}
	svc, st := newTestService(t, engine)
	if _, err := svc.CreateGroup(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	seedDirectory(t, st, "c")
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	svc.dev = &Device{Account: "p", ID: "d", PublicKey: pub, Sign: func(_ context.Context, b []byte) ([]byte, error) {
		return ed25519.Sign(priv, b), nil
	}}
	svc.delivery = DeliveryIdentity{Realm: "r", DeviceIncarnation: "di"}
	scope := eventdelivery.Scope{Realm: "r", Account: "p", Device: "d", DeviceIncarnation: "di",
		Domain: eventdelivery.MLS, Conversation: "c", ScopeIncarnation: "67"}
	makeEvent := func(key string, q int64) (eventdelivery.Origin, eventdelivery.Assignment) {
		o := eventdelivery.Origin{Realm: scope.Realm, Domain: scope.Domain, Conversation: scope.Conversation,
			SourceKey: key, SourceIncarnation: scope.ScopeIncarnation, Kind: eventdelivery.MLSMessage, Payload: []byte(key)}
		return o, eventdelivery.Assignment{Scope: scope, Generation: 1, Position: q,
			Origin: o.ID(), Effect: o.Effect(), Ticket: sha256.Sum256([]byte("ticket" + key))}
	}
	o, a := makeEvent("c/00000000000000000001", 1)
	injected := &failDeliveryAckStore{Storage: st, fail: true}
	svc.st = injected
	if err := svc.ReceiveDeliveredMessage(ctx, a, 1, o.Payload); !errors.Is(err, errTestDeliveryWrite) {
		t.Fatalf("expected injected write failure: %v", err)
	}
	state, _ := svc.State(ctx, "c")
	if state.Seq != 0 || storedState(t, svc) != "v0" {
		t.Fatal("domain state survived aborted ACK transaction")
	}
	if acks, err := svc.PendingDeliveryAcks(ctx, scope); err != nil || len(acks) != 0 {
		t.Fatalf("RECEIVED exported ACK: %d %v", len(acks), err)
	}
	injected.fail = false
	if err := svc.ResumeReceivedDelivery(ctx, scope, 1); err != nil {
		t.Fatal(err)
	}
	if acks, err := svc.PendingDeliveryAcks(ctx, scope); err != nil || len(acks) != 1 || !acks[0].Verify(pub) {
		t.Fatalf("APPLIED missing a good ACK: %d %v", len(acks), err)
	}
	if err := st.Update(ctx, func(tx ports.WriteTx) error {
		return tx.Delete(Namespace, []byte(appliedEventKey("c", []byte("g"), 1)))
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PendingDeliveryAcks(ctx, scope); !errors.Is(err, ErrDeliveryUnverified) {
		t.Fatalf("damaged receipt still eligible: %v", err)
	}
	o, a = makeEvent("c/00000000000000000002", 2)
	engine.fail = ErrInvalidMessage
	if err := svc.ReceiveDeliveredMessage(ctx, a, 2, o.Payload); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("invalid MLS frame: %v", err)
	}
	state, _ = svc.State(ctx, "c")
	if state.Seq != 1 {
		t.Fatal("strict delivery adapter advanced on rejected effect")
	}
}

func TestDeliveryIdentitySurvivesReopenAndRejectsMismatchedStore(t *testing.T) {
	ctx := context.Background()
	engine := &writingEngine{}
	svc, st := newTestService(t, engine)
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	svc.dev = &Device{Account: "p", ID: "d", PublicKey: pub, Sign: func(_ context.Context, b []byte) ([]byte, error) {
		return ed25519.Sign(priv, b), nil
	}}
	prior := DeliveryIdentity{Realm: "r", DeviceIncarnation: eventdelivery.DeviceIncarnation(pub)}
	if err := st.Update(ctx, func(tx ports.WriteTx) error {
		return svc.writeDelivery(ctx, tx, deliveryIdentityKey, prior)
	}); err != nil {
		t.Fatal(err)
	}
	reopen := func(account string) *Service {
		dev := *svc.dev
		dev.Account = account
		return &Service{st: st, crypto: svc.crypto, key: svc.key, engine: engine, dev: &dev}
	}
	first := reopen("p")
	if err := first.loadDeliveryIdentity(ctx); err != nil || first.DeliveryRealm() != "r" {
		t.Fatalf("3B pin was lost: %v", err)
	}
	if err := first.RequireDeliveryRealm(ctx, "other"); !errors.Is(err, ErrDeliveryUnverified) {
		t.Fatalf("realm mismatch: %v", err)
	}
	if err := first.RequireDeliveryRealm(ctx, "r"); err != nil {
		t.Fatal(err)
	}
	if err := reopen("p").loadDeliveryIdentity(ctx); err != nil {
		t.Fatal(err)
	}
	if err := reopen("different-account").loadDeliveryIdentity(ctx); !errors.Is(err, ErrDeliveryUnverified) {
		t.Fatalf("account mismatch passed: %v", err)
	}
	if err := st.Update(ctx, func(tx ports.WriteTx) error {
		return tx.Put(Namespace, []byte(deliveryIdentityKey), []byte("corrupt"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := reopen("p").loadDeliveryIdentity(ctx); err == nil {
		t.Fatal("corrupt delivery state treated as unpinned")
	}
}
