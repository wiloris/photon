package e2ee

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/eventdelivery"
)

var (
	ErrDeliveryUnverified = errors.New("e2ee: durable delivery has no verified effect")
	ErrDeliveryCapability = errors.New("e2ee: required durable delivery capability is absent or incompatible")
)

type messageDelivery struct {
	Assignment eventdelivery.Assignment
	Seq        uint64
}

func (m messageDelivery) positionKey() string {
	return fmt.Sprintf("%s/%020d", m.Assignment.Scope.ID(), m.Assignment.Position)
}
func (m messageDelivery) inboxKey() string { return "delivery/v2/inbox/" + m.positionKey() }
func (m messageDelivery) effectKey() string {
	return fmt.Sprintf("delivery/v2/effect/%s/%s", m.Assignment.Scope.ID(), m.Assignment.Origin)
}
func (m messageDelivery) ackKey() string {
	return fmt.Sprintf("delivery/v2/ack/%s/%020d", m.positionKey(), m.Assignment.Generation)
}

type deliveryInbox struct {
	Message    messageDelivery
	Ciphertext []byte
}

type deliveryAckRecord struct {
	Message   messageDelivery
	Outcome   eventdelivery.Digest
	Confirmed bool
	Revoked   bool
}

type deliveryEffect struct {
	Position int64
	Seq      uint64
	Digest   eventdelivery.Digest
	Receipt  [32]byte
}

const deliveryIdentityKey = "delivery/v2/identity"

// DeliveryRealm returns the capability already required by this local store.
func (s *Service) DeliveryRealm() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.delivery.Realm
}

func (s *Service) loadDeliveryIdentity(ctx context.Context) error {
	return s.st.View(ctx, func(tx ports.ReadTx) error {
		var stored DeliveryIdentity
		err := s.readDelivery(ctx, tx, deliveryIdentityKey, &stored)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if !eventdelivery.ValidRealm(stored.Realm) || s.dev == nil ||
			stored.DeviceIncarnation != eventdelivery.DeviceIncarnation(s.dev.PublicKey) ||
			(s.delivery != (DeliveryIdentity{}) && s.delivery != stored) {
			return ErrDeliveryUnverified
		}
		if stored.Account == "" && stored.Device == "" {
			if err := tx.ForEachPrefix(Namespace, []byte("delivery/v2/inbox/"), func(key, _ []byte) error {
				var inbox deliveryInbox
				if err := s.readDelivery(ctx, tx, string(key), &inbox); err != nil {
					return err
				}
				sc := inbox.Message.Assignment.Scope
				if sc.Account != s.dev.Account || sc.Device != s.dev.ID ||
					sc.Realm != stored.Realm || sc.DeviceIncarnation != stored.DeviceIncarnation {
					return ErrDeliveryUnverified
				}
				return nil
			}); err != nil {
				return err
			}
		} else if stored.Account != s.dev.Account || stored.Device != s.dev.ID {
			return ErrDeliveryUnverified
		}
		s.delivery = stored
		return nil
	})
}

// RequireDeliveryRealm pins the negotiated capability before processing any feed item.
func (s *Service) RequireDeliveryRealm(ctx context.Context, realm string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !eventdelivery.ValidRealm(realm) || s.dev == nil || len(s.dev.PublicKey) != 32 || s.dev.Sign == nil {
		return ErrDeliveryUnverified
	}
	identity := DeliveryIdentity{Realm: realm, DeviceIncarnation: eventdelivery.DeviceIncarnation(s.dev.PublicKey), Account: s.dev.Account, Device: s.dev.ID}
	previous := DeliveryIdentity{Realm: identity.Realm, DeviceIncarnation: identity.DeviceIncarnation}
	if s.delivery == identity {
		return nil
	}
	if s.delivery != (DeliveryIdentity{}) && s.delivery != previous {
		return ErrDeliveryUnverified
	}
	err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		var prior DeliveryIdentity
		err := s.readDelivery(ctx, tx, deliveryIdentityKey, &prior)
		switch {
		case errors.Is(err, ErrNotFound):
			return s.writeDelivery(ctx, tx, deliveryIdentityKey, identity)
		case err != nil:
			return err
		case prior == previous && s.delivery == previous:
			return s.writeDelivery(ctx, tx, deliveryIdentityKey, identity)
		case prior != identity:
			return ErrDeliveryUnverified
		default:
			return nil
		}
	})
	if err == nil {
		s.delivery = identity
	}
	return err
}

// DeliveryScope binds negotiated delivery to this store and device key.
func (s *Service) DeliveryScope(ctx context.Context, realm, conv string, group []byte) (eventdelivery.Scope, error) {
	if err := s.RequireDeliveryRealm(ctx, realm); err != nil {
		return eventdelivery.Scope{}, err
	}
	scope := eventdelivery.Scope{Realm: realm, Account: s.dev.Account, Device: s.dev.ID,
		DeviceIncarnation: eventdelivery.DeviceIncarnation(s.dev.PublicKey), Domain: eventdelivery.MLS,
		ScopeIncarnation: hex.EncodeToString(group), Conversation: conv}
	if !scope.Valid() {
		return eventdelivery.Scope{}, eventdelivery.ErrInvalid
	}
	return scope, nil
}

func (s *Service) deliveryScopeMatches(scope eventdelivery.Scope) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dev != nil && scope.Valid() && scope.Domain == eventdelivery.MLS &&
		scope.Account == s.dev.Account && scope.Device == s.dev.ID &&
		scope.Realm == s.delivery.Realm && scope.DeviceIncarnation == s.delivery.DeviceIncarnation
}

// ReceiveDeliveredMessage is the v2 adapter for a plain MLS application
// message. A scoped durable inbox entry precedes the domain transaction.
func (s *Service) ReceiveDeliveredMessage(ctx context.Context, a eventdelivery.Assignment, seq uint64, ciphertext []byte) error {
	delivery, err := s.checkedDelivery(a, seq, ciphertext)
	if err != nil {
		return err
	}
	if err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		return s.storeDeliveryInbox(ctx, tx, delivery)
	}); err != nil {
		return err
	}
	return s.applyDeliveryInbox(ctx, delivery)
}

// RebindDeliveryAck accepts a renewed ticket for an already proven effect.
// No receive path or MLS mutation is available in this transaction.
func (s *Service) RebindDeliveryAck(ctx context.Context, a eventdelivery.Assignment, seq uint64, ciphertext []byte) error {
	delivery, err := s.checkedDelivery(a, seq, ciphertext)
	if err != nil {
		return err
	}
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		if err := s.verifyDeliveryEffect(ctx, tx, delivery.Message); err != nil {
			return err
		}
		if err := s.storeDeliveryInbox(ctx, tx, delivery); err != nil {
			return err
		}
		return s.stageDeliveryAck(ctx, tx, delivery.Message)
	})
}

func (s *Service) checkedDelivery(a eventdelivery.Assignment, seq uint64, ciphertext []byte) (deliveryInbox, error) {
	o := eventdelivery.MLSOrigin(a.Scope, seq, ciphertext)
	if seq == 0 || !a.Valid() || !s.deliveryScopeMatches(a.Scope) || !o.Valid() || o.ID() != a.Origin || o.Effect() != a.Effect {
		return deliveryInbox{}, eventdelivery.ErrInvalid
	}
	return deliveryInbox{messageDelivery{Assignment: a, Seq: seq}, ciphertext}, nil
}

func (s *Service) storeDeliveryInbox(ctx context.Context, tx ports.WriteTx, inbox deliveryInbox) error {
	m := inbox.Message
	a := m.Assignment
	var prior deliveryInbox
	err := s.readDelivery(ctx, tx, m.inboxKey(), &prior)
	if err == nil {
		pa := prior.Message.Assignment
		if prior.Message.Seq != m.Seq || !bytes.Equal(prior.Ciphertext, inbox.Ciphertext) || pa.Origin != a.Origin || pa.Effect != a.Effect ||
			pa.Scope != a.Scope || pa.Position != a.Position ||
			pa.Generation > a.Generation || (pa.Generation == a.Generation && pa.Ticket != a.Ticket) {
			return ErrDeliveryUnverified
		}
		if prior.Message == m {
			return nil
		}
	} else if !errors.Is(err, ErrNotFound) {
		return err
	}
	return s.writeDelivery(ctx, tx, m.inboxKey(), inbox)
}

// ResumeReceivedDelivery resumes a durable RECEIVED position without a new network frame.
func (s *Service) ResumeReceivedDelivery(ctx context.Context, scope eventdelivery.Scope, position int64) error {
	if !s.deliveryScopeMatches(scope) || position <= 0 {
		return eventdelivery.ErrInvalid
	}
	key := (messageDelivery{Assignment: eventdelivery.Assignment{Scope: scope, Position: position}}).inboxKey()
	var inbox deliveryInbox
	if err := s.st.View(ctx, func(tx ports.ReadTx) error {
		return s.readDelivery(ctx, tx, key, &inbox)
	}); err != nil {
		return err
	}
	if inbox.Message.inboxKey() != key {
		return ErrDeliveryUnverified
	}
	return s.applyDeliveryInbox(ctx, inbox)
}

func (s *Service) applyDeliveryInbox(ctx context.Context, inbox deliveryInbox) error {
	m := inbox.Message
	a := m.Assignment
	o := eventdelivery.MLSOrigin(a.Scope, m.Seq, inbox.Ciphertext)
	if m.Seq == 0 || !a.Valid() || !s.deliveryScopeMatches(a.Scope) || !o.Valid() || o.ID() != a.Origin || o.Effect() != a.Effect {
		return ErrDeliveryUnverified
	}
	_, err := s.receiveBound(ctx, a.Scope.Conversation, m.Seq, inbox.Ciphertext, BindingContext{}, &m)
	return err
}

func (s *Service) prepareDeliveredApply(ctx context.Context, tx ports.WriteTx, c ConvState, m messageDelivery) (bool, error) {
	a := m.Assignment
	if hex.EncodeToString(c.GroupID) != a.Scope.ScopeIncarnation {
		return false, ErrDeliveryUnverified
	}
	var inbox deliveryInbox
	if err := s.readDelivery(ctx, tx, m.inboxKey(), &inbox); err != nil {
		return false, err
	}
	if inbox.Message != m {
		return false, ErrDeliveryUnverified
	}
	if m.Seq > c.Seq {
		return false, nil
	}
	if err := s.verifyDeliveryEffect(ctx, tx, m); err != nil {
		return false, err
	}
	return true, s.stageDeliveryAck(ctx, tx, m)
}

func (s *Service) verifyDeliveryEffect(ctx context.Context, tx ports.ReadTx, m messageDelivery) error {
	a := m.Assignment
	var effect deliveryEffect
	if err := s.readDelivery(ctx, tx, m.effectKey(), &effect); err != nil {
		if errors.Is(err, ErrNotFound) {
			return ErrDeliveryUnverified
		}
		return err
	}
	if effect.Position != a.Position || effect.Seq != m.Seq || effect.Digest != a.Effect {
		return ErrDeliveryUnverified
	}
	conv, err := readConv(tx, a.Scope.Conversation)
	if err != nil {
		return err
	}
	if m.Seq > conv.Seq || hex.EncodeToString(conv.GroupID) != a.Scope.ScopeIncarnation ||
		verifyAppliedEvent(tx, a.Scope.Conversation, conv, m.Seq, &effect.Receipt) != nil {
		return ErrDeliveryUnverified
	}
	raw, err := s.getSecret(ctx, tx, msgKey(a.Scope.Conversation, m.Seq))
	if err != nil {
		return err
	}
	var message Message
	defer clear(raw)
	if json.Unmarshal(raw, &message) != nil || message.Seq != m.Seq || message.View().Status != "" {
		return ErrDeliveryUnverified
	}
	return nil
}

func (s *Service) putReceivedMessage(ctx context.Context, tx ports.WriteTx, conv string, msg Message, m *messageDelivery) error {
	if m != nil && msg.View().Status != "" {
		return ErrDeliveryUnverified
	}
	if err := s.putMessage(ctx, tx, conv, msg); err != nil || m == nil {
		return err
	}
	a := m.Assignment
	if _, err := tx.Get(Namespace, []byte(m.effectKey())); !errors.Is(err, ports.ErrNotFound) {
		if err != nil {
			return err
		}
		return ErrDeliveryUnverified
	}
	var inbox deliveryInbox
	if err := s.readDelivery(ctx, tx, m.inboxKey(), &inbox); err != nil {
		return err
	}
	receipt := eventDigest("", inbox.Ciphertext, BindingContext{})
	if err := s.writeDelivery(ctx, tx, m.effectKey(), deliveryEffect{a.Position, m.Seq, a.Effect, receipt}); err != nil {
		return err
	}
	return s.stageDeliveryAck(ctx, tx, *m)
}

func (s *Service) stageDeliveryAck(ctx context.Context, tx ports.WriteTx, m messageDelivery) error {
	// Preserve already confirmed ACKs when the exact ticket is replayed.
	var saved deliveryAckRecord
	err := s.readDelivery(ctx, tx, m.ackKey(), &saved)
	a := m.Assignment
	outcome := eventdelivery.AppliedMessage(a.Origin, a.Effect)
	if err == nil {
		if saved.Message != m || saved.Outcome != outcome {
			return ErrDeliveryUnverified
		}
		return nil
	}
	if !errors.Is(err, ErrNotFound) {
		return err
	}
	return s.writeDelivery(ctx, tx, m.ackKey(), deliveryAckRecord{Message: m, Outcome: outcome})
}

// PendingDeliveryAcks reopens APPLIED records before signing a retry.
func (s *Service) PendingDeliveryAcks(ctx context.Context, scope eventdelivery.Scope) ([]eventdelivery.Ack, error) {
	if !s.deliveryScopeMatches(scope) || s.dev.Sign == nil {
		return nil, eventdelivery.ErrInvalid
	}
	var acks []eventdelivery.Ack
	prefix := []byte(fmt.Sprintf("delivery/v2/ack/%s/", scope.ID()))
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEachPrefix(Namespace, prefix, func(key, _ []byte) error {
			var rec deliveryAckRecord
			if err := s.readDelivery(ctx, tx, string(key), &rec); err != nil {
				return err
			}
			m := rec.Message
			a := m.Assignment
			if a.Scope != scope || m.ackKey() != string(key) || !a.Valid() ||
				rec.Outcome != eventdelivery.AppliedMessage(a.Origin, a.Effect) {
				return ErrDeliveryUnverified
			}
			if rec.Confirmed || rec.Revoked {
				return nil
			}
			var received deliveryInbox
			if err := s.readDelivery(ctx, tx, m.inboxKey(), &received); err != nil {
				return err
			}
			if received.Message.Assignment.Generation > a.Generation {
				return nil // the current ticket superseded this retry
			}
			if received.Message != m {
				return ErrDeliveryUnverified
			}
			if err := s.verifyDeliveryEffect(ctx, tx, m); err != nil {
				return err
			}
			acks = append(acks, eventdelivery.Ack{Assignment: a, Outcome: rec.Outcome})
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	for i := range acks {
		id := acks[i].ID()
		sig, err := s.dev.Sign(ctx, id[:])
		if err != nil {
			return nil, err
		}
		acks[i].Signature = sig
	}
	return acks, nil
}

// ConfirmDeliveryAck consumes only the exact receipt returned by Backend.
func (s *Service) ConfirmDeliveryAck(ctx context.Context, ack eventdelivery.Ack, id eventdelivery.Digest) error {
	return s.finishDeliveryAck(ctx, ack, id, false)
}

// CloseRedactedDeliveryAck records that the server cancelled the obligation.
func (s *Service) CloseRedactedDeliveryAck(ctx context.Context, ack eventdelivery.Ack) error {
	return s.finishDeliveryAck(ctx, ack, ack.ID(), true)
}

func (s *Service) finishDeliveryAck(ctx context.Context, ack eventdelivery.Ack, id eventdelivery.Digest, redacted bool) error {

	if !ack.Valid() || !s.deliveryScopeMatches(ack.Scope) || ack.ID() != id {
		return eventdelivery.ErrInvalid
	}
	m := messageDelivery{Assignment: ack.Assignment}
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		var rec deliveryAckRecord
		if err := s.readDelivery(ctx, tx, m.ackKey(), &rec); err != nil {
			return err
		}
		if rec.Message.Assignment != ack.Assignment || rec.Outcome != ack.Outcome {
			return ErrDeliveryUnverified
		}
		if redacted {
			rec.Revoked = true
		} else {
			rec.Confirmed = true
		}
		return s.writeDelivery(ctx, tx, m.ackKey(), rec)
	})
}

func (s *Service) readDelivery(ctx context.Context, tx ports.ReadTx, key string, out any) error {
	raw, err := s.getSecret(ctx, tx, key)
	if err != nil {
		return err
	}
	defer clear(raw)
	if json.Unmarshal(raw, out) != nil {
		return ErrDeliveryUnverified
	}
	return nil
}
func (s *Service) writeDelivery(ctx context.Context, tx ports.WriteTx, key string, record any) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	defer clear(raw)
	return s.putSecret(ctx, tx, key, raw)
}
