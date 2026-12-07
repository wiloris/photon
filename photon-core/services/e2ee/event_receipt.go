package e2ee

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/wiloris/photon/photon-core/ports"
)

// ErrEventConflict means a known MLS position names different immutable data.
var ErrEventConflict = errors.New("e2ee: replay changed the event at an applied MLS position")

var (
	ErrLegacyEventReceipt  = errors.New("e2ee: no verifiable receipt at this legacy MLS position")
	ErrMissingEventReceipt = errors.New("e2ee: receipt missing at a tracked MLS position")
	ErrCorruptEventReceipt = errors.New("e2ee: receipt at an applied MLS position is corrupt")
	ErrEventTombstoned     = errors.New("e2ee: MLS position is already tombstoned")
)

var (
	tombstoneReceipt = eventDigest("tombstone", nil, BindingContext{})
	ackOnlyReceipt   = eventDigest("ack-only", nil, BindingContext{})
)

// The MLS server sequence is the origin position. It is scoped by the
// existing conversation and MLS group identity in this device's store.
func appliedEventKey(conv string, group []byte, seq uint64) []byte {
	return []byte(fmt.Sprintf("applied/%s/%s/%020d", hex.EncodeToString([]byte(conv)), hex.EncodeToString(group), seq))
}

func eventDigest(kind string, message []byte, binding BindingContext) [32]byte {
	payload, _ := json.Marshal(struct {
		Kind    string
		Message []byte
		Binding BindingContext
	}{kind, message, binding})
	return sha256.Sum256(payload)
}

func verifyAppliedEvent(tx ports.ReadTx, conv string, c ConvState, seq uint64, digest *[32]byte) error {
	prior, err := tx.Get(Namespace, appliedEventKey(conv, c.GroupID, seq))
	if errors.Is(err, ports.ErrNotFound) {
		if c.ReceiptFrom == 0 || seq < c.ReceiptFrom {
			return ErrLegacyEventReceipt
		}
		return ErrMissingEventReceipt
	}
	if err != nil {
		return err
	}
	if len(prior) != sha256.Size {
		return ErrCorruptEventReceipt
	}
	if digest != nil && bytes.Equal(prior, ackOnlyReceipt[:]) {
		return ErrLegacyEventReceipt
	}
	if digest != nil && bytes.Equal(prior, tombstoneReceipt[:]) && *digest != tombstoneReceipt {
		return ErrEventTombstoned
	}
	if digest != nil && !bytes.Equal(prior, digest[:]) {
		return ErrEventConflict
	}
	return nil
}

// claimAppliedEvent runs in the transaction that advances Seq and writes the
// domain effect. A rollback leaves neither a receipt nor an applied position.
func claimAppliedEvent(tx ports.WriteTx, conv string, c *ConvState, seq uint64, digest [32]byte) error {
	if err := checkNext(c.Seq, seq); err != nil {
		if errors.Is(err, ErrDuplicate) {
			if receipt := verifyAppliedEvent(tx, conv, *c, seq, &digest); receipt != nil && !errors.Is(receipt, ErrLegacyEventReceipt) {
				return receipt
			}
		}
		return err
	}
	if c.ReceiptFrom == 0 {
		c.ReceiptFrom = seq
	}
	return tx.Put(Namespace, appliedEventKey(conv, c.GroupID, seq), digest[:])
}

// CheckReceivedReplay verifies an already applied wire item without running
// the MLS ratchet again. Recovery of a feed cursor can overlap old positions.
func (s *Service) CheckReceivedReplay(ctx context.Context, conv string, seq uint64, message []byte, binding BindingContext) error {
	return s.CheckFeedReplay(ctx, conv, seq, "", message, binding)
}

func (s *Service) CheckFeedReplay(ctx context.Context, conv string, seq uint64, kind string, message []byte, binding BindingContext) error {
	digest := eventDigest(kind, message, boundedBinding(binding))
	return s.st.View(ctx, func(tx ports.ReadTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if seq == 0 || seq > c.Seq {
			return ErrSequenceGap
		}
		return verifyAppliedEvent(tx, conv, c, seq, &digest)
	})
}
