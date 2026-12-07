package e2eeclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"

	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/media"
)

const (
	actSendApplication    = 1314
	actPreparePublication = 1315
	actPublicationStatus  = 1316
	actCancelPublication  = 1317
)

type Publication struct {
	MessageHash string   `json:"message_hash,omitempty"`
	ID          string   `json:"intent_id"`
	MediaIDs    []string `json:"media_ids"`
	Deadline    int64    `json:"deadline"`
	State       string   `json:"state"`
	MLSSeq      uint64   `json:"mls_seq"`
}

func (c *Client) SendApplication(ctx context.Context, conv string, peers []string, key string, raw []byte) (SendResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ps, err := c.svc.PendingSends(ctx, conv)
	if err != nil {
		return SendResult{}, err
	}
	for _, p := range ps {
		if p.Key == key {
			if p.Version != 1 || !bytes.Equal(p.Text, raw) {
				return SendResult{}, e2ee.ErrApplicationConflict
			}
			return c.deliver(ctx, conv, p)
		}
	}
	if len(peers) == 0 {
		var err error
		peers, err = c.svc.Peers(ctx, conv)
		if err != nil {
			return SendResult{}, err
		}
	}
	if err := c.syncLocked(ctx, conv, peers); err != nil {
		return SendResult{}, err
	}
	if err := c.peersReady(ctx, conv, peers); err != nil {
		return SendResult{}, err
	}
	p, err := c.svc.StageApplication(ctx, conv, key, raw)
	var already *e2ee.AlreadySent
	if errors.As(err, &already) {
		return SendResult{MLSSeq: already.Seq}, nil
	}
	if err != nil {
		return SendResult{}, err
	}
	return c.deliver(ctx, conv, p)
}
func (c *Client) publication(ctx context.Context, conv string, p e2ee.PendingSend, cancel bool) (Publication, error) {
	var out Publication
	action := int32(actPublicationStatus)
	if cancel {
		action = actCancelPublication
	}
	err := c.do(ctx, action, map[string]any{"version": 1, "conversation_id": conv, "intent_id": p.IntentID}, &out)
	if err == nil && (out.ID != p.IntentID || !slices.Equal(out.MediaIDs, p.MediaIDs)) {
		err = errors.New("e2eeclient: publication response mismatch")
	}
	return out, err
}
func (c *Client) deliverApplication(ctx context.Context, conv string, p e2ee.PendingSend) (SendResult, error) {
	if p.Failed != "" {
		return SendResult{}, e2ee.ErrPublicationTerminal
	}
	if c.mediaTasks != nil || p.TaskID != "" {
		allowed, err := c.taskMaySend(ctx, conv, p)
		if err != nil {
			return SendResult{}, err
		}
		if !allowed {
			// Read-only reconciliation is allowed even when publication is paused.
			if len(p.Ciphertext) > 0 {
				status, err := c.publication(ctx, conv, p, false)
				if err != nil {
					return SendResult{}, err
				}
				if status.State == "accepted" {
					return c.markDelivered(ctx, conv, p, SendResult{MLSSeq: status.MLSSeq, MessageHash: status.MessageHash})
				}
			}
			return SendResult{}, media.ErrTaskState
		}
	}
	var status Publication
	var err error
	if len(p.Ciphertext) == 0 {
		err = c.do(ctx, actPreparePublication, map[string]any{"version": 1, "conversation_id": conv, "client_msg_id": p.Key, "media_ids": p.MediaIDs}, &status)
		if err != nil {
			return SendResult{}, err
		}
		if status.ID != p.IntentID || !slices.Equal(status.MediaIDs, p.MediaIDs) {
			return SendResult{}, errors.New("e2eeclient: publication response mismatch")
		}
	} else {
		status, err = c.publication(ctx, conv, p, false)
		if err != nil {
			return SendResult{}, err
		} // unknown: retain all bytes, never create a new intent
	}
	switch status.State {
	case "cancelled", "expired":
		if err := c.svc.FailPublication(ctx, conv, p.Key, status.State); err != nil {
			return SendResult{}, err
		}
		return SendResult{}, e2ee.ErrPublicationTerminal
	case "accepted":
		if len(p.Ciphertext) == 0 || status.MLSSeq == 0 {
			return SendResult{}, errors.New("e2eeclient: invalid accepted publication")
		}
		return c.markDelivered(ctx, conv, p, SendResult{MLSSeq: status.MLSSeq, MessageHash: status.MessageHash})
	case "pending":
	default:
		return SendResult{}, errors.New("e2eeclient: invalid publication state")
	}
	if len(p.Ciphertext) > 0 && p.Epoch != nil {
		epoch, err := c.svc.Epoch(ctx, conv)
		if err != nil {
			return SendResult{}, err
		}
		if epoch != *p.Epoch {
			// Resolve the old operation in its slot; never reseal a saved send.
			state, err := c.cancelApplicationLocked(ctx, conv, p.Key)
			if err != nil {
				return SendResult{}, err
			}
			if state.State == "accepted" {
				return c.markDelivered(ctx, conv, p, SendResult{MLSSeq: state.MLSSeq, MessageHash: state.MessageHash})
			}
			if state.State == "cancelled" || state.State == "expired" {
				return SendResult{}, e2ee.ErrPublicationTerminal
			}
			return SendResult{}, errors.New("e2eeclient: unresolved stale epoch publication")
		}
	}
	if len(p.Ciphertext) == 0 {
		p.Ciphertext, err = c.svc.EncryptPendingApplication(ctx, conv, p.Key, p.IntentID, p.Text)
		if err != nil {
			return SendResult{}, err
		}
	}
	var res SendResult
	err = c.do(ctx, actSendApplication, map[string]any{"version": p.Version, "conversation_id": conv, "client_msg_id": p.Key, "intent_id": p.IntentID, "media_ids": p.MediaIDs, "message": p.Ciphertext}, &res)
	if err != nil {
		if IsCode(err, "publication_closed") || IsCode(err, "forbidden") || IsCode(err, "no_access") || IsCode(err, "archived") || IsCode(err, "conversation_not_found") {
			// An ACL rejection is not itself a receipt. Serialize cancellation against
			// a possible competing accepted Send before declaring terminal failure.
			state, e := c.publication(ctx, conv, p, true)
			if e != nil {
				return SendResult{}, e
			}
			if state.State == "accepted" {
				return c.markDelivered(ctx, conv, p, SendResult{MLSSeq: state.MLSSeq, MessageHash: state.MessageHash})
			}
			if state.State == "cancelled" || state.State == "expired" {
				if e := c.svc.FailPublication(ctx, conv, p.Key, state.State); e != nil {
					return SendResult{}, e
				}
				return SendResult{}, e2ee.ErrPublicationTerminal
			}
		}
		return SendResult{}, err
	} // unknown errors retain the exact operation; next attempt starts with status
	return c.markDelivered(ctx, conv, p, res)
}
func (c *Client) markDelivered(ctx context.Context, conv string, p e2ee.PendingSend, res SendResult) (SendResult, error) {
	if p.Version == 1 {
		sum := sha256.Sum256(p.Ciphertext)
		if len(p.Ciphertext) == 0 || res.MessageHash != hex.EncodeToString(sum[:]) {
			return SendResult{}, errors.New("e2eeclient: accepted ciphertext mismatch")
		}
	}
	if res.MLSSeq == 0 {
		return SendResult{}, errors.New("e2eeclient: missing accepted sequence")
	}
	if err := c.svc.Sent(ctx, conv, p.Key, res.MLSSeq); err != nil && !errors.Is(err, e2ee.ErrSequenceGap) && !errors.Is(err, e2ee.ErrDuplicate) && !errors.Is(err, e2ee.ErrNotFound) {
		return SendResult{}, err
	}
	return res, nil
}

// Cancellation is reconciled by the slot. An accepted message is never failed.
func (c *Client) CancelApplication(ctx context.Context, conv, key string) (Publication, error) {
	if !e2ee.ValidPublicationIdentity(conv, key) {
		return Publication{}, e2ee.ErrApplicationConflict
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cancelApplicationLocked(ctx, conv, key)
}
func (c *Client) cancelApplicationLocked(ctx context.Context, conv, key string) (Publication, error) {
	ps, err := c.svc.PendingSends(ctx, conv)
	if err != nil {
		return Publication{}, err
	}
	for _, p := range ps {
		if p.Key == key && p.Version == 1 {
			// A staged operation may have lost Prepare's ACK. Repeat the same Prepare
			// first, then cancel its authoritative result.
			if len(p.Ciphertext) == 0 {
				var status Publication
				if err := c.do(ctx, actPreparePublication, map[string]any{"version": 1, "conversation_id": conv, "client_msg_id": p.Key, "media_ids": p.MediaIDs}, &status); err != nil {
					return Publication{}, err
				}
			}
			st, err := c.publication(ctx, conv, p, true)
			if err != nil {
				return st, err
			}
			if st.State == "accepted" {
				sum := sha256.Sum256(p.Ciphertext)
				if len(p.Ciphertext) == 0 || st.MessageHash != hex.EncodeToString(sum[:]) {
					return st, errors.New("e2eeclient: accepted ciphertext mismatch")
				}
			}
			if st.State == "cancelled" || st.State == "expired" {
				err = c.svc.FailPublication(ctx, conv, key, st.State)
			}
			return st, err
		}
	}
	var st Publication
	err = c.do(ctx, actCancelPublication, map[string]any{"version": 1, "conversation_id": conv, "intent_id": key}, &st)
	if err == nil && st.ID != key {
		return Publication{}, errors.New("e2eeclient: publication response mismatch")
	}
	return st, err
}
