package e2eeclient

import (
	"context"
	"errors"
	"slices"

	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/recoverycatalog"
)

var ErrRecoveryArchiveMismatch = errors.New("e2eeclient: recovery archive and local prefix disagree")

// BoundHistory is an ordinary-text checkpoint for the same device's MLS store.
// It contains local plaintext and must be kept in authenticated encrypted
// storage. This type carries no MLS secrets and is not an import format.
type BoundHistory struct {
	Snapshot recoverycatalog.Snapshot `json:"catalog"`
	Text     []e2ee.RecoveryText      `json:"text"`
}

func (c *Client) RecoveryCatalog(ctx context.Context) (recoverycatalog.Snapshot, error) {
	var snapshot recoverycatalog.Snapshot
	err := c.do(ctx, actSync, recoverycatalog.Request{Operation: recoverycatalog.Capture}, &snapshot)
	if err == nil && (snapshot.ID == "" || snapshot.Account != c.account || snapshot.Device != c.devID) {
		err = ErrRecoveryArchiveMismatch
	}
	return snapshot, err
}

func (c *Client) ValidateRecoveryCatalog(ctx context.Context, snapshot recoverycatalog.Snapshot) (recoverycatalog.Snapshot, error) {
	if snapshot.ID == "" || snapshot.Account != c.account || snapshot.Device != c.devID {
		return recoverycatalog.Snapshot{}, ErrRecoveryArchiveMismatch
	}
	var reply recoverycatalog.Validation
	err := c.do(ctx, actSync, recoverycatalog.Request{Operation: recoverycatalog.Validate, Snapshot: &snapshot}, &reply)
	if err == nil && (reply.Current.ID == "" || reply.Current.Account != c.account || reply.Current.Device != c.devID) {
		err = ErrRecoveryArchiveMismatch
	}
	return reply.Current, err
}

// CaptureBoundHistory captures the server boundary before reading exact local
// rows. It fails if local MLS state, text or the server prefix no longer match.
func (c *Client) CaptureBoundHistory(ctx context.Context) (BoundHistory, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	base, err := c.RecoveryCatalog(ctx)
	if err != nil {
		return BoundHistory{}, err
	}
	text, err := c.svc.ReadRecoveryText(ctx, base)
	if err != nil {
		return BoundHistory{}, err
	}
	if _, err := c.ValidateRecoveryCatalog(ctx, base); err != nil {
		return BoundHistory{}, err
	}
	return BoundHistory{Snapshot: base, Text: text}, nil
}

// ContinueBoundHistory only starts at an authenticated server cursor whose
// prefix still exists on this device. The regular Sync/ACK path applies the
// delta. Returning a checkpoint requires readback through the validated head.
func (c *Client) ContinueBoundHistory(ctx context.Context, archive BoundHistory) (BoundHistory, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	base := archive.Snapshot
	if _, err := c.ValidateRecoveryCatalog(ctx, base); err != nil {
		return BoundHistory{}, err
	}
	text, err := c.svc.ReadRecoveryText(ctx, base)
	if err != nil {
		return BoundHistory{}, err
	}
	if !slices.Equal(text, archive.Text) {
		return BoundHistory{}, ErrRecoveryArchiveMismatch
	}
	for _, cut := range base.Cuts {
		if len(cut.GroupID) == 0 {
			continue
		}
		peers, err := c.svc.Peers(ctx, cut.ID)
		if err != nil {
			return BoundHistory{}, err
		}
		if c.feeds == nil {
			c.feeds = make(map[string]feedMark)
		}
		c.feeds[cut.ID] = feedMark{cursor: cut.Cursor, seq: cut.MLSSeq}
		if err := c.syncLocked(ctx, cut.ID, peers); err != nil {
			delete(c.feeds, cut.ID)
			return BoundHistory{}, err
		}
	}
	head, err := c.ValidateRecoveryCatalog(ctx, base)
	if err != nil {
		return BoundHistory{}, err
	}
	text, err = c.svc.ReadRecoveryText(ctx, head)
	if err != nil {
		return BoundHistory{}, err
	}
	if _, err := c.ValidateRecoveryCatalog(ctx, head); err != nil {
		return BoundHistory{}, err
	}
	return BoundHistory{Snapshot: head, Text: text}, nil
}
