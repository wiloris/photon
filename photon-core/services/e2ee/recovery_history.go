package e2ee

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/recoverycatalog"
)

var ErrRecoveryHistoryIncomplete = errors.New("e2ee: the local MLS store does not cover this recovery catalog")

// RecoveryTextDigest matches the existing applied-event receipt for an ordinary MLS message.
func RecoveryTextDigest(ciphertext []byte) [32]byte {
	return eventDigest("", ciphertext, BindingContext{})
}

type RecoveryText struct {
	Conversation string `json:"conversation_id"`
	Seq          uint64 `json:"mls_seq"`
	Sender       string `json:"sender"`
	Text         string `json:"text"`
}

// ReadRecoveryText verifies every expected text in one local read transaction.
// A cursor, local sequence watermark or successful Join is insufficient.
func (s *Service) ReadRecoveryText(ctx context.Context, catalog recoverycatalog.Snapshot) ([]RecoveryText, error) {
	if s.dev == nil || catalog.Account != s.dev.Account || catalog.Device != s.dev.ID {
		return nil, ErrRecoveryHistoryIncomplete
	}
	out := []RecoveryText{}
	totalBytes := 0
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		for _, cut := range catalog.Cuts {
			if cut.Unsupported {
				return ErrRecoveryHistoryIncomplete
			}
			if len(cut.GroupID) == 0 && cut.MLSSeq == 0 && len(cut.Text) == 0 {
				continue
			}
			state, err := readConv(tx, cut.ID)
			if err != nil || !bytes.Equal(state.GroupID, cut.GroupID) || !state.Confirmed || state.Seq < cut.MLSSeq {
				return ErrRecoveryHistoryIncomplete
			}
			textDigest := sha256.New()
			for _, seq := range cut.Text {
				receipt, err := tx.Get(Namespace, appliedEventKey(cut.ID, state.GroupID, seq))
				if err != nil || len(receipt) != sha256.Size {
					return ErrRecoveryHistoryIncomplete
				}
				textDigest.Write(receipt)
				raw, err := s.getSecret(ctx, tx, msgKey(cut.ID, seq))
				if err != nil {
					return ErrRecoveryHistoryIncomplete
				}
				var m Message
				err = json.Unmarshal(raw, &m)
				clear(raw)
				if err != nil || m.Seq != seq || m.Deleted || m.Binding.Version != 0 {
					clear(m.Text)
					return ErrRecoveryHistoryIncomplete
				}
				view := m.View()
				clear(m.Text)
				if view.Status != "" || view.Text == "" || !utf8.ValidString(view.Text) {
					return ErrRecoveryHistoryIncomplete
				}
				sender, _, ok := ParseIdentity([]byte(m.Sender))
				if !ok {
					return ErrRecoveryHistoryIncomplete
				}
				totalBytes += len(cut.ID) + len(view.Text) + len(sender)
				if totalBytes > HistoryBackupLimit {
					return ErrHistoryBackupTooLarge
				}
				out = append(out, RecoveryText{Conversation: cut.ID, Seq: seq, Sender: sender, Text: view.Text})
			}
			if !bytes.Equal(cut.TextDigest[:], textDigest.Sum(nil)) {
				return ErrRecoveryHistoryIncomplete
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
