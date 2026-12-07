package e2ee

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// HistoryBackupLimit keeps a snapshot within the application's backup budget.
const HistoryBackupLimit = 1 << 20
const maxHistoryBackupMessages = 20_000

var ErrHistoryBackupTooLarge = errors.New("e2ee: history snapshot exceeds its backup limit")
var ErrHistoryBackupEmpty = errors.New("e2ee: no readable messages to back up")

type historyBackupMessage struct {
	Conversation string `json:"conversation_id"`
	Seq          uint64 `json:"mls_seq"`
	Sender       string `json:"photon_id"`
	Text         string `json:"text"`
	Attachments  int    `json:"attachment_count,omitempty"`
}

// ExportHistory returns a consistent snapshot of readable messages on this device.
// Device keys, ratchets, pending sends, and media descriptors never enter the snapshot.
func (s *Service) ExportHistory(ctx context.Context) (json.RawMessage, error) {
	if s.dev == nil || s.dev.Account == "" {
		return nil, errors.New("e2ee: history snapshot requires an account")
	}
	header, err := json.Marshal(struct {
		Version   int    `json:"version"`
		Account   string `json:"photon_id"`
		CreatedAt int64  `json:"created_at_ms"`
	}{1, s.dev.Account, time.Now().UnixMilli()})
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	out.Write(header[:len(header)-1])
	out.WriteString(`,"messages":[`)
	count := 0
	err = s.st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEachPrefix(Namespace, []byte(msgPrefix), func(k, _ []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			conv, _, ok := strings.Cut(strings.TrimPrefix(string(k), msgPrefix), "/")
			if !ok || !ValidPublicationIdentity(conv, "archive") {
				return errors.New("e2ee: invalid stored conversation identifier")
			}
			raw, err := s.getSecret(ctx, tx, string(k))
			if err != nil {
				return err
			}
			var message Message
			err = json.Unmarshal(raw, &message)
			clear(raw)
			if err != nil || message.Seq == 0 || string(k) != msgKey(conv, message.Seq) {
				return errors.New("e2ee: invalid stored message")
			}
			view := message.View()
			clear(message.Text)
			if (view.Status != "" && view.Status != "available") || (view.Text == "" && len(view.Attachments) == 0) {
				return nil
			}
			sender, _, ok := ParseIdentity([]byte(message.Sender))
			if !ok {
				return errors.New("e2ee: invalid stored sender")
			}
			projected, err := json.Marshal(historyBackupMessage{conv, message.Seq, sender, view.Text, len(view.Attachments)})
			if err != nil {
				return err
			}
			defer clear(projected)
			if out.Len()+len(projected)+3 > HistoryBackupLimit || count >= maxHistoryBackupMessages {
				return ErrHistoryBackupTooLarge
			}
			if count != 0 {
				out.WriteByte(',')
			}
			out.Write(projected)
			count++
			return nil
		})
	})
	if err != nil {
		clear(out.Bytes())
		return nil, err
	}
	if count == 0 {
		return nil, ErrHistoryBackupEmpty
	}
	out.WriteString("]}")
	return out.Bytes(), nil
}
