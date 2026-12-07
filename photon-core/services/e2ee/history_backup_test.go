package e2ee

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
)

func TestHistoryBackupOnlyExportsReadableMessages(t *testing.T) {
	ctx := context.Background()
	s, st := newTestService(t, &writingEngine{})
	if _, err := s.CreateGroup(ctx, "conversation"); err != nil {
		t.Fatal(err)
	}
	s.dev = &Device{Account: "100000001", ID: "private-device"}
	if _, err := s.ExportHistory(ctx); !errors.Is(err, ErrHistoryBackupEmpty) {
		t.Fatal(err)
	}
	sender := string(Identity("100000002", "private-sender-device"))
	err := st.Update(ctx, func(tx ports.WriteTx) error {
		for _, message := range []Message{
			{Seq: 1, Sender: sender, Text: []byte("old text"), Request: []byte("private-request")},
			{Seq: 2, Deleted: true, Sender: sender, Text: []byte("deleted text")},
			{Seq: 3, Sender: sender, Text: []byte("bad binding"), Binding: BindingContext{Version: 1}},
			{Seq: 4, Sender: sender, Text: []byte("next text")},
		} {
			if err := s.putMessage(ctx, tx, "conversation", message); err != nil {
				return err
			}
		}
		return s.putSecret(ctx, tx, sendKey("conversation", "unsent"), []byte("unsent text"))
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := s.ExportHistory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"private-device", "private-sender-device", "deleted text", "unsent text", "bad binding", "private-request"} {
		if bytes.Contains(data, []byte(secret)) {
			t.Fatal("snapshot includes excluded data")
		}
	}
	var snapshot struct {
		Account  string                 `json:"photon_id"`
		Messages []historyBackupMessage `json:"messages"`
	}
	if err := json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Account != "100000001" || len(snapshot.Messages) != 2 || snapshot.Messages[0].Text != "old text" ||
		snapshot.Messages[1].Seq != 4 || snapshot.Messages[1].Sender != "100000002" {
		t.Fatal("snapshot lost order, owner or text")
	}
	if err := st.Update(ctx, func(tx ports.WriteTx) error {
		return s.putMessage(ctx, tx, "conversation", Message{Seq: 5, Sender: sender, Text: []byte(strings.Repeat("x", HistoryBackupLimit))})
	}); err != nil {
		t.Fatal(err)
	}
	if data, err := s.ExportHistory(ctx); data != nil || !errors.Is(err, ErrHistoryBackupTooLarge) {
		t.Fatal("oversized history should not produce a partial snapshot", err)
	}
}
