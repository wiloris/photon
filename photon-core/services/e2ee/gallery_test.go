package e2ee

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
	"github.com/wiloris/photon/photon-core/services/media"
)

func TestGallerySourceBindingDeletionRevisionAndRollback(t *testing.T) {
	ctx := context.Background()
	s, st := newTestService(t, &writingEngine{})
	if _, err := s.CreateGroup(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	desc, err := attach.Seal(ctx, aesgcm.New(), bytes.NewReader([]byte("secret")), &bytes.Buffer{}, attach.ChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	app := media.Application{Major: 1, Attachments: []media.ApplicationAttachment{{ID: "asset", Category: "document", Name: "secret.txt", MIME: "text/plain", Representations: []media.ApplicationRepresentation{{Role: "original", MediaID: "opaque", Profile: attach.AES256GCMProfile, Descriptor: desc}}}}}
	raw, err := media.EncodeApplication(app, media.DefaultMaxCipherBytes)
	if err != nil {
		t.Fatal(err)
	}
	write := func(m Message) {
		t.Helper()
		if err := st.Update(ctx, func(tx ports.WriteTx) error { return s.putMessage(ctx, tx, "c", m) }); err != nil {
			t.Fatal(err)
		}
	}
	good := Message{Seq: 1, Text: raw, Binding: BindingContext{Version: 1, IntentID: "intent", MediaIDs: app.MediaIDs()}}
	write(good)
	bad := good
	bad.Seq = 2
	bad.Binding.MediaIDs = []string{"substituted"}
	write(bad)
	write(Message{Seq: 3, Text: []byte("legacy text")})
	write(Message{Seq: 4, Text: []byte(media.ApplicationMagic + "garbage")})
	read := func(after uint64, limit int) media.GalleryBatch {
		t.Helper()
		var b media.GalleryBatch
		if err := st.View(ctx, func(tx ports.ReadTx) error {
			var err error
			b, err = s.GallerySource("c")(ctx, tx, after, limit)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return b
	}
	b := read(0, 2)
	if len(b.Entries) != 1 || b.Entries[0].Seq != 1 || b.After != 2 || !b.More || b.Revision != 4 || b.Generation != 0 {
		t.Fatal("untrusted content or bad checkpoint")
	}
	tail := read(2, 2)
	if len(tail.Entries) != 0 || tail.After != 4 || tail.More {
		t.Fatal("invalid content blocked projection")
	}
	write(good)
	if read(0, 0).Revision != 4 {
		t.Fatal("idempotent write advanced revision")
	}
	// Updating the revision and message must roll back together.
	s.st = rejectMessageStorage{st}
	err = s.st.Update(ctx, func(tx ports.WriteTx) error { good.Deleted = true; return s.putMessage(ctx, tx, "c", good) })
	if !errors.Is(err, errTombstoneWrite) {
		t.Fatal(err)
	}
	s.st = st
	if read(0, 0).Revision != 4 || len(read(0, 10).Entries) != 1 {
		t.Fatal("failed write invalidated projection")
	}
	write(good)
	b = read(0, 10)
	if len(b.Entries) != 0 || b.Generation != 1 || b.Revision != 5 {
		t.Fatal("tombstone did not invalidate gallery")
	}
	// A non-monotonic newly materialized record also requires rebuild.
	write(Message{Seq: 7, Text: []byte("text")})
	write(Message{Seq: 6, Text: raw, Binding: good.Binding})
	if read(0, 0).Generation != 2 {
		t.Fatal("late historical insertion missed")
	}
}

func TestGalleryRevisionUpgradeDetectsLateInsertion(t *testing.T) {
	ctx := context.Background()
	s, st := newTestService(t, &writingEngine{})
	if _, err := s.CreateGroup(ctx, "legacy"); err != nil {
		t.Fatal(err)
	}
	if err := st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, "legacy")
		if err != nil {
			return err
		}
		c.Seq = 100
		return writeConv(tx, "legacy", c)
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Update(ctx, func(tx ports.WriteTx) error {
		return s.putMessage(ctx, tx, "legacy", Message{Seq: 50, Text: []byte("late")})
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.View(ctx, func(tx ports.ReadTx) error {
		r, err := s.messageRevision(ctx, tx, "legacy")
		if err == nil && (r.Generation != 1 || r.High != 100) {
			t.Fatal("legacy checkpoint not invalidated")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
