package e2ee

import (
	"bytes"
	"context"
	"reflect"
	"testing"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
	"github.com/wiloris/photon/photon-core/services/media"
)

// Текст выдаётся только у проверенных сообщений: подменённая привязка, повреждённое приложение и надгробие —
// пустой текст на своём месте; ревизия и поколение — те же, что у галереи.
func TestTextSourceOnlyTrustedText(t *testing.T) {
	ctx := context.Background()
	s, st := newTestService(t, &writingEngine{})
	for _, c := range []string{"c", "b"} {
		if _, err := s.CreateGroup(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	desc, err := attach.Seal(ctx, aesgcm.New(), bytes.NewReader([]byte("x")), &bytes.Buffer{}, attach.ChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	app := media.Application{Major: 1, Text: "photo #Trip", Attachments: []media.ApplicationAttachment{{ID: "a", Category: "document", Name: "n", MIME: "text/plain",
		Representations: []media.ApplicationRepresentation{{Role: "original", MediaID: "m", Profile: attach.AES256GCMProfile, Descriptor: desc}}}}}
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
	good := Message{Seq: 1, Text: raw, Binding: BindingContext{Version: 1, IntentID: "i", MediaIDs: app.MediaIDs()}}
	write(good)
	bad := good
	bad.Seq, bad.Binding.MediaIDs = 2, []string{"substituted"}
	write(bad)
	write(Message{Seq: 3, Text: []byte("plain #tag")})
	write(Message{Seq: 4, Text: []byte(media.ApplicationMagic + "garbage #hidden")})
	write(Message{Seq: 5, Deleted: true})
	read := func(after uint64, limit int) TextBatch {
		t.Helper()
		var b TextBatch
		if err := st.View(ctx, func(tx ports.ReadTx) error {
			var err error
			b, err = s.TextSource("c")(ctx, tx, after, limit)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return b
	}
	b := read(0, 10)
	want := []TextItem{{1, "photo #Trip"}, {2, ""}, {3, "plain #tag"}, {4, ""}, {5, ""}}
	if !reflect.DeepEqual(b.Items, want) || b.After != 5 || b.More || b.Revision != 5 {
		t.Fatalf("%+v", b)
	}
	if p := read(1, 2); len(p.Items) != 2 || p.Items[0].Seq != 2 || !p.More || p.After != 3 {
		t.Fatalf("page: %+v", p)
	}
	write(Message{Seq: 3, Deleted: true})
	if h := read(0, 0); h.Generation != 1 || len(h.Items) != 0 {
		t.Fatalf("tombstone generation: %+v", h)
	}
	convs, err := s.Conversations(ctx)
	if err != nil || !reflect.DeepEqual(convs, []string{"b", "c"}) {
		t.Fatalf("conversations %v %v", convs, err)
	}
	if got := (TextItem{1, "secret"}).String(); bytes.Contains([]byte(got), []byte("secret")) {
		t.Fatal("TextItem leaks text through String")
	}
}
