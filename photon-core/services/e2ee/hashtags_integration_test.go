package e2ee

import (
	"context"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	bboltadapter "github.com/wiloris/photon/photon-core/adapters/bbolt"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/hashtags"
)

// Сквозной путь приватного индекса на одном Storage: настоящие записи сообщений E2EE (putMessage с ревизией) →
// TextSource → hashtags.Store. Надгробие и сброс состояния E2EE не оставляют в выдаче удалённого.
func TestHashtagsOverE2EEMessages(t *testing.T) {
	ctx := context.Background()
	st, err := bboltadapter.New(filepath.Join(t.TempDir(), "s.db"), []bboltadapter.Migration{{Version: 1, Up: func(tx *bolt.Tx) error {
		for _, ns := range []string{Namespace, hashtags.Namespace} {
			if _, err := tx.CreateBucketIfNotExists([]byte(ns)); err != nil {
				return err
			}
		}
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close(ctx)
	if err := st.Migrate(ctx, 1); err != nil {
		t.Fatal(err)
	}
	key, _ := aesgcm.New().GenerateKey(ctx)
	svc, err := New(ctx, Config{Storage: st, Crypto: aesgcm.New(), Key: key, Engine: &writingEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateGroup(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	write := func(m Message) {
		t.Helper()
		if err := st.Update(ctx, func(tx ports.WriteTx) error { return svc.putMessage(ctx, tx, "c", m) }); err != nil {
			t.Fatal(err)
		}
	}
	text := svc.TextSource("c")
	src := func(ctx context.Context, tx ports.ReadTx, after uint64, limit int) (hashtags.Batch, error) {
		b, err := text(ctx, tx, after, limit)
		out := hashtags.Batch{Revision: b.Revision, Generation: b.Generation, After: b.After, More: b.More}
		for _, it := range b.Items {
			out.Messages = append(out.Messages, hashtags.Message{Seq: it.Seq, Text: it.Text})
		}
		return out, err
	}
	write(Message{Seq: 1, Text: []byte("встреча #Проект")})
	write(Message{Seq: 2, Text: []byte("#проект #Срочно")})
	write(Message{Seq: 3, Text: []byte(noTagsText)})

	hs, err := hashtags.New(ctx, st, aesgcm.New(), key, "100000001")
	if err != nil {
		t.Fatal(err)
	}
	defer hs.Close()
	search := func() []uint64 {
		t.Helper()
		for i := 0; i < 20; i++ {
			p, err := hs.Search(ctx, "c", "#ПРОЕКТ", "", 10, src)
			if err != nil {
				t.Fatal(err)
			}
			if !p.Indexing {
				var out []uint64
				for _, e := range p.Entries {
					out = append(out, e.Seq)
				}
				return out
			}
		}
		t.Fatal("indexing did not finish")
		return nil
	}
	if got := search(); len(got) != 2 || got[0] != 2 || got[1] != 1 {
		t.Fatalf("search %v", got)
	}
	write(Message{Seq: 2, Deleted: true}) // надгробие → новое поколение
	if got := search(); len(got) != 1 || got[0] != 1 {
		t.Fatalf("after tombstone %v", got)
	}
	r, err := hs.Stats(ctx, "срочно", "", nil)
	if err != nil || r.Count != 0 {
		t.Fatalf("deleted tag still counted: %+v %v", r, err)
	}
}

// noTagsText — сообщение без тегов, но с решётками, которые тегами не являются.
const noTagsText = "C# и &#35; и #2024"
