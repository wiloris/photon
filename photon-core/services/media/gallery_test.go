package media_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/media"
)

func gallerySource(revision, generation uint64, n int, deleted uint64) media.GallerySource {
	return func(_ context.Context, _ ports.ReadTx, after uint64, limit int) (media.GalleryBatch, error) {
		b := media.GalleryBatch{Revision: revision, Generation: generation}
		if limit == 0 {
			return b, nil
		}
		for seq := after + 1; seq <= uint64(n) && seq <= after+uint64(limit); seq++ {
			b.After = seq
			if seq == deleted {
				continue
			}
			for i := 0; i < 2; i++ {
				b.Entries = append(b.Entries, media.GalleryEntry{Seq: seq, Ordinal: i, ID: fmt.Sprint(i), Name: "PRIVATE-gallery-name", Category: "document", MIME: "text/plain", MediaIDs: []string{"opaque"}})
			}
		}
		b.More = b.After < uint64(n)
		return b, nil
	}
}
func TestGalleryRestartPaginationScopeAndDeletion(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	source := gallerySource(1, 0, 150, 0)
	page, err := p.GalleryPage(ctx, "conv", "", 3, source)
	if err != nil || len(page.Entries) != 3 || !page.Indexing || page.Next == "" || page.HistoryScope != "local_device" {
		t.Fatal("first page", err)
	}
	if page.Entries[0].Seq != 1 || page.Entries[1].Ordinal != 1 || page.Entries[2].Seq != 2 {
		t.Fatal("attachment order")
	}
	cursor := page.Next
	p.Close()
	p = service(t, st, objects, stateKey, "alice")
	page, err = p.GalleryPage(ctx, "conv", cursor, 100, source)
	if err != nil || page.Indexing || len(page.Entries) != 100 || page.Entries[0].Seq != 2 || page.Entries[0].Ordinal != 1 {
		t.Fatal("restart/checkpoint", err)
	}
	total := 103
	for page.Next != "" {
		page, err = p.GalleryPage(ctx, "conv", page.Next, 100, source)
		if err != nil {
			t.Fatal(err)
		}
		total += len(page.Entries)
	}
	if total != 300 {
		t.Fatal("lost or duplicated entries", total)
	}
	if _, err = p.GalleryPage(ctx, "other", cursor, 10, source); !errors.Is(err, media.ErrGalleryCursor) {
		t.Fatal("cross conversation", err)
	}
	bob := service(t, st, objects, stateKey, "bob")
	if _, err = bob.GalleryPage(ctx, "conv", cursor, 10, source); !errors.Is(err, media.ErrGalleryCursor) {
		t.Fatal("cross account", err)
	}
	if _, err = p.GalleryPage(ctx, "conv", cursor+"!", 10, source); !errors.Is(err, media.ErrGalleryCursor) {
		t.Fatal("tamper", err)
	}
	source = gallerySource(2, 1, 150, 1)
	if _, err = p.GalleryPage(ctx, "conv", cursor, 10, source); !errors.Is(err, media.ErrGalleryCursor) {
		t.Fatal("stale revision", err)
	}
	for attempt := 0; attempt < 10; attempt++ {
		page, err = p.GalleryPage(ctx, "conv", "", 100, source)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range page.Entries {
			if e.Seq == 1 {
				t.Fatal("deleted message resurrected")
			}
		}
		if !page.Indexing {
			break
		}
		if attempt == 9 {
			t.Fatal("rebuild never completes")
		}
	}
	if len(page.Entries) == 0 || page.Entries[0].Seq != 2 {
		t.Fatal("rebuild incomplete")
	}
	if err := st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEach(media.Namespace, func(k, v []byte) error {
			if bytes.Contains(v, []byte("PRIVATE-gallery-name")) {
				t.Fatal("plaintext gallery metadata")
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
}

type failGalleryStorage struct {
	ports.Storage
	fail    bool
	unknown bool
}
type failGalleryTx struct{ ports.WriteTx }

var errGalleryFault = errors.New("gallery checkpoint failure")

func (s *failGalleryStorage) Update(ctx context.Context, fn func(ports.WriteTx) error) error {
	err := s.Storage.Update(ctx, func(tx ports.WriteTx) error {
		if s.fail {
			return fn(failGalleryTx{tx})
		}
		return fn(tx)
	})
	if err == nil && s.unknown {
		return errGalleryFault
	}
	return err
}
func (tx failGalleryTx) Put(ns string, k, v []byte) error {
	if strings.HasSuffix(string(k), "/checkpoint") {
		return errGalleryFault
	}
	return tx.WriteTx.Put(ns, k, v)
}
func TestGalleryAtomicCheckpointUnknownCommitAndAppend(t *testing.T) {
	st, objects, _, _ := setup(t)
	fault := &failGalleryStorage{Storage: st}
	p := service(t, fault, objects, stateKey, "alice")
	fault.fail = true
	if _, err := p.GalleryPage(ctx, "conv", "", 10, gallerySource(1, 0, 2, 0)); !errors.Is(err, errGalleryFault) {
		t.Fatal(err)
	}
	count := 0
	st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEach(media.Namespace, func(k, _ []byte) error {
			if strings.Contains(string(k), "/gallery/") {
				count++
			}
			return nil
		})
	})
	if count != 0 {
		t.Fatal("rows committed without checkpoint")
	}
	fault.fail = false
	fault.unknown = true
	if _, err := p.GalleryPage(ctx, "conv", "", 10, gallerySource(1, 0, 2, 0)); !errors.Is(err, errGalleryFault) {
		t.Fatal(err)
	}
	fault.unknown = false
	page, err := p.GalleryPage(ctx, "conv", "", 10, gallerySource(1, 0, 2, 0))
	if err != nil || len(page.Entries) != 4 {
		t.Fatal("unknown commit retry", err)
	}
	src := gallerySource(2, 0, 3, 0)
	appendOnly := func(ctx context.Context, tx ports.ReadTx, after uint64, limit int) (media.GalleryBatch, error) {
		if limit > 0 && after != 2 {
			t.Fatalf("append rescanned old messages: %d", after)
		}
		return src(ctx, tx, after, limit)
	}
	page, err = p.GalleryPage(ctx, "conv", "", 10, appendOnly)
	if err != nil || len(page.Entries) != 6 {
		t.Fatal("append projection", err)
	}
	var keys [][]byte
	st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEach(media.Namespace, func(k, _ []byte) error {
			if strings.Contains(string(k), "/gallery/") {
				keys = append(keys, append([]byte(nil), k...))
			}
			return nil
		})
	})
	st.Update(ctx, func(tx ports.WriteTx) error {
		for _, k := range keys {
			if err := tx.Delete(media.Namespace, k); err != nil {
				return err
			}
		}
		return nil
	})
	page, err = p.GalleryPage(ctx, "conv", "", 10, src)
	if err != nil || len(page.Entries) != 6 {
		t.Fatal("rebuild from scratch", err)
	}
}
