package mediafs

import (
	"context"
	"errors"
	"github.com/wiloris/photon/photon-core/services/media"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func testStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "private")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, dir
}
func TestPublishNoReplaceAndAbort(t *testing.T) {
	s, dir := testStore(t)
	ctx := context.Background()
	candidate, err := s.Create(ctx)
	if err != nil {
		t.Fatal(err)
	}
	d := candidate.(*draft)
	if _, err = d.Write([]byte("ciphertext")); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Open(ctx, d.ref); err == nil {
		t.Fatal("temporary object visible")
	}
	// Simulate a collision: publishing may never replace these accepted bytes.
	if err = os.WriteFile(filepath.Join(dir, d.ref), []byte("accepted"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Commit(ctx); err == nil {
		t.Fatal("replaced object")
	}
	if err = d.Abort(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, d.ref))
	if err != nil || string(b) != "accepted" {
		t.Fatal("accepted object damaged")
	}
	candidate, err = s.Create(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = candidate.Write([]byte("next")); err != nil {
		t.Fatal(err)
	}
	ref, err := candidate.Commit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = candidate.Abort(); err != nil {
		t.Fatal(err)
	}
	r, err := s.Open(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	b, err = io.ReadAll(r)
	if err != nil || string(b) != "next" || r.Size() != 4 {
		t.Fatal("bad committed object")
	}
	if _, err = candidate.Write([]byte("overwrite")); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err = s.Remove(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if err = s.Remove(ctx, ref); err != nil {
		t.Fatal(err)
	}
}
func TestRejectReferencesSymlinksAndCancelledDraft(t *testing.T) {
	s, dir := testStore(t)
	ctx := context.Background()
	for _, bad := range []string{"../outside", "/tmp/file", "", "0000000000000000000000000000000X"} {
		if _, err := s.Open(ctx, bad); !errors.Is(err, ErrReference) {
			t.Fatal(err)
		}
		if err := s.Remove(ctx, bad); !errors.Is(err, ErrReference) {
			t.Fatal(err)
		}
	}
	ref := "00000000000000000000000000000000"
	if err := os.Symlink("../outside", filepath.Join(dir, ref)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Open(ctx, ref); err == nil {
		t.Fatal("followed symlink")
	}
	candidate, err := s.Create(ctx)
	if err != nil {
		t.Fatal(err)
	}
	candidate.Write([]byte("partial"))
	c, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = candidate.Commit(c); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err = candidate.Abort(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatal("temporary draft leaked")
	}
}

func TestMaintenanceProtectsDraftThroughMetadataWindow(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	d, err := s.Create(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Abort()
	if _, err = d.Write([]byte("ciphertext")); err != nil {
		t.Fatal(err)
	}
	seen := 0
	if err := s.Walk(ctx, func(e media.LocalEntry) error {
		seen++
		if e.Kind != "draft" || !e.Active {
			t.Fatal("live draft not marked")
		}
		return s.RemoveEntry(ctx, e)
	}); err != nil {
		t.Fatal(err)
	}
	if seen != 1 {
		t.Fatal("draft missing from traversal")
	}
	ref, err := d.Commit(ctx)
	if err != nil {
		t.Fatal("GC removed active draft", err)
	}
	var snapshot media.LocalEntry
	if err := s.Walk(ctx, func(e media.LocalEntry) error {
		if e.Kind != "object" || !e.Active {
			t.Fatal("published candidate lost protection")
		}
		snapshot = e
		return s.RemoveEntry(ctx, e)
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.Abort(); err != nil {
		t.Fatal(err)
	}
	// A collector that saw the candidate before metadata commit cannot remove
	// it after the owner finishes and releases its in-memory registration.
	if err := s.RemoveEntry(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	r, err := s.Open(ctx, ref)
	if err != nil {
		t.Fatal("stale GC snapshot removed candidate", err)
	}
	r.Close()
	if err := s.Walk(ctx, func(e media.LocalEntry) error {
		if e.Active {
			t.Fatal("Abort leaked protection")
		}
		return s.RemoveEntry(ctx, e)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Open(ctx, ref); err == nil {
		t.Fatal("released orphan survived GC")
	}
}
