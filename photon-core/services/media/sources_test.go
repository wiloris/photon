package media_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"github.com/wiloris/photon/photon-core/adapters/mediafs"
	"os"
	"path/filepath"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/media"
)

func sourceRequest(id string, n int) media.PrepareRequest {
	return media.PrepareRequest{ID: id, Name: "private.txt", MIME: "text/plain", Size: uint64(n)}
}
func TestManagedSourceCommitRetryQuota(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	limits := media.LocalLimits{Bytes: 70000, Sources: 1, Records: 10}
	g, err := p.CreateSource(ctx, sourceRequest("source1", 3), limits)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.CreateSource(ctx, sourceRequest("source2", 3), limits); !errors.Is(err, media.ErrQuota) {
		t.Fatal(err)
	}
	if err = os.WriteFile(g.Path, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	retry, err := p.CreateSource(ctx, sourceRequest("source1", 3), limits)
	if err != nil || retry.Path != g.Path {
		t.Fatal("create retry", err)
	}
	b, err := os.ReadFile(g.Path)
	if err != nil || string(b) != "abc" {
		t.Fatal("create truncated data")
	}
	snapshot, err := p.CommitSource(ctx, "source1")
	if err != nil || snapshot.State != "sealed" || snapshot.CipherSize == 0 {
		t.Fatal("commit", err)
	}
	if _, err = os.Stat(g.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("plaintext retained")
	}
	r, err := p.Lookup(ctx, "source1")
	if err != nil {
		t.Fatal(err)
	}
	again, err := p.CommitSource(ctx, "source1")
	if err != nil || again != snapshot {
		t.Fatal("commit retry", err)
	}
	r2, err := p.Lookup(ctx, "source1")
	if err != nil || r.Object != r2.Object || !bytes.Equal(r.Descriptor.Key, r2.Descriptor.Key) {
		t.Fatal("re-sealed")
	}
	if _, err = p.CancelSource(ctx, "source1"); !errors.Is(err, media.ErrSourceState) {
		t.Fatal("cancel deleted sealed object")
	}
	if _, err = p.CreateSource(ctx, sourceRequest("source2", 3), limits); !errors.Is(err, media.ErrQuota) {
		t.Fatal("sealed bytes not charged")
	}
}

func TestManagedSourceRestartCancelsOnlyIncomplete(t *testing.T) {
	st, objects, db, dir := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	limits := media.DefaultLocalLimits()
	pending, err := p.CreateSource(ctx, sourceRequest("pending", 9), limits)
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(pending.Path, []byte("partial"), 0600)
	ready, err := p.CreateSource(ctx, sourceRequest("ready", 3), limits)
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(ready.Path, []byte("abc"), 0600)
	// Simulate crash after prepared DB commit, before source receipt/cleanup.
	var revision string
	revision = filepath.Base(ready.Path)[4:]
	req := sourceRequest("ready", 3)
	req.SourceRevision = revision
	prepared, err := p.Prepare(ctx, req, bytes.NewBufferString("abc"))
	if err != nil {
		t.Fatal(err)
	}
	orphan, err := objects.Create(ctx)
	if err != nil {
		t.Fatal(err)
	}
	orphan.Write([]byte("orphan"))
	orphanID, err := orphan.Commit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	p.Close()
	st.Close(ctx)
	nextDB := openDB(t, db)
	defer nextDB.Close(ctx)
	// A process restart also recreates the object store: live draft guards
	// from the crashed process must not survive and hide abandoned objects.
	if err := objects.Close(); err != nil {
		t.Fatal(err)
	}
	nextObjects, err := mediafs.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer nextObjects.Close()
	next := service(t, nextDB, nextObjects, stateKey, "alice")
	if err = next.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(pending.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("pending plaintext survived")
	}
	if _, err = os.Stat(ready.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("sealed plaintext survived")
	}
	if _, err = os.Stat(filepath.Join(dir, orphanID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphan survived")
	}
	status, err := next.SourceStatus(ctx, "pending")
	if err != nil || status.State != "cancelled" {
		t.Fatal(status, err)
	}
	status, err = next.SourceStatus(ctx, "ready")
	if err != nil || status.State != "sealed" {
		t.Fatal(status, err)
	}
	stored, err := next.Lookup(ctx, "ready")
	if err != nil || stored.Object != prepared.Object {
		t.Fatal("ready lost", err)
	}
	f, err := next.OpenCiphertext(ctx, "ready")
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
}

func TestManagedCancelReleasesReservationButKeepsReceipt(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	limits := media.LocalLimits{Bytes: 70000, Sources: 1, Records: 2}
	g, err := p.CreateSource(ctx, sourceRequest("one", 3), limits)
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(g.Path, []byte("ab"), 0600)
	if _, err = p.CommitSource(ctx, "one"); !errors.Is(err, media.ErrSourceSize) {
		t.Fatal(err)
	}
	if _, err = p.CancelSource(ctx, "one"); err != nil {
		t.Fatal(err)
	}
	if _, err = p.CancelSource(ctx, "one"); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(g.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("cancel left plaintext")
	}
	retry, err := p.CreateSource(ctx, sourceRequest("one", 3), limits)
	if err != nil || retry.State != "cancelled" || retry.Path != "" {
		t.Fatal("resurrected source", err)
	}
	if _, err = p.CreateSource(ctx, sourceRequest("two", 3), limits); err != nil {
		t.Fatal(err)
	}
	if _, err = p.CancelSource(ctx, "two"); err != nil {
		t.Fatal(err)
	}
	if _, err = p.CreateSource(ctx, sourceRequest("three", 3), limits); !errors.Is(err, media.ErrQuota) {
		t.Fatal("unbounded receipts")
	}
}

func TestManagedInvalidationStopsSources(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	if _, err := p.CreateSource(ctx, sourceRequest("one", 3), media.DefaultLocalLimits()); err != nil {
		t.Fatal(err)
	}
	if err := st.Update(ctx, func(tx ports.WriteTx) error { return media.InvalidateLocal(tx, "alice") }); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CommitSource(ctx, "one"); !errors.Is(err, media.ErrLocalDisabled) {
		t.Fatal(err)
	}
	if err := objects.ClearTransient(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// A derived index is not deletion authority. Runtime collection must retain
// authenticated prepared objects even before startup has repaired their index.
func TestManagedCollectionPreservesObjectWithMissingIndex(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	g, err := p.CreateSource(ctx, sourceRequest("one", 3), media.DefaultLocalLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(g.Path, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = p.CommitSource(ctx, "one"); err != nil {
		t.Fatal(err)
	}
	r, err := p.Lookup(ctx, "one")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("alice"))
	key := []byte(hex.EncodeToString(sum[:]) + "/object/" + r.Object)
	if err = st.Update(ctx, func(tx ports.WriteTx) error { return tx.Delete(media.Namespace, key) }); err != nil {
		t.Fatal(err)
	}
	if _, err = p.CreateSource(ctx, sourceRequest("two", 3), media.DefaultLocalLimits()); err != nil {
		t.Fatal(err)
	}
	f, err := p.OpenCiphertext(ctx, "one")
	if err != nil {
		t.Fatal("collection deleted indexed object's live bytes", err)
	}
	f.Close()
}
