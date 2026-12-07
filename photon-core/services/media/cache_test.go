package media_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/media"
)

func TestCacheVerifiedRecoveryPinEviction(t *testing.T) {
	st, objects, db, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	prepared, err := p.Prepare(ctx, request(6), bytes.NewBufferString("secret"))
	if err != nil {
		t.Fatal(err)
	}
	ct := ciphertext(t, p)
	calls := 0
	fetch := func(w io.Writer) error { calls++; _, err := w.Write(ct); return err }
	size := prepared.Descriptor.CipherSize
	if err := p.CacheCiphertext(ctx, "cache1", prepared.Descriptor, size, fetch); err != nil {
		t.Fatal(err)
	}
	if err := p.PinCached(ctx, "cache1", true); err != nil {
		t.Fatal(err)
	}
	if err := p.CacheCiphertext(ctx, "cache2", prepared.Descriptor, size, fetch); !errors.Is(err, media.ErrQuota) {
		t.Fatalf("pinned budget: %v", err)
	}
	p.Close()
	st.Close(ctx)
	st = openDB(t, db)
	defer st.Close(ctx)
	p = service(t, st, objects, stateKey, "alice")
	if err := p.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.CacheCiphertext(ctx, "cache1", prepared.Descriptor, size, fetch); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatal("cache hit downloaded again")
	}
	var plain bytes.Buffer
	if err := p.ExportCached(ctx, "cache1", prepared.Descriptor, &plain); err != nil || plain.String() != "secret" {
		t.Fatalf("export: %v", err)
	}
	// A changed authenticated descriptor never reuses this cache identity.
	wrong := prepared.Descriptor
	wrong.Key = bytes.Repeat([]byte{1}, 32)
	plain.Reset()
	if err := p.ExportCached(ctx, "cache1", wrong, &plain); err == nil || plain.Len() != 0 {
		t.Fatal("descriptor mismatch exposed bytes")
	}
	if err := p.PinCached(ctx, "cache1", false); err != nil {
		t.Fatal(err)
	}
	if err := p.CacheCiphertext(ctx, "cache2", prepared.Descriptor, size, fetch); err != nil {
		t.Fatal(err)
	}
	if err := p.ExportCached(ctx, "cache1", prepared.Descriptor, &plain); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("not evicted: %v", err)
	}
	if err := p.EvictCached(ctx, "cache2"); err != nil {
		t.Fatal(err)
	}
	if err := p.EvictCached(ctx, "cache2"); err != nil {
		t.Fatal(err)
	}
	if err := p.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ct, ciphertext(t, p)) {
		t.Fatal("cache eviction damaged upload spool")
	}
}
func TestCacheRejectsUnauthenticatedAndOversizeBytes(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	prepared, err := p.Prepare(ctx, request(6), bytes.NewBufferString("secret"))
	if err != nil {
		t.Fatal(err)
	}
	ct := ciphertext(t, p)
	for _, kind := range []string{"tampered", "short", "long"} {
		t.Run(kind, func(t *testing.T) {
			bad := append([]byte(nil), ct...)
			switch kind {
			case "tampered":
				bad[len(bad)-1] ^= 1
			case "short":
				bad = bad[:len(bad)-1]
			case "long":
				bad = append(bad, 0)
			}
			err := p.CacheCiphertext(ctx, kind, prepared.Descriptor, media.DefaultCacheBytes, func(w io.Writer) error { _, e := w.Write(bad); return e })
			if err == nil {
				t.Fatal("invalid ciphertext accepted")
			}
			var plain bytes.Buffer
			if err := p.ExportCached(ctx, kind, prepared.Descriptor, &plain); !errors.Is(err, ports.ErrNotFound) || plain.Len() != 0 {
				t.Fatal("invalid cache published")
			}
		})
	}
}

func TestCacheMetadataUnknownCommitRecovery(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(map[bool]string{false: "rollback", true: "lost-ack"}[after], func(t *testing.T) {
			st, objects, _, _ := setup(t)
			armed := false
			p := service(t, failStorage{st, after, &armed}, objects, stateKey, "alice")
			r, err := p.Prepare(ctx, request(6), bytes.NewBufferString("secret"))
			if err != nil {
				t.Fatal(err)
			}
			ct := ciphertext(t, p)
			armed = true
			err = p.CacheCiphertext(ctx, "candidate", r.Descriptor, media.DefaultCacheBytes, func(w io.Writer) error { _, e := w.Write(ct); return e })
			if !errors.Is(err, errCrash) {
				t.Fatalf("missing injected failure: %v", err)
			}
			armed = false
			if err := p.Recover(ctx); err != nil {
				t.Fatal(err)
			}
			var plain bytes.Buffer
			err = p.ExportCached(ctx, "candidate", r.Descriptor, &plain)
			if after {
				if err != nil || plain.String() != "secret" {
					t.Fatalf("lost committed cache: %v", err)
				}
			} else if !errors.Is(err, ports.ErrNotFound) || plain.Len() != 0 {
				t.Fatalf("uncommitted cache survived: %v", err)
			}
			count := 0
			if err := objects.Walk(ctx, func(e media.LocalEntry) error {
				if e.Kind == "object" {
					count++
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			want := 1
			if after {
				want++
			}
			if count != want {
				t.Fatalf("orphan count %d, want %d", count, want)
			}
		})
	}
}
func TestCacheCorruptionExposesNoPlaintext(t *testing.T) {
	st, objects, _, dir := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	r, err := p.Prepare(ctx, request(6), bytes.NewBufferString("secret"))
	if err != nil {
		t.Fatal(err)
	}
	ct := ciphertext(t, p)
	if err := p.CacheCiphertext(ctx, "corruption", r.Descriptor, media.DefaultCacheBytes, func(w io.Writer) error { _, e := w.Write(ct); return e }); err != nil {
		t.Fatal(err)
	}
	if err := p.PinCached(ctx, "corruption", true); err != nil {
		t.Fatal(err)
	}
	if err := objects.Walk(ctx, func(e media.LocalEntry) error {
		if e.Kind != "object" || e.Ref == r.Object {
			return nil
		}
		f, err := os.OpenFile(filepath.Join(dir, e.Ref), os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		_, err = f.WriteAt([]byte{ct[len(ct)-1] ^ 1}, int64(len(ct)-1))
		closeErr := f.Close()
		if err != nil {
			return err
		}
		return closeErr
	}); err != nil {
		t.Fatal(err)
	}
	var plain bytes.Buffer
	if err := p.ExportCached(ctx, "corruption", r.Descriptor, &plain); !errors.Is(err, media.ErrLocalData) || plain.Len() != 0 {
		t.Fatal("corrupt cache exposed plaintext")
	}
	if err := p.CacheCiphertext(ctx, "corruption", r.Descriptor, media.DefaultCacheBytes, func(io.Writer) error { t.Fatal("pinned corrupted entry discarded"); return nil }); !errors.Is(err, media.ErrLocalData) {
		t.Fatal(err)
	}
}

func TestCacheSnapshotVerifiesBytesAndHidesSecrets(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	r, err := p.Prepare(ctx, request(6), bytes.NewBufferString("secret"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := p.CachedStatus(ctx, "status", r.Descriptor)
	if err != nil || snapshot.State != "missing" {
		t.Fatal(snapshot, err)
	}
	ct := ciphertext(t, p)
	if err := p.CacheCiphertext(ctx, "status", r.Descriptor, media.DefaultCacheBytes, func(w io.Writer) error { _, e := w.Write(ct); return e }); err != nil {
		t.Fatal(err)
	}
	if err := p.PinCached(ctx, "status", true); err != nil {
		t.Fatal(err)
	}
	snapshot, err = p.CachedStatus(ctx, "status", r.Descriptor)
	if err != nil || snapshot.State != "ready" || !snapshot.Pinned || snapshot.CipherBytes != r.Descriptor.CipherSize {
		t.Fatal(snapshot, err)
	}
	raw, _ := json.Marshal(snapshot)
	var fields map[string]any
	_ = json.Unmarshal(raw, &fields)
	if len(fields) != 3 {
		t.Fatalf("unexpected public fields: %s", raw)
	}
	if err := objects.Walk(ctx, func(e media.LocalEntry) error {
		if e.Kind == "object" && e.Ref != r.Object {
			return objects.Remove(ctx, e.Ref)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	snapshot, err = p.CachedStatus(ctx, "status", r.Descriptor)
	if err != nil || snapshot.State != "unavailable" || !snapshot.Pinned {
		t.Fatal("metadata treated as availability", snapshot, err)
	}
}
