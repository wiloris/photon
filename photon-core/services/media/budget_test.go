package media_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/wiloris/photon/photon-core/services/media"
)

func TestSharedBudgetHighLowWaterPreservesUploadAndPins(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	r, err := p.Prepare(ctx, request(3), bytes.NewBufferString("abc"))
	if err != nil {
		t.Fatal(err)
	}
	ct := ciphertext(t, p)
	unit := r.Descriptor.CipherSize
	if err := p.SetBudget(ctx, 6*unit); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("cache%d", i)
		if err := p.CacheCiphertext(ctx, id, r.Descriptor, 6*unit, func(w io.Writer) error { _, e := w.Write(ct); return e }); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.PinCached(ctx, "cache0", true); err != nil {
		t.Fatal(err)
	}
	limits := media.DefaultLocalLimits()
	limits.Bytes = 6 * unit
	if _, err := p.CreateSource(ctx, sourceRequest("new-source", 3), limits); err != nil {
		t.Fatal(err)
	}
	count := 0
	for i := 0; i < 5; i++ {
		s, err := p.CachedStatus(ctx, fmt.Sprintf("cache%d", i), r.Descriptor)
		if err != nil {
			t.Fatal(err)
		}
		if s.State == "ready" {
			count++
		}
		if i == 0 && (!s.Pinned || s.State != "ready") {
			t.Fatal("pin evicted")
		}
	}
	if count != 2 {
		t.Fatalf("low-water should retain 2 entries, got %d", count)
	}
	if !bytes.Equal(ct, ciphertext(t, p)) {
		t.Fatal("protected spool evicted")
	}
	// Repeating source admission must neither reserve twice nor evict more.
	if _, err := p.CreateSource(ctx, sourceRequest("new-source", 3), limits); err != nil {
		t.Fatal(err)
	}
}
func TestSharedBudgetPinnedRefusalAndStagingReservation(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	r, err := p.Prepare(ctx, request(3), bytes.NewBufferString("abc"))
	if err != nil {
		t.Fatal(err)
	}
	ct := ciphertext(t, p)
	unit := r.Descriptor.CipherSize
	if err := p.SetBudget(ctx, 2*unit); err != nil {
		t.Fatal(err)
	}
	if err := p.CacheCiphertext(ctx, "pinned", r.Descriptor, 2*unit, func(w io.Writer) error { _, e := w.Write(ct); return e }); err != nil {
		t.Fatal(err)
	}
	if err := p.PinCached(ctx, "pinned", true); err != nil {
		t.Fatal(err)
	}
	limits := media.DefaultLocalLimits()
	if _, err := p.CreateSource(ctx, sourceRequest("stage", 3), limits); !errors.Is(err, media.ErrQuota) {
		t.Fatal("pin did not prevent admission", err)
	}
	s, err := p.CachedStatus(ctx, "pinned", r.Descriptor)
	if err != nil || s.State != "ready" {
		t.Fatal("impossible admission deleted cache", err)
	}
	if err := p.EvictCached(ctx, "pinned"); err != nil {
		t.Fatal(err)
	}
	if err := p.SetBudget(ctx, 2*unit+3); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CreateSource(ctx, sourceRequest("stage", 3), limits); err != nil {
		t.Fatal(err)
	}
	err = p.CacheCiphertext(ctx, "download", r.Descriptor, media.DefaultCacheBytes, func(io.Writer) error { t.Fatal("network started without budget"); return nil })
	if !errors.Is(err, media.ErrQuota) {
		t.Fatal("download ignored staging reservation", err)
	}
	// Direct Prepare must also honor the same budget rather than bypass admission.
	req := request(3)
	req.ID = "direct"
	if _, err := p.Prepare(ctx, req, bytes.NewBufferString("abc")); !errors.Is(err, media.ErrQuota) {
		t.Fatal("direct preparation bypass", err)
	}
}

func TestBudgetEvictionUnknownCommitRecovery(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(fmt.Sprint(after), func(t *testing.T) {
			st, objects, _, _ := setup(t)
			armed := false
			p := service(t, failStorage{st, after, &armed}, objects, stateKey, "alice")
			r, err := p.Prepare(ctx, request(3), bytes.NewBufferString("abc"))
			if err != nil {
				t.Fatal(err)
			}
			ct := ciphertext(t, p)
			unit := r.Descriptor.CipherSize
			if err := p.SetBudget(ctx, 2*unit); err != nil {
				t.Fatal(err)
			}
			if err := p.CacheCiphertext(ctx, "old", r.Descriptor, 2*unit, func(w io.Writer) error { _, e := w.Write(ct); return e }); err != nil {
				t.Fatal(err)
			}
			armed = true
			err = p.CacheCiphertext(ctx, "new", r.Descriptor, 2*unit, func(io.Writer) error { t.Fatal("admission continued after unknown eviction commit"); return nil })
			if !errors.Is(err, errCrash) {
				t.Fatal(err)
			}
			armed = false
			if err := p.Recover(ctx); err != nil {
				t.Fatal(err)
			}
			s, err := p.CachedStatus(ctx, "old", r.Descriptor)
			if err != nil {
				t.Fatal(err)
			}
			want := "ready"
			if after {
				want = "missing"
			}
			if s.State != want {
				t.Fatal(s.State, want)
			}
			if !bytes.Equal(ct, ciphertext(t, p)) {
				t.Fatal("unknown eviction removed upload")
			}
		})
	}
}
