package media

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
)

// Cache entries never contain descriptors/keys. The caller must authorize each
// read against the current authenticated message and supply its descriptor.
type cacheRecord struct {
	ID          string
	Object      string
	Fingerprint string
	Bytes       uint64
	Used        int64
	Pinned      bool
}

const MaxCacheEntries = 4096
const DefaultCacheBytes uint64 = 256 << 20

func cacheFingerprint(d attach.Descriptor) string {
	b, _ := json.Marshal(d)
	defer clear(b)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func (p *Preparation) cacheKey(id string) []byte { return []byte(p.scope + "/cache/" + id) }
func (p *Preparation) decodeCache(ctx context.Context, id string, b []byte) (cacheRecord, error) {
	var r cacheRecord
	if len(b) > 4096 {
		return r, ErrSecretRecord
	}
	plain, err := p.crypto.Decrypt(ctx, p.key, b, []byte(Namespace+"/cache/v1/"+string(p.cacheKey(id))))
	if err != nil {
		return r, ErrSecretRecord
	}
	defer clear(plain)
	if json.Unmarshal(plain, &r) != nil || r.ID != id || !token(id) || r.Object == "" || len(r.Fingerprint) != 64 || r.Bytes == 0 || r.Bytes > p.max {
		return r, ErrSecretRecord
	}
	return r, nil
}
func (p *Preparation) loadCache(ctx context.Context, id string) (cacheRecord, error) {
	var r cacheRecord
	err := p.st.View(ctx, func(tx ports.ReadTx) error {
		b, e := tx.Get(Namespace, p.cacheKey(id))
		if e != nil {
			return e
		}
		r, e = p.decodeCache(ctx, id, b)
		return e
	})
	return r, err
}
func (p *Preparation) saveCache(ctx context.Context, r cacheRecord) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	defer clear(b)
	b, err = p.crypto.Encrypt(ctx, p.key, b, []byte(Namespace+"/cache/v1/"+string(p.cacheKey(r.ID))))
	if err != nil {
		return err
	}
	return p.st.Update(ctx, func(tx ports.WriteTx) error { return tx.Put(Namespace, p.cacheKey(r.ID), b) })
}
func (p *Preparation) walkCache(ctx context.Context, fn func(cacheRecord) error) error {
	pre := []byte(p.scope + "/cache/")
	return p.st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEachPrefixFrom(Namespace, pre, nil, func(k, b []byte) error {
			r, e := p.decodeCache(ctx, string(k[len(pre):]), b)
			if e != nil {
				return e
			}
			return fn(r)
		})
	})
}
func (p *Preparation) evictCache(ctx context.Context, r cacheRecord) error {
	// Commit removal before touching bytes. Unknown commit leaves bytes for GC.
	if err := p.st.Update(ctx, func(tx ports.WriteTx) error { return tx.Delete(Namespace, p.cacheKey(r.ID)) }); err != nil {
		return err
	}
	return p.objects.Remove(ctx, r.Object)
}
func (p *Preparation) cacheRoom(ctx context.Context, size, budget uint64) error {
	if budget == 0 || budget > 1<<40 || size > budget {
		return ErrQuota
	}
	return p.reserveRoom(ctx, 0, size, p.budget, budget)
}

func (p *Preparation) verifyCache(ctx context.Context, r cacheRecord, d attach.Descriptor) error {
	if r.Fingerprint != cacheFingerprint(d) {
		return ErrPreparationConflict
	}
	f, err := p.objects.Open(ctx, r.Object)
	if err != nil {
		return ErrLocalData
	}
	defer f.Close()
	if f.Size() != int64(d.CipherSize) {
		return ErrLocalData
	}
	if err := attach.Open(ctx, p.crypto, d, f, io.Discard); err != nil {
		return ErrLocalData
	}
	return nil
}

// CacheCiphertext bounds network writes and verifies every AEAD frame before
// recording a durable cache hit. fetch receives no keys. Calls serialize with
// preparation/recovery so GC cannot collect an in-flight committed candidate.
func (p *Preparation) CacheCiphertext(ctx context.Context, id string, d attach.Descriptor, budget uint64, fetch func(io.Writer) error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.active(ctx); err != nil {
		return err
	}
	if !token(id) || d.ValidateAES256GCM(p.max) != nil || fetch == nil {
		return ErrPreparation
	}
	if objects, ok := p.objects.(LocalStore); ok {
		if err := p.collectObjects(ctx, objects); err != nil {
			return err
		}
	}
	if r, err := p.loadCache(ctx, id); err == nil {
		if r.Fingerprint != cacheFingerprint(d) {
			return ErrPreparationConflict
		}
		if err := p.verifyCache(ctx, r, d); err == nil {
			r.Used = time.Now().UnixNano()
			return p.saveCache(ctx, r)
		}
		// A pinned entry is never silently discarded, including after corruption.
		// Explicit Evict is required to authorize replacement.
		if r.Pinned {
			return ErrLocalData
		}

		if err := p.evictCache(ctx, r); err != nil {
			return err
		}
		return p.fillCache(ctx, id, d, budget, fetch, r.Pinned)
	} else if !errors.Is(err, ports.ErrNotFound) {
		return err
	}
	return p.fillCache(ctx, id, d, budget, fetch, false)
}
func (p *Preparation) fillCache(ctx context.Context, id string, d attach.Descriptor, budget uint64, fetch func(io.Writer) error, pin bool) error {
	if err := p.cacheRoom(ctx, d.CipherSize, budget); err != nil {
		return err
	}
	draft, err := p.objects.Create(ctx)
	if err != nil {
		return err
	}
	defer draft.Abort()
	w := &cacheSink{dst: draft, left: d.CipherSize}
	if err := fetch(w); err != nil {
		return err
	}
	if w.left != 0 {
		return ErrIntegrity
	}
	ref, err := draft.Commit(ctx)
	if err != nil {
		return err
	}
	r := cacheRecord{ID: id, Object: ref, Fingerprint: cacheFingerprint(d), Bytes: d.CipherSize, Used: time.Now().UnixNano(), Pinned: pin}
	if err := p.verifyCache(ctx, r, d); err != nil {
		_ = p.objects.Remove(context.Background(), ref)
		return err
	}
	// Do not delete on metadata commit error: its outcome may be unknown.
	return p.saveCache(ctx, r)
}

type cacheSink struct {
	dst  io.Writer
	left uint64
}

func (w *cacheSink) Write(b []byte) (int, error) {
	if uint64(len(b)) > w.left {
		return 0, ErrIntegrity
	}
	n, e := w.dst.Write(b)
	w.left -= uint64(n)
	return n, e
}

// ExportCached is internal trusted export, not a plaintext file/SDK read lease.
func (p *Preparation) ExportCached(ctx context.Context, id string, d attach.Descriptor, dst io.Writer) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.active(ctx); err != nil {
		return err
	}
	if !token(id) || d.ValidateAES256GCM(p.max) != nil || dst == nil {
		return ErrPreparation
	}
	r, err := p.loadCache(ctx, id)
	if err != nil {
		return err
	}
	if err := p.verifyCache(ctx, r, d); err != nil {
		return err
	}
	f, err := p.objects.Open(ctx, r.Object)
	if err != nil {
		return err
	}
	defer f.Close()
	r.Used = time.Now().UnixNano()
	if err := p.saveCache(ctx, r); err != nil {
		return err
	}
	return attach.Open(ctx, p.crypto, d, f, dst)
}
func (p *Preparation) PinCached(ctx context.Context, id string, pin bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.active(ctx); err != nil {
		return err
	}
	r, err := p.loadCache(ctx, id)
	if err != nil {
		return err
	}
	r.Pinned = pin
	return p.saveCache(ctx, r)
}
func (p *Preparation) EvictCached(ctx context.Context, id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.active(ctx); err != nil {
		return err
	}
	r, err := p.loadCache(ctx, id)
	if errors.Is(err, ports.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	// Explicit eviction overrides pin; automatic eviction never does.
	return p.evictCache(ctx, r)
}

// CacheSnapshot exposes availability/retention, never descriptors or local refs.
// Ready means full verification succeeded during this call, not just metadata.
type CacheSnapshot struct {
	State       string `json:"state"`
	CipherBytes uint64 `json:"cipher_bytes"`
	Pinned      bool   `json:"pinned"`
}

func (p *Preparation) CachedStatus(ctx context.Context, id string, d attach.Descriptor) (CacheSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.active(ctx); err != nil {
		return CacheSnapshot{}, err
	}
	if !token(id) || d.ValidateAES256GCM(p.max) != nil {
		return CacheSnapshot{}, ErrPreparation
	}
	r, err := p.loadCache(ctx, id)
	if errors.Is(err, ports.ErrNotFound) {
		return CacheSnapshot{State: "missing"}, nil
	}
	if err != nil {
		return CacheSnapshot{}, err
	}
	out := CacheSnapshot{State: "ready", CipherBytes: r.Bytes, Pinned: r.Pinned}
	if err := p.verifyCache(ctx, r, d); err != nil {
		if ctx.Err() != nil {
			return CacheSnapshot{}, ctx.Err()
		}
		if errors.Is(err, ErrLocalData) {
			out.State = "unavailable"
			return out, nil
		}
		return CacheSnapshot{}, err
	}
	return out, nil
}
