package media

import (
	"context"
	"errors"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
)

// SetBudget configures the shared logical account high-water limit. It does not
// delete existing data when lowered; the next admission enforces the new limit.
func (p *Preparation) SetBudget(ctx context.Context, n uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.active(ctx); err != nil {
		return err
	}
	if n == 0 || n > 1<<40 {
		return ErrPreparation
	}
	p.budget = n
	return nil
}

// reserveRoom runs under the file mutex. Existing staging reservations include
// plaintext + future ciphertext; all prepared uploads are non-evictable.
func (p *Preparation) reserveRoom(ctx context.Context, addProtected, addCache, totalLimit, cacheLimit uint64) error {
	var protected uint64
	if err := p.st.View(ctx, func(tx ports.ReadTx) error {
		var err error
		protected, _, _, err = p.usage(ctx, tx)
		return err
	}); err != nil {
		return err
	}
	totalLimit = min(totalLimit, p.budget)
	if protected > totalLimit || addProtected > totalLimit-protected {
		return ErrQuota
	}
	protected += addProtected
	available := totalLimit - protected
	if addCache > available || addCache > cacheLimit {
		return ErrQuota
	}
	var used, pinned uint64
	var count, pins int
	if err := p.walkCache(ctx, func(r cacheRecord) error {
		used += r.Bytes
		count++
		if r.Pinned {
			pinned += r.Bytes
			pins++
		}
		return nil
	}); err != nil {
		return err
	}
	// Preflight before any eviction: an impossible admission must not empty cache.
	if pinned > available-addCache || pinned > cacheLimit-addCache || (addCache > 0 && pins >= MaxCacheEntries) {
		return ErrQuota
	}
	hard := min(available, cacheLimit)
	need := used > hard-addCache || (addCache > 0 && count >= MaxCacheEntries)
	if !need {
		return nil
	}
	// Once high-water is crossed, aim for 75% occupancy. Protected/pinned bytes
	// and the new object may exceed low-water; they still fit the hard limit.
	targetTotal := totalLimit - totalLimit/4
	targetCache := cacheLimit - cacheLimit/4
	target := uint64(0)
	if targetTotal > protected {
		target = targetTotal - protected
	}
	target = min(target, targetCache)
	target = max(target, pinned+addCache)
	for used+addCache > target || (addCache > 0 && count >= MaxCacheEntries) {
		var oldest cacheRecord
		if err := p.walkCache(ctx, func(r cacheRecord) error {
			if !r.Pinned && (oldest.ID == "" || r.Used < oldest.Used) {
				oldest = r
			}
			return nil
		}); err != nil {
			return err
		}
		if oldest.ID == "" {
			return ErrQuota
		}
		if err := p.evictCache(ctx, oldest); err != nil {
			return err
		}
		used -= oldest.Bytes
		count--
	}
	return nil
}
func (p *Preparation) reserveSource(ctx context.Context, req PrepareRequest, limits LocalLimits) error {
	var exists bool
	err := p.st.View(ctx, func(tx ports.ReadTx) error {
		_, err := p.loadSource(ctx, tx, req.ID)
		if err == nil {
			exists = true
			return nil
		}
		if !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		if _, err := tx.Get(Namespace, p.recordKey(req.ID)); err == nil {
			return ErrPreparationConflict
		} else if !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		_, active, records, err := p.usage(ctx, tx)
		if err != nil {
			return err
		}
		if active >= limits.Sources || records >= limits.Records {
			return ErrQuota
		}
		return nil
	})
	if err != nil || exists {
		return err
	}
	size, err := attach.AES256GCMSize(req.Size, attach.ChunkSize)
	if err != nil {
		return err
	}
	return p.reserveRoom(ctx, req.Size+size, 0, limits.Bytes, p.budget)
}
