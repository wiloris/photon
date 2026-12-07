package media

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// InvalidateLocal is a composition hook for E2EE's state reset transaction.
// It prohibits further use without deleting ciphertext or guessing publication
// outcomes. A separate, explicit reset policy may later retire the account data.
func InvalidateLocal(tx ports.WriteTx, account string) error {
	sum := sha256.Sum256([]byte(account))
	return tx.Put(Namespace, []byte(hex.EncodeToString(sum[:])+"/disabled"), []byte{1})
}

// Recover requires exclusive ownership of this root and Storage. Run once at
// startup BEFORE exposing the service. Unfinished acquisition is cancelled, not
// resumed from an untrusted partial plaintext file. It uses bounded traversal;
// orphan deletion follows authoritative DB checks, never just a file timestamp.
func (p *Preparation) Recover(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	objects, err := p.local(ctx)
	if err != nil {
		return err
	}
	// Repair reverse references (also covers the first local schema writer).
	pre := []byte(p.scope + "/prepared/")
	var after []byte
	for {
		var id string
		var object string
		var key []byte
		stop := errors.New("page complete")
		err = p.st.View(ctx, func(tx ports.ReadTx) error {
			e := tx.ForEachPrefixFrom(Namespace, pre, after, func(k, b []byte) error {
				r, e := p.decode(ctx, string(k[len(pre):]), b)
				if e != nil {
					return e
				}
				id = r.Request.ID
				object = r.Object
				key = append([]byte(nil), k...)
				return stop
			})
			if errors.Is(e, stop) {
				return nil
			}
			return e
		})
		if err != nil {
			return err
		}
		if id == "" {
			break
		}
		if err = p.st.Update(ctx, func(tx ports.WriteTx) error { return tx.Put(Namespace, p.objectKey(object), []byte(id)) }); err != nil {
			return err
		}
		after = key
	}
	if err := p.reconcileSources(ctx, objects, true); err != nil {
		return err
	}
	return objects.Walk(ctx, func(entry LocalEntry) error {
		if entry.Kind == "source" {
			return objects.RemoveEntry(ctx, entry)
		}
		return p.collectObject(ctx, objects, entry)
	})
}

// Managed staging holds exclusive root ownership. This also prevents repeated
// failed DB commits from accumulating unaccounted ciphertext candidates.
func (p *Preparation) collectObjects(ctx context.Context, objects LocalStore) error {
	return objects.Walk(ctx, func(entry LocalEntry) error {
		if entry.Kind == "source" {
			return nil
		}
		return p.collectObject(ctx, objects, entry)
	})
}
func (p *Preparation) collectObject(ctx context.Context, objects LocalStore, entry LocalEntry) error {
	if entry.Active {
		return nil
	}
	if entry.Kind == "draft" {
		return objects.RemoveEntry(ctx, entry)
	}
	keep := false
	err := p.st.View(ctx, func(tx ports.ReadTx) error {
		id, e := tx.Get(Namespace, p.objectKey(entry.Ref))
		if errors.Is(e, ports.ErrNotFound) {
			// The index is derived. Its loss never authorizes deleting a live
			// object: consult authenticated prepared records before collection.
			pre := []byte(p.scope + "/prepared/")
			return tx.ForEachPrefixFrom(Namespace, pre, nil, func(k, b []byte) error {
				r, err := p.decode(ctx, string(k[len(pre):]), b)
				if err != nil {
					return err
				}
				if r.Object == entry.Ref {
					keep = true
				}
				return nil
			})
		}
		if e != nil {
			return e
		}
		b, e := tx.Get(Namespace, p.recordKey(string(id)))
		if e != nil {
			return e
		}
		r, e := p.decode(ctx, string(id), b)
		if e != nil {
			return e
		}
		if r.Object != entry.Ref {
			return ErrSecretRecord
		}
		keep = true
		return nil
	})
	if err != nil {
		return err
	}
	if !keep {
		if err := p.walkCache(ctx, func(r cacheRecord) error {
			if r.Object == entry.Ref {
				keep = true
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if keep {
		return nil
	}
	return objects.RemoveEntry(ctx, entry)
}

func (p *Preparation) reconcileSources(ctx context.Context, objects LocalStore, all bool) error {
	pre := []byte(p.scope + "/source/")
	var after []byte
	var err error
	for {
		var s sourceRecord
		var key []byte
		stop := errors.New("page complete")
		err = p.st.View(ctx, func(tx ports.ReadTx) error {
			e := tx.ForEachPrefixFrom(Namespace, pre, after, func(k, _ []byte) error {
				var e error
				s, e = p.loadSource(ctx, tx, string(k[len(pre):]))
				if e != nil {
					return e
				}
				key = append([]byte(nil), k...)
				return stop
			})
			if errors.Is(e, stop) {
				return nil
			}
			return e
		})
		if err != nil {
			return err
		}
		if key == nil {
			break
		}
		if r, e := p.lookup(ctx, s.Request.ID); e == nil {
			if r.Request != s.Request {
				return ErrSecretRecord
			}
			if s.State == "cancelled" {
				return ErrSecretRecord
			}
			s.State = "sealed"
		} else if errors.Is(e, ports.ErrNotFound) {
			if s.State == "sealed" {
				return ErrSecretRecord
			}
			if all || time.Now().UnixMilli() >= s.ExpiresAt {
				s.State = "cancelled"
			}
		} else {
			return e
		}
		if s.State != "staged" {
			if err := p.finishSource(ctx, objects, s); err != nil {
				return err
			}
		}
		after = key
	}
	return nil
}
