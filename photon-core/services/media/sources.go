package media

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
)

var (
	ErrQuota         = errors.New("media: local quota exceeded")
	ErrSourceState   = errors.New("media: source is not writable")
	ErrLocalDisabled = errors.New("media: local state invalidated")
)

// Limits are logical reservations. The platform must obey declared source size;
// external writes to its staging path cannot be constrained by a Go interface.
type LocalLimits struct {
	Bytes   uint64
	Sources int
	Records int
}

func DefaultLocalLimits() LocalLimits { return LocalLimits{Bytes: 1 << 30, Sources: 16, Records: 4096} }
func (l LocalLimits) Valid() bool {
	return l.Bytes > 0 && l.Bytes <= 1<<40 && l.Sources > 0 && l.Sources <= 256 && l.Records >= l.Sources && l.Records <= 100000
}

// SourceSnapshot is safe for the SDK; it contains no Descriptor or object path.
type SourceSnapshot struct {
	ID         string `json:"source_id"`
	State      string `json:"state"`
	Size       uint64 `json:"size"`
	CipherSize uint64 `json:"cipher_size,omitempty"`
	ExpiresAt  int64  `json:"expires_at,omitempty"`
}

// SourceGrant is returned ONLY to the trusted acquisition adapter by Create.
type SourceGrant struct {
	SourceSnapshot
	Path string `json:"staging_path,omitempty"`
}

func (SourceGrant) String() string     { return "media.SourceGrant{redacted}" }
func (s SourceGrant) GoString() string { return s.String() }

type sourceRecord struct {
	Cleaned   bool           `json:"cleaned,omitempty"`
	Request   PrepareRequest `json:"request"`
	File      string         `json:"file"`
	State     string         `json:"state"`
	ExpiresAt int64          `json:"expires_at"`
}

func (s sourceRecord) snapshot() SourceSnapshot {
	out := SourceSnapshot{ID: s.Request.ID, State: s.State, Size: s.Request.Size}
	if s.State == "staged" {
		out.ExpiresAt = s.ExpiresAt
	}
	return out
}

func (p *Preparation) sourceKey(id string) []byte  { return []byte(p.scope + "/source/" + id) }
func (p *Preparation) objectKey(ref string) []byte { return []byte(p.scope + "/object/" + ref) }
func (p *Preparation) active(ctx context.Context) error {
	if p.closed {
		return ErrSecretRecord
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return p.st.View(ctx, func(tx ports.ReadTx) error {
		_, err := tx.Get(Namespace, []byte(p.scope+"/disabled"))
		if errors.Is(err, ports.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return ErrLocalDisabled
	})
}
func (p *Preparation) local(ctx context.Context) (LocalStore, error) {
	if err := p.active(ctx); err != nil {
		return nil, err
	}
	s, ok := p.objects.(LocalStore)
	if !ok {
		return nil, ErrPreparation
	}
	return s, nil
}
func (p *Preparation) loadSource(ctx context.Context, tx ports.ReadTx, id string) (sourceRecord, error) {
	var s sourceRecord
	if !token(id) {
		return s, ErrPreparation
	}
	b, err := tx.Get(Namespace, p.sourceKey(id))
	if err != nil {
		return s, err
	}
	if len(b) > 16<<10 {
		return s, ErrSecretRecord
	}
	plain, err := p.crypto.Decrypt(ctx, p.key, b, append([]byte(Namespace+"/v1/"), p.sourceKey(id)...))
	if err != nil {
		return s, ErrSecretRecord
	}
	defer clear(plain)
	if json.Unmarshal(plain, &s) != nil || s.Request.ID != id || !token(s.File) || s.Request.SourceRevision != s.File || p.validate(s.Request) != nil || s.ExpiresAt <= 0 {
		return s, ErrSecretRecord
	}
	switch s.State {
	case "staged", "sealed", "cancelled":
	default:
		return s, ErrSecretRecord
	}
	return s, nil
}
func (p *Preparation) saveSource(ctx context.Context, tx ports.WriteTx, s sourceRecord) error {
	plain, err := json.Marshal(s)
	if err != nil {
		return ErrSecretRecord
	}
	defer clear(plain)
	b, err := p.crypto.Encrypt(ctx, p.key, plain, append([]byte(Namespace+"/v1/"), p.sourceKey(s.Request.ID)...))
	if err != nil {
		return ErrSecretRecord
	}
	return tx.Put(Namespace, p.sourceKey(s.Request.ID), b)
}
func (p *Preparation) getSource(ctx context.Context, id string) (sourceRecord, error) {
	var s sourceRecord
	err := p.st.View(ctx, func(tx ports.ReadTx) error { var err error; s, err = p.loadSource(ctx, tx, id); return err })
	return s, err
}

// CreateSource reserves plaintext + padded ciphertext before issuing a path.
// ID is the caller's stable request identity; SourceRevision is assigned by Core.
func (p *Preparation) CreateSource(ctx context.Context, req PrepareRequest, limits LocalLimits) (SourceGrant, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	objects, err := p.local(ctx)
	if err != nil {
		return SourceGrant{}, err
	}
	if err := p.reconcileSources(ctx, objects, false); err != nil {
		return SourceGrant{}, err
	}
	if err := p.collectObjects(ctx, objects); err != nil {
		return SourceGrant{}, err
	}
	if !limits.Valid() || req.SourceRevision != "" {
		return SourceGrant{}, ErrPreparation
	}
	var id [16]byte
	if _, err = rand.Read(id[:]); err != nil {
		return SourceGrant{}, err
	}
	req.SourceRevision = hex.EncodeToString(id[:])
	if err = p.validate(req); err != nil {
		return SourceGrant{}, err
	}
	if err := p.reserveSource(ctx, req, limits); err != nil {
		return SourceGrant{}, err
	}
	s := sourceRecord{Request: req, File: req.SourceRevision, State: "staged", ExpiresAt: time.Now().Add(time.Hour).UnixMilli()}
	err = p.st.Update(ctx, func(tx ports.WriteTx) error {
		prev, err := p.loadSource(ctx, tx, req.ID)
		if err == nil {
			compare := req
			compare.SourceRevision = prev.Request.SourceRevision
			if prev.Request != compare {
				return ErrPreparationConflict
			}
			s = prev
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
		used, active, records, err := p.usage(ctx, tx)
		if err != nil {
			return err
		}
		cipher, _ := attach.AES256GCMSize(req.Size, attach.ChunkSize)
		cost := req.Size + cipher
		if used > limits.Bytes || cost > limits.Bytes-used || active >= limits.Sources || records >= limits.Records {
			return ErrQuota
		}
		return p.saveSource(ctx, tx, s)
	})
	if err != nil {
		return SourceGrant{}, err
	}
	grant := SourceGrant{SourceSnapshot: s.snapshot()}
	if s.State != "staged" {
		return grant, nil
	}
	if time.Now().UnixMilli() >= s.ExpiresAt {
		return SourceGrant{}, ErrSourceState
	}
	grant.Path, err = objects.CreateSourceFile(ctx, s.File)
	return grant, err
}

// usage visits records without collecting the library into memory. Every source
// receipt counts against Records, including terminal idempotency receipts.
func (p *Preparation) usage(ctx context.Context, tx ports.ReadTx) (uint64, int, int, error) {
	var used uint64
	active, records := 0, 0
	pre := []byte(p.scope + "/prepared/")
	err := tx.ForEachPrefixFrom(Namespace, pre, nil, func(k, b []byte) error {
		r, err := p.decode(ctx, string(k[len(pre):]), b)
		if err != nil {
			return err
		}
		used += r.Descriptor.CipherSize
		records++
		return nil
	})
	if err != nil {
		return 0, 0, 0, err
	}
	pre = []byte(p.scope + "/source/")
	err = tx.ForEachPrefixFrom(Namespace, pre, nil, func(k, _ []byte) error {
		s, err := p.loadSource(ctx, tx, string(k[len(pre):]))
		if err != nil {
			return err
		}
		_, err = tx.Get(Namespace, p.recordKey(s.Request.ID))
		prepared := err == nil
		if err != nil && !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		if !prepared {
			records++
		}
		if s.State == "staged" {
			active++
			used += s.Request.Size
			if !prepared {
				cipher, _ := attach.AES256GCMSize(s.Request.Size, attach.ChunkSize)
				used += cipher
			}
		}
		return nil
	})
	return used, active, records, err
}

func (p *Preparation) SourceStatus(ctx context.Context, id string) (SourceSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	objects, err := p.local(ctx)
	if err != nil {
		return SourceSnapshot{}, err
	}
	if err = p.reconcileSources(ctx, objects, false); err != nil {
		return SourceSnapshot{}, err
	}
	s, err := p.getSource(ctx, id)
	if err != nil {
		return SourceSnapshot{}, err
	}
	out := s.snapshot()
	if r, err := p.lookup(ctx, id); err == nil {
		if r.Request != s.Request {
			return SourceSnapshot{}, ErrSecretRecord
		}
		out.State = "sealed"
		out.ExpiresAt = 0
		out.CipherSize = r.Descriptor.CipherSize
	} else if !errors.Is(err, ports.ErrNotFound) {
		return SourceSnapshot{}, err
	}
	return out, nil
}

// CommitSource accepts ownership of the completed staging file. The caller must
// close its writer first and never mutate the file after calling this method.
func (p *Preparation) CommitSource(ctx context.Context, id string) (SourceSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	objects, err := p.local(ctx)
	if err != nil {
		return SourceSnapshot{}, err
	}
	if err = p.reconcileSources(ctx, objects, false); err != nil {
		return SourceSnapshot{}, err
	}
	s, err := p.getSource(ctx, id)
	if err != nil {
		return SourceSnapshot{}, err
	}
	if s.State == "cancelled" {
		return SourceSnapshot{}, ErrSourceState
	}
	var r Prepared
	if r, err = p.lookup(ctx, id); errors.Is(err, ports.ErrNotFound) {
		if err := p.collectObjects(ctx, objects); err != nil {
			return SourceSnapshot{}, err
		}
		if s.State != "staged" || time.Now().UnixMilli() >= s.ExpiresAt {
			return SourceSnapshot{}, ErrSourceState
		}
		src, err := objects.OpenSourceFile(ctx, s.File)
		if err != nil {
			return SourceSnapshot{}, err
		}
		if src.Size() != int64(s.Request.Size) {
			src.Close()
			return SourceSnapshot{}, ErrSourceSize
		}
		r, err = p.prepare(ctx, s.Request, src)
		src.Close()
		if err != nil {
			return SourceSnapshot{}, err
		}
	} else if err != nil {
		return SourceSnapshot{}, err
	}
	if r.Request != s.Request {
		return SourceSnapshot{}, ErrSecretRecord
	}
	verified, err := p.openCiphertext(ctx, id)
	if err != nil {
		return SourceSnapshot{}, err
	}
	verified.Close()
	s.State = "sealed"
	if err = p.finishSource(ctx, objects, s); err != nil {
		return SourceSnapshot{}, err
	}
	out := s.snapshot()
	out.CipherSize = r.Descriptor.CipherSize
	return out, nil
}

func (p *Preparation) CancelSource(ctx context.Context, id string) (SourceSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	objects, err := p.local(ctx)
	if err != nil {
		return SourceSnapshot{}, err
	}
	s, err := p.getSource(ctx, id)
	if err != nil {
		return SourceSnapshot{}, err
	}
	if _, err = p.lookup(ctx, id); err == nil {
		return SourceSnapshot{}, ErrSourceState
	} else if !errors.Is(err, ports.ErrNotFound) {
		return SourceSnapshot{}, err
	}
	s.State = "cancelled"
	if err = p.finishSource(ctx, objects, s); err != nil {
		return SourceSnapshot{}, err
	}
	return s.snapshot(), nil
}

// Journal cleanup before unlink, acknowledge it afterwards. A failed acknowledgement
// retries deletion; steady-state status queries do not sync absent files.
func (p *Preparation) finishSource(ctx context.Context, objects LocalStore, s sourceRecord) error {
	if s.Cleaned {
		return nil
	}
	if err := p.st.Update(ctx, func(tx ports.WriteTx) error { return p.saveSource(ctx, tx, s) }); err != nil {
		return err
	}
	if err := objects.RemoveSourceFile(ctx, s.File); err != nil {
		return err
	}
	s.Cleaned = true
	return p.st.Update(ctx, func(tx ports.WriteTx) error { return p.saveSource(ctx, tx, s) })
}
