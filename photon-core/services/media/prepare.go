package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
)

const (
	Namespace                    = "photon.media"
	DefaultMaxCipherBytes uint64 = 100 << 20
)

var (
	ErrPreparation         = errors.New("media: invalid preparation")
	ErrPreparationConflict = errors.New("media: preparation identity conflict")
	ErrLocalData           = errors.New("media: local ciphertext unavailable or corrupt")
	ErrSecretRecord        = errors.New("media: secret record unavailable or corrupt")
	ErrSourceRead          = errors.New("media: source read failed")
	ErrSourceSize          = errors.New("media: source size mismatch")
)

// PrepareRequest identifies one immutable source revision. Reusing ID with the
// same request returns the durable result without consuming Source again. The
// caller must never reuse SourceRevision for changed bytes. No paths enter this
// record. Every representation (including preview) uses a separate request ID.
type PrepareRequest struct {
	ID             string `json:"id"`
	SourceRevision string `json:"source_revision"`
	Name           string `json:"name"`
	MIME           string `json:"mime"`
	Size           uint64 `json:"size"`
}

func (PrepareRequest) String() string     { return "media.PrepareRequest{redacted}" }
func (r PrepareRequest) GoString() string { return r.String() }

// Prepared is an internal secret record, never an SDK/UI response. Descriptor
// and private metadata must only be sent inside an authenticated MLS envelope.
type Prepared struct {
	Publication []byte            `json:"publication,omitempty"`
	Version     uint32            `json:"version"`
	Request     PrepareRequest    `json:"request"`
	Object      string            `json:"object"`
	Profile     string            `json:"profile"`
	Descriptor  attach.Descriptor `json:"descriptor"`
}

func (Prepared) String() string     { return "media.Prepared{redacted}" }
func (p Prepared) GoString() string { return p.String() }

// Preparation owns local preparation, task records and verified ciphertext cache.
// MLS publication remains owned by e2eeclient. The caller supplies an AES256GCMProfile Crypto
// adapter, account-scoped object store and migrated Storage namespace. Secrets
// use a domain-separated key derived from the existing local state key.
type Preparation struct {
	mu      sync.Mutex
	taskMu  sync.Mutex // journal controls remain available during cache IO
	closed  bool
	st      ports.Storage
	objects ObjectStore
	crypto  ports.Crypto
	key     ports.SymmetricKey
	scope   string
	max     uint64
	budget  uint64
}

func (p *Preparation) String() string   { return "media.Preparation{redacted}" }
func (p *Preparation) GoString() string { return p.String() }

func NewPreparation(ctx context.Context, st ports.Storage, objects ObjectStore, crypto ports.Crypto, stateKey ports.SymmetricKey, account string, maxCipherBytes uint64) (*Preparation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if st == nil || objects == nil || crypto == nil || len(stateKey) != 32 || account == "" || len(account) > 512 || maxCipherBytes == 0 || maxCipherBytes > uint64(attach.MaxChunks)*(attach.MaxChunkSize+32) {
		return nil, ErrPreparation
	}
	scope := sha256.Sum256([]byte(account))
	s := hex.EncodeToString(scope[:])
	key, err := crypto.DeriveKey(ctx, stateKey, "photon/media/metadata/v1/"+s)
	if err != nil {
		return nil, ErrSecretRecord
	}
	p := &Preparation{st: st, objects: objects, crypto: crypto, key: key, scope: s, max: maxCipherBytes, budget: DefaultLocalLimits().Bytes}
	if len(key) != 32 {
		clear(key)
		return nil, ErrSecretRecord
	}
	if err := p.active(ctx); err != nil {
		clear(key)
		return nil, err
	}
	if err := p.checkKey(ctx); err != nil {
		clear(key)
		return nil, err
	}
	return p, nil
}

// Refuse a changed key before allowing NEW records as well as before reads.
// A lost key is not an instruction to reset existing account metadata.
func (p *Preparation) checkKey(ctx context.Context) error {
	key := []byte(p.scope + "/key-check")
	aad := []byte(Namespace + "/v1/" + string(key))
	const marker = "photon-media-state-key-v1"
	encrypted, err := p.crypto.Encrypt(ctx, p.key, []byte(marker), aad)
	if err != nil {
		return ErrSecretRecord
	}
	return p.st.Update(ctx, func(tx ports.WriteTx) error {
		b, err := tx.Get(Namespace, key)
		if err == nil {
			if len(b) > 256 {
				return ErrSecretRecord
			}
			plain, err := p.crypto.Decrypt(ctx, p.key, b, aad)
			defer clear(plain)
			if err != nil || string(plain) != marker {
				return ErrSecretRecord
			}
			return nil
		}
		if !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		// A missing/corrupted sentinel must not authorize silently changing the key
		// for previously prepared objects.
		if err := tx.ForEachPrefixFrom(Namespace, []byte(p.scope+"/gallery/"), nil, func(_, _ []byte) error { return ErrSecretRecord }); err != nil {
			return err
		}
		if err := tx.ForEachPrefixFrom(Namespace, []byte(p.scope+"/prepared/"), nil, func(_, _ []byte) error { return ErrSecretRecord }); err != nil {
			return err
		}
		if err := tx.ForEachPrefixFrom(Namespace, []byte(p.scope+"/cache/"), nil, func(_, _ []byte) error { return ErrSecretRecord }); err != nil {
			return err
		}
		if err := tx.ForEachPrefixFrom(Namespace, []byte(p.scope+"/task/"), nil, func(_, _ []byte) error { return ErrSecretRecord }); err != nil {
			return err
		}
		if err := tx.ForEachPrefixFrom(Namespace, []byte(p.scope+"/source/"), nil, func(_, _ []byte) error { return ErrSecretRecord }); err != nil {
			return err
		}
		return tx.Put(Namespace, key, encrypted)
	})
}

func token(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func validMetadata(name, mime string) bool {
	return utf8.ValidString(name) && len(name) > 0 && len(name) <= 1024 && utf8.RuneCountInString(name) <= 255 && len(mime) <= 255 && utf8.ValidString(mime) && !strings.ContainsAny(name+mime, "\x00\r\n")
}

func (p *Preparation) validate(r PrepareRequest) error {
	if !token(r.ID) || !token(r.SourceRevision) || !validMetadata(r.Name, r.MIME) {
		return ErrPreparation
	}
	n, err := attach.AES256GCMSize(r.Size, attach.ChunkSize)
	if err != nil || n > p.max {
		return ErrPreparation
	}
	return nil
}

func (p *Preparation) recordKey(id string) []byte { return []byte(p.scope + "/prepared/" + id) }
func (p *Preparation) aad(id string) []byte {
	return append([]byte(Namespace+"/v1/"), p.recordKey(id)...)
}

func (p *Preparation) decode(ctx context.Context, id string, b []byte) (Prepared, error) {
	if len(b) > 16<<10 {
		return Prepared{}, ErrSecretRecord
	}
	plain, err := p.crypto.Decrypt(ctx, p.key, b, p.aad(id))
	if err != nil {
		return Prepared{}, ErrSecretRecord
	}
	defer clear(plain)
	var r Prepared
	if json.Unmarshal(plain, &r) != nil || r.Version != 1 || r.Profile != attach.AES256GCMProfile || r.Request.ID != id || p.validate(r.Request) != nil || r.Object == "" || r.Descriptor.Size != r.Request.Size || r.Descriptor.ChunkSize != attach.ChunkSize || r.Descriptor.ValidateAES256GCM(p.max) != nil {
		return Prepared{}, ErrSecretRecord
	}
	return r, nil
}

// Lookup loads the protected record. It does not assert that ciphertext exists;
// OpenCiphertext verifies the entire immutable object before granting access.
func (p *Preparation) lookup(ctx context.Context, id string) (Prepared, error) {
	if !token(id) {
		return Prepared{}, ErrPreparation
	}
	var out Prepared
	err := p.st.View(ctx, func(tx ports.ReadTx) error {
		b, err := tx.Get(Namespace, p.recordKey(id))
		if err != nil {
			return err
		}
		out, err = p.decode(ctx, id, b)
		return err
	})
	return out, err
}

// Prepare seals a bounded source, durably publishes ciphertext, then commits the
// encrypted record. On a DB error the object is deliberately retained: storage
// may have committed despite loss of its acknowledgement. Retrying uses the same
// record if present; an unreferenced object is an orphan, never plaintext.
func (p *Preparation) Prepare(ctx context.Context, req PrepareRequest, source io.Reader) (Prepared, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.prepare(ctx, req, source)
}

func (p *Preparation) prepare(ctx context.Context, req PrepareRequest, source io.Reader) (Prepared, error) {
	if err := p.active(ctx); err != nil {
		return Prepared{}, err
	}
	if err := p.validate(req); err != nil {
		return Prepared{}, err
	}
	if prev, err := p.lookup(ctx, req.ID); err == nil {
		if prev.Request != req {
			return Prepared{}, ErrPreparationConflict
		}
		f, err := p.openCiphertext(ctx, req.ID)
		if err != nil {
			return Prepared{}, err
		}
		f.Close()
		return prev, nil
	} else if !errors.Is(err, ports.ErrNotFound) {
		return Prepared{}, err
	}
	if source == nil {
		return Prepared{}, ErrPreparation
	}
	// A managed source already reserved both its plaintext and ciphertext.
	reserved := false
	if err := p.st.View(ctx, func(tx ports.ReadTx) error {
		r, err := p.loadSource(ctx, tx, req.ID)
		if errors.Is(err, ports.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if r.Request != req || r.State != "staged" {
			return ErrPreparationConflict
		}
		reserved = true
		return nil
	}); err != nil {
		return Prepared{}, err
	}
	if !reserved {
		if objects, ok := p.objects.(LocalStore); ok {
			if err := p.collectObjects(ctx, objects); err != nil {
				return Prepared{}, err
			}
		}
		size, err := attach.AES256GCMSize(req.Size, attach.ChunkSize)
		if err != nil {
			return Prepared{}, err
		}
		if err := p.reserveRoom(ctx, size, 0, p.budget, p.budget); err != nil {
			return Prepared{}, err
		}
	}
	draft, err := p.objects.Create(ctx)
	if err != nil {
		return Prepared{}, err
	}
	defer draft.Abort()
	// The extra byte detects an oversized source without an unbounded read.
	in := &contextReader{ctx: ctx, r: io.LimitReader(source, int64(req.Size)+1)}
	desc, err := attach.Seal(ctx, p.crypto, in, draft, attach.ChunkSize)
	if err != nil {
		if ctx.Err() != nil {
			return Prepared{}, ctx.Err()
		}
		if in.err != nil {
			return Prepared{}, ErrSourceRead
		}
		return Prepared{}, err
	}
	if desc.Size != req.Size {
		return Prepared{}, ErrSourceSize
	}
	if err := desc.ValidateAES256GCM(p.max); err != nil {
		return Prepared{}, err
	}
	ref, err := draft.Commit(ctx)
	if err != nil {
		return Prepared{}, err
	}
	out := Prepared{Version: 1, Request: req, Object: ref, Profile: attach.AES256GCMProfile, Descriptor: desc}
	plain, err := json.Marshal(out)
	if err != nil {
		return Prepared{}, ErrSecretRecord
	}
	defer clear(plain)
	sealed, err := p.crypto.Encrypt(ctx, p.key, plain, p.aad(req.ID))
	if err != nil {
		return Prepared{}, ErrSecretRecord
	}
	err = p.st.Update(ctx, func(tx ports.WriteTx) error {
		// Also arbitrate concurrent Preparation instances over the same Storage.
		b, err := tx.Get(Namespace, p.recordKey(req.ID))
		if err == nil {
			prev, err := p.decode(ctx, req.ID, b)
			if err != nil {
				return err
			}
			if prev.Request != req {
				return ErrPreparationConflict
			}
			out = prev
			return nil
		}
		if !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		if err := tx.Put(Namespace, p.recordKey(req.ID), sealed); err != nil {
			return err
		}
		return tx.Put(Namespace, p.objectKey(ref), []byte(req.ID))
	})
	if err != nil {
		return Prepared{}, err
	}
	return out, nil
}

// OpenCiphertext returns a reader positioned at zero only after trusted full
// hash/length verification. Bytes remain ciphertext; this is NOT a player lease.
func (p *Preparation) openCiphertext(ctx context.Context, id string) (ObjectReader, error) {
	r, err := p.lookup(ctx, id)
	if err != nil {
		return nil, err
	}
	f, err := p.objects.Open(ctx, r.Object)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrLocalData
	}
	if f.Size() != int64(r.Descriptor.CipherSize) {
		f.Close()
		return nil, ErrLocalData
	}
	h := sha256.New()
	n, err := io.Copy(h, &contextReader{ctx: ctx, r: io.NewSectionReader(f, 0, f.Size())})
	if err != nil {
		f.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrLocalData
	}
	if n != f.Size() || !bytes.Equal(h.Sum(nil), r.Descriptor.CipherHash) {
		f.Close()
		return nil, ErrLocalData
	}
	return f, nil
}

// Close erases the derived key after in-flight operations complete. The caller
// still owns Storage/ObjectStore and must close them after this service.
func (p *Preparation) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.taskMu.Lock()
	defer p.taskMu.Unlock()
	clear(p.key)
	p.closed = true
}

func (p *Preparation) Lookup(ctx context.Context, id string) (Prepared, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.active(ctx); err != nil {
		return Prepared{}, err
	}
	return p.lookup(ctx, id)
}

func (p *Preparation) OpenCiphertext(ctx context.Context, id string) (ObjectReader, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.active(ctx); err != nil {
		return nil, err
	}
	return p.openCiphertext(ctx, id)
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
	err error
}

func (r *contextReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.r.Read(b)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

// ClaimPublication enforces single-message ownership before any upload. A new
// operation/forward must prepare a new source (new key and ciphertext).
func (p *Preparation) ClaimPublication(ctx context.Context, id, conv, key string) error {
	return p.claimPublication(ctx, id, conv, key, "")
}

// ClaimPublicationAfterFailure is composition-only: previous must already have
// an authoritative expired/cancelled receipt in E2EE. No rollback of ownership
// is permitted for unknown or accepted publications.
func (p *Preparation) ClaimPublicationAfterFailure(ctx context.Context, id, conv, key, previous string) error {
	if previous == "" || previous == key {
		return ErrPreparationConflict
	}
	return p.claimPublication(ctx, id, conv, key, previous)
}
func (p *Preparation) claimPublication(ctx context.Context, id, conv, key, previous string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.active(ctx); err != nil {
		return err
	}
	if conv == "" || key == "" {
		return ErrPreparation
	}
	owner, _ := json.Marshal([]string{conv, key})
	return p.st.Update(ctx, func(tx ports.WriteTx) error {
		b, err := tx.Get(Namespace, p.recordKey(id))
		if err != nil {
			return err
		}
		r, err := p.decode(ctx, id, b)
		if err != nil {
			return err
		}
		if len(r.Publication) > 0 {
			if string(r.Publication) == string(owner) {
				return nil
			}
			prior, _ := json.Marshal([]string{conv, previous})
			if previous == "" || string(r.Publication) != string(prior) {
				return ErrPreparationConflict
			}
		}
		r.Publication = owner
		plain, err := json.Marshal(r)
		if err != nil {
			return err
		}
		defer clear(plain)
		b, err = p.crypto.Encrypt(ctx, p.key, plain, p.aad(id))
		if err != nil {
			return err
		}
		return tx.Put(Namespace, p.recordKey(id), b)
	})
}
