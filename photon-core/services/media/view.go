package media

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Views owns only short-lived verified plaintext for trusted platform viewers.
// Paths never leave the local ABI. Ciphertext cache remains the durable copy.
type Views struct {
	mu     sync.Mutex
	root   *os.Root
	leases map[string]*time.Timer
	max    uint64
	ttl    time.Duration
	closed bool
}
type ViewGrant struct {
	ID        string `json:"view_id"`
	Path      string `json:"path"`
	ExpiresAt int64  `json:"expires_at"`
}

func (ViewGrant) String() string     { return "media.ViewGrant{redacted}" }
func (v ViewGrant) GoString() string { return v.String() }

// NewViews opens an exclusively owned private directory. Only this component's
// files may live there; startup removes its orphaned plaintext after a crash.
func NewViews(path string, max uint64, ttl time.Duration) (*Views, error) {
	if !filepath.IsAbs(path) || max == 0 || ttl <= 0 {
		return nil, ErrPreparation
	}
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	st, err := os.Lstat(path)
	if err != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 || st.Mode().Perm()&0077 != 0 {
		return nil, ErrLocalData
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		root.Close()
		return nil, err
	}
	for _, e := range entries {
		if !viewID(e.Name()) || !e.Type().IsRegular() {
			root.Close()
			return nil, ErrLocalData
		}
	}
	for _, e := range entries {
		if err = root.Remove(e.Name()); err != nil {
			root.Close()
			return nil, err
		}
	}
	return &Views{root: root, max: max, ttl: ttl, leases: map[string]*time.Timer{}}, nil
}
func viewID(id string) bool {
	b, e := hex.DecodeString(id)
	return e == nil && len(b) == 32 && hex.EncodeToString(b) == id
}
func (v *Views) Open(ctx context.Context, export func(io.Writer) error) (ViewGrant, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return ViewGrant{}, ErrLocalDisabled
	}
	// Two concurrent views, each bounded by the existing maximum ciphertext size.
	if len(v.leases) >= 2 {
		return ViewGrant{}, ErrQuota
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return ViewGrant{}, err
	}
	id := hex.EncodeToString(nonce[:])
	f, err := v.root.OpenFile(id, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return ViewGrant{}, err
	}
	committed := false
	defer func() {
		f.Close()
		if !committed {
			_ = v.root.Remove(id)
		}
	}()
	if err = export(&viewWriter{ctx: ctx, w: f, left: v.max}); err != nil {
		return ViewGrant{}, err
	}
	if err = ctx.Err(); err != nil {
		return ViewGrant{}, err
	}
	if err = f.Close(); err != nil {
		return ViewGrant{}, err
	}
	expires := time.Now().Add(v.ttl)
	v.leases[id] = time.AfterFunc(v.ttl, func() { _ = v.Release(id) })
	committed = true
	return ViewGrant{ID: id, Path: filepath.Join(v.root.Name(), id), ExpiresAt: expires.UnixMilli()}, nil
}
func (v *Views) Release(id string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if !viewID(id) {
		return ErrPreparation
	}
	if v.closed {
		return nil
	}
	if timer, ok := v.leases[id]; ok {
		timer.Stop()
		if err := v.root.Remove(id); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		delete(v.leases, id)
	}
	return nil
}
func (v *Views) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	var err error
	for id, timer := range v.leases {
		timer.Stop()
		err = errors.Join(err, v.root.Remove(id))
	}
	v.closed = true
	return errors.Join(err, v.root.Close())
}

type viewWriter struct {
	ctx  context.Context
	w    io.Writer
	left uint64
}

func (w *viewWriter) Write(b []byte) (int, error) {
	if e := w.ctx.Err(); e != nil {
		return 0, e
	}
	if uint64(len(b)) > w.left {
		return 0, ErrQuota
	}
	n, e := w.w.Write(b)
	w.left -= uint64(n)
	return n, e
}
