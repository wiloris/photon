// Package mediafs stores immutable ciphertext under an application-private root.
// Data and directory sync are required; unsupported filesystems fail explicitly.
// No process may mutate this root except its owning Media composition.
package mediafs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"sync"

	"github.com/wiloris/photon/photon-core/services/media"
)

var (
	ErrIO        = errors.New("mediafs: storage unavailable")
	ErrReference = errors.New("mediafs: invalid reference")
	ErrClosed    = errors.New("mediafs: draft closed")
)

type Store struct {
	root   *os.Root
	mu     sync.Mutex // guards registration/release of live drafts against Walk
	active map[string]struct{}
}

// Open requires an existing private directory. It does not chmod a caller's
// directory or create ancestors with unspecified durability.
func Open(path string) (*Store, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return nil, ErrIO
	}
	r, err := os.OpenRoot(path)
	if err != nil {
		return nil, ErrIO
	}
	s := &Store{root: r, active: make(map[string]struct{})}
	if err := s.sync(); err != nil {
		r.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.root.Close() }
func (s *Store) sync() error {
	f, err := s.root.Open(".")
	if err != nil {
		return ErrIO
	}
	defer f.Close()
	if f.Sync() != nil {
		return ErrIO
	}
	return nil
}

func valid(ref string) bool {
	if len(ref) != 32 {
		return false
	}
	b, err := hex.DecodeString(ref)
	return err == nil && hex.EncodeToString(b) == ref
}

func (s *Store) Create(ctx context.Context) (media.ObjectDraft, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, ErrIO
	}
	ref := hex.EncodeToString(id[:])
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.root.OpenFile("tmp-"+ref, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, ErrIO
	}
	s.active[ref] = struct{}{}
	return &draft{store: s, file: f, ref: ref}, nil
}

func (s *Store) Open(ctx context.Context, ref string) (media.ObjectReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !valid(ref) {
		return nil, ErrReference
	}
	info, err := s.root.Lstat(ref)
	if err != nil || !info.Mode().IsRegular() {
		return nil, ErrIO
	}
	f, err := s.root.Open(ref)
	if err != nil {
		return nil, ErrIO
	}
	info, err = f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		f.Close()
		return nil, ErrIO
	}
	return &reader{file: f, size: info.Size()}, nil
}

func (s *Store) Remove(ctx context.Context, ref string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !valid(ref) {
		return ErrReference
	}
	if err := s.root.Remove(ref); err != nil && !errors.Is(err, os.ErrNotExist) {
		return ErrIO
	}
	return s.sync()
}

type reader struct {
	file *os.File
	size int64
}

func (r *reader) Read(b []byte) (int, error) {
	n, err := r.file.Read(b)
	return n, readError(err)
}
func (r *reader) ReadAt(b []byte, off int64) (int, error) {
	n, err := r.file.ReadAt(b, off)
	return n, readError(err)
}
func (r *reader) Close() error {
	if r.file.Close() != nil {
		return ErrIO
	}
	return nil
}
func readError(err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	return ErrIO
}

func (r *reader) Size() int64 { return r.size }

type draft struct {
	mu     sync.Mutex
	store  *Store
	file   *os.File
	ref    string
	closed bool
}

func (d *draft) Write(p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return 0, ErrClosed
	}
	n, err := d.file.Write(p)
	if err != nil {
		return n, ErrIO
	}
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func (d *draft) Commit(ctx context.Context) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return "", ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if d.file.Sync() != nil {
		return "", ErrIO
	}
	if d.file.Close() != nil {
		d.closed = true
		return "", ErrIO
	}
	d.closed = true
	// No-replace publish. Hard links are denied to Android apps (SELinux: link on app_data_file), so the
	// earlier Link+Remove never worked on a device. The root is owned by this composition alone (bbolt lock),
	// the ID is fresh random 128 bits, and only Commit ever creates a bare-ID name (sources are "src-*", drafts
	// "tmp-*"; Remove only deletes). Commits serialize on store.mu, so checking that the final name is absent and
	// renaming under that lock cannot replace accepted bytes.
	d.store.mu.Lock()
	if _, err := d.store.root.Lstat(d.ref); !errors.Is(err, os.ErrNotExist) {
		d.store.mu.Unlock()
		return "", ErrIO
	}
	err := d.store.root.Rename("tmp-"+d.ref, d.ref)
	d.store.mu.Unlock()
	if err != nil {
		return "", ErrIO
	}
	if err := d.store.sync(); err != nil {
		return "", err
	}
	return d.ref, nil
}

func (d *draft) Abort() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.store.mu.Lock()
	defer d.store.mu.Unlock()
	// The caller has finished metadata reconciliation (including unknown commit).
	// Release even if transient cleanup fails; a later GC may retry the removal.
	defer delete(d.store.active, d.ref)
	if !d.closed {
		d.file.Close()
		d.closed = true
	}
	if err := d.store.root.Remove("tmp-" + d.ref); err != nil && !errors.Is(err, os.ErrNotExist) {
		return ErrIO
	}
	return nil
}
