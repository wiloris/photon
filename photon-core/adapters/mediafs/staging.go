package mediafs

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/wiloris/photon/photon-core/services/media"
)

// EnsureDirectory creates a private root and syncs its parent. Ancestors must
// already exist; existing roots must pass Open's ownership/permission checks.
func EnsureDirectory(path string) error {
	err := os.Mkdir(path, 0700)
	if err != nil && !errors.Is(err, os.ErrExist) {
		return ErrIO
	}
	parent, err := os.Open(filepath.Dir(path))
	if err != nil {
		return ErrIO
	}
	defer parent.Close()
	if parent.Sync() != nil {
		return ErrIO
	}
	return nil
}

func (s *Store) CreateSourceFile(ctx context.Context, ref string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !valid(ref) {
		return "", ErrReference
	}
	name := "src-" + ref
	f, err := s.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err == nil {
		err = f.Close()
		if err != nil {
			return "", ErrIO
		}
		if err = s.sync(); err != nil {
			return "", err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return "", ErrIO
	}
	info, err := s.root.Lstat(name)
	if err != nil || !info.Mode().IsRegular() {
		return "", ErrIO
	}
	return filepath.Join(s.root.Name(), name), nil
}
func (s *Store) OpenSourceFile(ctx context.Context, ref string) (media.ObjectReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !valid(ref) {
		return nil, ErrReference
	}
	name := "src-" + ref
	info, err := s.root.Lstat(name)
	if err != nil || !info.Mode().IsRegular() {
		return nil, ErrIO
	}
	f, err := s.root.Open(name)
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
func (s *Store) RemoveSourceFile(ctx context.Context, ref string) error {
	return s.RemoveEntry(ctx, media.LocalEntry{Ref: ref, Kind: "source"})
}
func (s *Store) RemoveEntry(ctx context.Context, e media.LocalEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !valid(e.Ref) {
		return ErrReference
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, active := s.active[e.Ref]; (active || e.Active) && (e.Kind == "draft" || e.Kind == "object") {
		return nil
	}
	name := e.Ref
	switch e.Kind {
	case "object":
	case "source":
		name = "src-" + name
	case "draft":
		name = "tmp-" + name
	default:
		return ErrReference
	}
	if err := s.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return ErrIO
	}
	return s.sync()
}
func (s *Store) Walk(ctx context.Context, visit func(media.LocalEntry) error) error {
	dir, err := s.root.Open(".")
	if err != nil {
		return ErrIO
	}
	defer dir.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, err := dir.ReadDir(128)
		if err != nil && !errors.Is(err, io.EOF) {
			return ErrIO
		}
		for _, e := range entries {
			kind, ref := "object", e.Name()
			if strings.HasPrefix(ref, "src-") {
				kind, ref = "source", strings.TrimPrefix(ref, "src-")
			}
			if strings.HasPrefix(ref, "tmp-") {
				kind, ref = "draft", strings.TrimPrefix(ref, "tmp-")
			}
			if !valid(ref) {
				continue
			}
			if e.IsDir() || e.Type()&os.ModeSymlink != 0 {
				return ErrIO
			}
			// Capture liveness before the collector reads metadata. Checking only
			// at deletion is too late: metadata may commit and Abort release the
			// draft between an unreferenced verdict and removal.
			s.mu.Lock()
			_, active := s.active[ref]
			s.mu.Unlock()
			if err := visit(media.LocalEntry{Kind: kind, Ref: ref, Active: active && kind != "source"}); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
	}
}

// ClearTransient removes plaintext staging and unfinished drafts on key loss.
// Committed ciphertext is always retained for explicit reconciliation/reset.
func (s *Store) ClearTransient(ctx context.Context) error {
	return s.Walk(ctx, func(e media.LocalEntry) error {
		if e.Kind == "object" {
			return nil
		}
		return s.RemoveEntry(ctx, e)
	})
}
