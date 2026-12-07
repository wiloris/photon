package media

import (
	"context"
	"io"
)

// ObjectStore owns immutable ciphertext only. References are opaque within one
// account's store. Commit must make bytes durable before returning. A failed
// Commit may leave an orphan, but must never replace an existing object.
// The composition owns the store lifetime and its private root.
type ObjectStore interface {
	Create(context.Context) (ObjectDraft, error)
	Open(context.Context, string) (ObjectReader, error)
	Remove(context.Context, string) error
}

type ObjectReader interface {
	io.Reader
	io.ReaderAt
	io.Closer
	Size() int64
}

type ObjectDraft interface {
	io.Writer
	Commit(context.Context) (string, error)
	// Abort must be called after metadata reconciliation, even after Commit.
	// It releases the draft's GC protection and any unfinished temporary file.
	// It never removes a published object,
	// including when Commit's durability acknowledgement failed.
	Abort() error
}

// LocalStore adds managed plaintext staging and bounded maintenance traversal.
// One composition must exclusively own the root while Recover is running.
// Staging paths are for the trusted platform adapter, never server requests/UI.
type LocalStore interface {
	ObjectStore
	CreateSourceFile(context.Context, string) (string, error)
	OpenSourceFile(context.Context, string) (ObjectReader, error)
	RemoveSourceFile(context.Context, string) error
	Walk(context.Context, func(LocalEntry) error) error
	RemoveEntry(context.Context, LocalEntry) error
}

type LocalEntry struct {
	// Active is captured before the maintenance callback reads metadata.
	// A live draft protects both its temporary and published candidate until
	// Abort, so GC cannot race the filesystem-to-metadata commit window.
	Active bool
	Ref    string
	Kind   string // object, source, draft
}
