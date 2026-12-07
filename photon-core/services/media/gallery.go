package media

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/wiloris/photon/photon-core/ports"
)

const GalleryBatchSize = 100

var ErrGalleryCursor = errors.New("media: invalid gallery cursor")

type GalleryEntry struct {
	Seq      uint64   `json:"mls_seq"`
	Ordinal  int      `json:"ordinal"`
	ID       string   `json:"id"`
	Category string   `json:"category"`
	Name     string   `json:"name"`
	MIME     string   `json:"mime"`
	MediaIDs []string `json:"media_ids"`
}

func (GalleryEntry) String() string     { return "media.GalleryEntry{redacted}" }
func (e GalleryEntry) GoString() string { return e.String() }

type GalleryPage struct {
	Entries      []GalleryEntry `json:"entries"`
	Next         string         `json:"next,omitempty"`
	Indexing     bool           `json:"indexing"`
	HistoryScope string         `json:"history_scope"`
}
type GalleryBatch struct {
	Revision, Generation, After uint64
	More                        bool
	Entries                     []GalleryEntry
}

// Source executes in the same Storage transaction as projection/checkpoint.
// With limit=0 it returns only revision and rebuild generation.
type GallerySource func(context.Context, ports.ReadTx, uint64, int) (GalleryBatch, error)
type galleryCheckpoint struct {
	Generation, After uint64
	Cleaning          bool
}
type galleryCursor struct {
	Revision, Seq uint64
	Ordinal       int
}

func galleryPosition(seq uint64, ordinal int) string { return fmt.Sprintf("%020d/%02d", seq, ordinal) }
func (p *Preparation) gallerySeal(ctx context.Context, key string, v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, ErrSecretRecord
	}
	defer clear(b)
	return p.crypto.Encrypt(ctx, p.key, b, []byte(Namespace+"/gallery/v1/"+key))
}
func (p *Preparation) galleryOpen(ctx context.Context, key string, b []byte, v any) error {
	if len(b) > 16<<10 {
		return ErrSecretRecord
	}
	raw, err := p.crypto.Decrypt(ctx, p.key, b, []byte(Namespace+"/gallery/v1/"+key))
	if err != nil {
		return ErrSecretRecord
	}
	defer clear(raw)
	if json.Unmarshal(raw, v) != nil {
		return ErrSecretRecord
	}
	return nil
}
func (p *Preparation) galleryPut(ctx context.Context, tx ports.WriteTx, key string, v any) error {
	b, err := p.gallerySeal(ctx, key, v)
	if err != nil {
		return err
	}
	return tx.Put(Namespace, []byte(key), b)
}

// GalleryPage advances bounded rebuild work and reads a consistent page. It
// never returns rows from an obsolete generation. Account reset/Close is fenced
// by the same locks and Storage transactions as other media operations.
func (p *Preparation) GalleryPage(ctx context.Context, conv, cursor string, limit int, source GallerySource) (GalleryPage, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := GalleryPage{Entries: []GalleryEntry{}, HistoryScope: "local_device"}
	if err := p.active(ctx); err != nil {
		return out, err
	}
	if conv == "" || len(conv) > 128 || strings.ContainsAny(conv, "/\x00") || limit < 1 || limit > 100 || source == nil {
		return out, ErrPreparation
	}
	root := p.scope + "/gallery/" + TaskID(conv, "gallery") + "/"
	rows := root + "rows/"
	checkpoint := root + "checkpoint"
	var cur galleryCursor
	if cursor != "" {
		if len(cursor) > 1024 {
			return out, ErrGalleryCursor
		}
		b, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil || p.galleryOpen(ctx, root+"cursor", b, &cur) != nil || cur.Seq == 0 || cur.Ordinal < 0 || cur.Ordinal >= MaxLogicalAttachments {
			return out, ErrGalleryCursor
		}
	}
	err := p.st.Update(ctx, func(tx ports.WriteTx) error {
		head, err := source(ctx, tx, 0, 0)
		if err != nil {
			return err
		}
		if cursor != "" && cur.Revision != head.Revision {
			return ErrGalleryCursor
		}
		var cp galleryCheckpoint
		b, err := tx.Get(Namespace, []byte(checkpoint))
		if err == nil {
			if err = p.galleryOpen(ctx, checkpoint, b, &cp); err != nil {
				return err
			}
		} else if !errors.Is(err, ports.ErrNotFound) {
			return err
		} else {
			cp.Cleaning = true
		}
		if cp.Generation != head.Generation {
			cp = galleryCheckpoint{Generation: head.Generation, Cleaning: true}
		}
		if cp.Cleaning {
			var keys [][]byte
			stop := errors.New("cleanup batch")
			err := tx.ForEachPrefixFrom(Namespace, []byte(rows), nil, func(k, _ []byte) error {
				if len(keys) == GalleryBatchSize {
					return stop
				}
				keys = append(keys, append([]byte(nil), k...))
				return nil
			})
			if err != nil && !errors.Is(err, stop) {
				return err
			}
			for _, k := range keys {
				if err := tx.Delete(Namespace, k); err != nil {
					return err
				}
			}
			cp.Cleaning = errors.Is(err, stop)
			if len(keys) > 0 {
				out.Indexing = true
				return p.galleryPut(ctx, tx, checkpoint, cp)
			}
		}
		batch, err := source(ctx, tx, cp.After, GalleryBatchSize)
		if err != nil {
			return err
		}
		if batch.Revision != head.Revision || batch.Generation != head.Generation || len(batch.Entries) > GalleryBatchSize*MaxLogicalAttachments {
			return ErrSecretRecord
		}
		for _, e := range batch.Entries {
			if e.Seq <= cp.After || e.Seq > batch.After || e.Ordinal < 0 || e.Ordinal >= MaxLogicalAttachments {
				return ErrSecretRecord
			}
			if err := p.galleryPut(ctx, tx, rows+galleryPosition(e.Seq, e.Ordinal), e); err != nil {
				return err
			}
		}
		if batch.After > cp.After {
			cp.After = batch.After
		}
		if err := p.galleryPut(ctx, tx, checkpoint, cp); err != nil {
			return err
		}
		out.Indexing = batch.More
		var start []byte
		if cursor != "" {
			start = []byte(rows + galleryPosition(cur.Seq, cur.Ordinal))
		}
		stop := errors.New("gallery page")
		more := false
		err = tx.ForEachPrefixFrom(Namespace, []byte(rows), start, func(k, b []byte) error {
			if len(out.Entries) == limit {
				more = true
				return stop
			}
			var e GalleryEntry
			if err := p.galleryOpen(ctx, string(k), b, &e); err != nil {
				return err
			}
			if string(k) != rows+galleryPosition(e.Seq, e.Ordinal) {
				return ErrSecretRecord
			}
			out.Entries = append(out.Entries, e)
			return nil
		})
		if err != nil && !errors.Is(err, stop) {
			return err
		}
		if len(out.Entries) > 0 && (more || out.Indexing) {
			last := out.Entries[len(out.Entries)-1]
			b, err := p.gallerySeal(ctx, root+"cursor", galleryCursor{head.Revision, last.Seq, last.Ordinal})
			if err != nil {
				return err
			}
			out.Next = base64.RawURLEncoding.EncodeToString(b)
		}
		return nil
	})
	if err != nil {
		return GalleryPage{}, err
	}
	return out, nil
}
