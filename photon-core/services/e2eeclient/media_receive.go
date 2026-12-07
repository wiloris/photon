package e2eeclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
	"github.com/wiloris/photon/photon-core/services/media"
)

// ReceiveMedia is an internal verified export into a trusted sink, not a viewer
// lease. objects must be an exclusively owned download scratch root, separate
// from Preparation recovery/GC. No IO occurs inside the Receive transaction. The authenticated record
// and binding determine the descriptor; server metadata never supplies a key.
func (c *Client) ReceiveMedia(ctx context.Context, conv string, seq uint64, id string, transport *media.Client, objects media.ObjectStore, crypto ports.Crypto, dst io.Writer) error {
	desc, err := c.mediaDescriptor(ctx, conv, seq, id)
	if err != nil {
		return err
	}
	draft, err := objects.Create(ctx)
	if err != nil {
		return err
	}
	defer draft.Abort()
	info, err := transport.ConvDownload(ctx, id, &boundedCipherSink{dst: draft, left: desc.CipherSize})
	if err != nil {
		return err
	}
	if info.Size != int64(desc.CipherSize) || info.SHA256 != hex.EncodeToString(desc.CipherHash) {
		return media.ErrIntegrity
	}
	ref, err := draft.Commit(ctx)
	if err != nil {
		return err
	}
	defer objects.Remove(context.Background(), ref)
	f, err := objects.Open(ctx, ref)
	if err != nil {
		return err
	}
	defer f.Close()
	// Authenticate all ciphertext and AEAD frames BEFORE exposing any plaintext.
	if err := attach.Open(ctx, crypto, *desc, io.NewSectionReader(f, 0, int64(desc.CipherSize)), io.Discard); err != nil {
		return err
	}
	return attach.Open(ctx, crypto, *desc, io.NewSectionReader(f, 0, int64(desc.CipherSize)), dst)
}

type boundedCipherSink struct {
	dst  io.Writer
	left uint64
}

func (w *boundedCipherSink) Write(b []byte) (int, error) {
	if uint64(len(b)) > w.left {
		return 0, media.ErrIntegrity
	}
	n, err := w.dst.Write(b)
	w.left -= uint64(n)
	return n, err
}

var ErrMediaUnavailable = errors.New("e2eeclient: attachment unavailable")

// mediaDescriptor always checks the current authenticated binding and message
// visibility. A cache record is never authority to release an attachment.
func (c *Client) mediaDescriptor(ctx context.Context, conv string, seq uint64, id string) (*attach.Descriptor, error) {
	if seq == 0 {
		return nil, errors.New("e2eeclient: invalid message sequence")
	}
	ms, err := c.svc.Messages(ctx, conv, seq-1, 1)
	if err != nil {
		return nil, err
	}
	if len(ms) != 1 || ms[0].Seq != seq || ms[0].View().Status != "available" {
		return nil, ErrMediaUnavailable
	}
	app, err := media.DecodeApplication(ms[0].Text, media.DefaultMaxCipherBytes)
	if err != nil {
		return nil, err
	}
	var desc *attach.Descriptor
	for _, a := range app.Attachments {
		for _, r := range a.Representations {
			if r.MediaID == id {
				d := r.Descriptor
				desc = &d
			}
		}
	}
	if desc == nil {
		return nil, ErrMediaUnavailable
	}

	return desc, nil
}

// ReceiveMediaCached reuses verified durable ciphertext. Descriptor and keys
// are read from the protected message each time, not copied into cache metadata.
func (c *Client) ReceiveMediaCached(ctx context.Context, conv string, seq uint64, id string, transport *media.Client, prep *media.Preparation, dst io.Writer) error {
	if _, err := c.FetchMediaCache(ctx, conv, seq, id, transport, prep); err != nil {
		return err
	}
	d, err := c.mediaDescriptor(ctx, conv, seq, id)
	if err != nil {
		return err
	}
	return prep.ExportCached(ctx, mediaCacheID(conv, seq, id), *d, dst)
}

// FetchMediaCache stores and authenticates ciphertext without plaintext export.
func (c *Client) FetchMediaCache(ctx context.Context, conv string, seq uint64, id string, transport *media.Client, prep *media.Preparation) (media.CacheSnapshot, error) {
	d, err := c.mediaDescriptor(ctx, conv, seq, id)
	if err != nil {
		return media.CacheSnapshot{}, err
	}
	key := mediaCacheID(conv, seq, id)
	err = prep.CacheCiphertext(ctx, key, *d, media.DefaultCacheBytes, func(w io.Writer) error {
		if transport == nil {
			return media.ErrLocalData
		}
		info, err := transport.ConvDownload(ctx, id, &downloadProgress{ctx: ctx, dst: w})
		if err != nil {
			return err
		}
		if info.Size != int64(d.CipherSize) || info.SHA256 != hex.EncodeToString(d.CipherHash) {
			return media.ErrIntegrity
		}
		return nil
	})
	if err != nil {
		return media.CacheSnapshot{}, err
	}
	// Network IO is outside Receive transactions. Recheck visibility after IO.
	_, err = c.mediaDescriptor(ctx, conv, seq, id)
	if err != nil {
		_ = prep.EvictCached(ctx, key)
		return media.CacheSnapshot{}, err
	}
	return c.MediaCacheStatus(ctx, conv, seq, id, prep)
}
func mediaCacheID(conv string, seq uint64, id string) string {
	b, _ := json.Marshal([]any{conv, seq, id})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// PinMediaCache changes retention only for an authenticated available attachment.
func (c *Client) PinMediaCache(ctx context.Context, conv string, seq uint64, id string, prep *media.Preparation, pin bool) error {
	if _, err := c.mediaDescriptor(ctx, conv, seq, id); err != nil {
		return err
	}
	return prep.PinCached(ctx, mediaCacheID(conv, seq, id), pin)
}

// EvictMediaCache never needs a live descriptor: it must also work after deletion.
func (c *Client) EvictMediaCache(ctx context.Context, conv string, seq uint64, id string, prep *media.Preparation) error {
	return prep.EvictCached(ctx, mediaCacheID(conv, seq, id))
}

func (c *Client) MediaCacheStatus(ctx context.Context, conv string, seq uint64, id string, prep *media.Preparation) (media.CacheSnapshot, error) {
	d, err := c.mediaDescriptor(ctx, conv, seq, id)
	if err != nil {
		return media.CacheSnapshot{}, err
	}
	return prep.CachedStatus(ctx, mediaCacheID(conv, seq, id), *d)
}

type downloadProgress struct {
	ctx context.Context
	dst io.Writer
}

func (w *downloadProgress) Write(b []byte) (int, error) {
	n, err := w.dst.Write(b)
	if n > 0 {
		media.ReportTransferProgress(w.ctx, uint64(n))
	}
	return n, err
}

// The encrypted tombstone is the durable cleanup authority. Existing full-feed
// Sync revisits it after restart/failure; no separate queue or ratchet mutation.
func (c *Client) applyTombstone(ctx context.Context, conv string, seq uint64) error {
	if err := c.svc.Skip(ctx, conv, seq); err != nil {
		return err
	}
	if c.mediaTasks == nil {
		return nil
	}
	messages, err := c.svc.Messages(ctx, conv, seq-1, 1)
	if err != nil {
		return err
	}
	if len(messages) != 1 || messages[0].Seq != seq || !messages[0].Deleted {
		return ErrMediaUnavailable
	}
	for _, id := range messages[0].Binding.MediaIDs {
		if err := c.EvictMediaCache(ctx, conv, seq, id, c.mediaTasks); err != nil {
			return err
		}
	}
	return nil
}
