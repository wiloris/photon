package dispatcher

import (
	"context"
	"io"

	"github.com/wiloris/photon/photon-core/services/session"
)

func (d *Dispatcher) mediaViewAction(ctx context.Context, action int32, payload []byte) ([]byte, error) {
	d.e2eeMu.Lock()
	defer d.e2eeMu.Unlock()
	reject := func(code string) ([]byte, error) { return envelope(session.Response{OK: false, Error: code}) }
	var req struct {
		Version uint32 `json:"version"`
		Conv    string `json:"conversation_id"`
		Seq     uint64 `json:"mls_seq"`
		ID      string `json:"media_id"`
		ViewID  string `json:"view_id"`
	}
	if err := decodeRequest(payload, &req); err != nil {
		return nil, err
	}
	if req.Version != 1 {
		return reject("unsupported_media_version")
	}
	if !d.cfg.Media.Enabled {
		return reject("media_not_configured")
	}
	if d.e2ee == nil {
		return reject("e2ee_not_set_up")
	}
	if d.localMedia == nil || d.localMediaErr != nil {
		return reject("media_unavailable")
	}
	if action == 891 {
		if d.mediaViews == nil {
			return okEnvelope(map[string]bool{"released": true})
		}
		if err := d.mediaViews.Release(req.ViewID); err != nil {
			return reject(localMediaCode(err))
		}
		return okEnvelope(map[string]bool{"released": true})
	}
	if req.Conv == "" || req.Seq == 0 || req.ID == "" {
		return reject("invalid_request")
	}
	// Viewing is cache-only: use existing download tasks/884 before opening.
	state, err := d.e2ee.MediaCacheStatus(ctx, req.Conv, req.Seq, req.ID, d.localMedia)
	if err != nil {
		return reject("media_attachment_unavailable")
	}
	if state.State != "ready" {
		return reject("media_cache_not_ready")
	}
	if d.mediaViews == nil {
		return reject("media_unavailable")
	}
	out, err := d.mediaViews.Open(ctx, func(w io.Writer) error {
		if err := d.e2ee.ReceiveMediaCached(ctx, req.Conv, req.Seq, req.ID, nil, d.localMedia, w); err != nil {
			return err
		}
		_, err := d.e2ee.MediaCacheStatus(ctx, req.Conv, req.Seq, req.ID, d.localMedia)
		return err
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return reject(localMediaCode(err))
	}
	// No descriptor, key or private path supplied by the server or caller.
	return okEnvelope(out)
}
