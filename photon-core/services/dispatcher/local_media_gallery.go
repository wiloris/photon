package dispatcher

import (
	"context"
	"errors"

	"github.com/wiloris/photon/photon-core/services/media"
	"github.com/wiloris/photon/photon-core/services/session"
)

func (d *Dispatcher) mediaGalleryAction(ctx context.Context, payload []byte) ([]byte, error) {
	d.e2eeMu.Lock()
	defer d.e2eeMu.Unlock()
	reject := func(code string) ([]byte, error) { return envelope(session.Response{OK: false, Error: code}) }
	if !d.cfg.Media.Enabled {
		return reject("media_not_configured")
	}
	if d.e2ee == nil {
		return reject("e2ee_not_set_up")
	}
	if d.localMediaErr != nil {
		return reject(localMediaCode(d.localMediaErr))
	}
	if d.localMedia == nil {
		return reject("media_unavailable")
	}
	var req struct {
		Version uint32 `json:"version"`
		Conv    string `json:"conversation_id"`
		Cursor  string `json:"cursor"`
		Limit   int    `json:"limit"`
	}
	if err := decodeRequest(payload, &req); err != nil {
		return nil, err
	}
	if req.Version != 1 {
		return reject("unsupported_media_version")
	}
	if req.Limit == 0 {
		req.Limit = 50
	}
	page, err := d.localMedia.GalleryPage(ctx, req.Conv, req.Cursor, req.Limit, d.e2ee.Service().GallerySource(req.Conv))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, media.ErrGalleryCursor) {
			return reject("media_gallery_cursor_invalid")
		}
		return reject(localMediaCode(err))
	}
	return okEnvelope(page)
}
