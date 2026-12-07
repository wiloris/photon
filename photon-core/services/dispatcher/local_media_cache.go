package dispatcher

import (
	"context"
	"errors"

	photonpb "github.com/wiloris/photon/photon-core/protobuf"
	"github.com/wiloris/photon/photon-core/services/e2eeclient"
	"github.com/wiloris/photon/photon-core/services/media"
	"github.com/wiloris/photon/photon-core/services/session"
)

const actionLocalMediaCacheFetch = int32(photonpb.Action_ACTION_LOCAL_MEDIA_CACHE_FETCH)

func (d *Dispatcher) mediaCacheAction(ctx context.Context, action int32, payload []byte) ([]byte, error) {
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
		Seq     uint64 `json:"mls_seq"`
		ID      string `json:"media_id"`
		Pin     *bool  `json:"pinned"`
	}
	if err := decodeRequest(payload, &req); err != nil {
		return nil, err
	}
	if req.Version != 1 {
		return reject("unsupported_media_version")
	}
	if req.Conv == "" || len(req.Conv) > 512 || req.Seq == 0 || req.ID == "" || len(req.ID) > 512 {
		return reject("invalid_request")
	}
	var out any
	var err error
	switch photonpb.Action(action) {
	case photonpb.Action_ACTION_LOCAL_MEDIA_CACHE_EVICT:
		err = d.e2ee.EvictMediaCache(ctx, req.Conv, req.Seq, req.ID, d.localMedia)
		out = media.CacheSnapshot{State: "missing"}
	case photonpb.Action_ACTION_LOCAL_MEDIA_CACHE_PIN:
		if req.Pin == nil {
			return reject("invalid_request")
		}
		err = d.e2ee.PinMediaCache(ctx, req.Conv, req.Seq, req.ID, d.localMedia, *req.Pin)
		if err == nil {
			out, err = d.e2ee.MediaCacheStatus(ctx, req.Conv, req.Seq, req.ID, d.localMedia)
		}
	case photonpb.Action_ACTION_LOCAL_MEDIA_CACHE_STATUS:
		out, err = d.e2ee.MediaCacheStatus(ctx, req.Conv, req.Seq, req.ID, d.localMedia)
	case photonpb.Action_ACTION_LOCAL_MEDIA_CACHE_FETCH:
		var state media.CacheSnapshot
		state, err = d.e2ee.MediaCacheStatus(ctx, req.Conv, req.Seq, req.ID, d.localMedia)
		if err == nil {
			var transport *media.Client
			if state.State != "ready" {
				if d.sess == nil {
					return nil, ErrNoEndpoint
				}
				if err := d.ensureReady(ctx); err != nil {
					return nil, err
				}
				transport = media.New(d.sess)
			}
			out, err = d.e2ee.FetchMediaCache(ctx, req.Conv, req.Seq, req.ID, transport, d.localMedia)
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, e2eeclient.ErrMediaUnavailable) {
			return reject("media_attachment_unavailable")
		}
		var rejected *media.Rejection
		if errors.As(err, &rejected) {
			return reject(rejected.Code)
		}
		return reject(localMediaCode(err))
	}
	return okEnvelope(out)
}
