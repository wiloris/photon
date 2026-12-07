package dispatcher

import (
	"context"
	"errors"

	photonpb "github.com/wiloris/photon/photon-core/protobuf"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/e2eeclient"
	"github.com/wiloris/photon/photon-core/services/media"
	"github.com/wiloris/photon/photon-core/services/session"
)

const (
	actionLocalMediaSend              = int32(photonpb.Action_ACTION_LOCAL_MEDIA_SEND)
	actionLocalMediaCancelPublication = int32(photonpb.Action_ACTION_LOCAL_MEDIA_CANCEL_PUBLICATION)
)

func (d *Dispatcher) mediaPublicationAction(ctx context.Context, action int32, payload []byte) ([]byte, error) {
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
	var result any
	var err error
	if action == actionLocalMediaCancelPublication {
		var req struct {
			Version uint32 `json:"version"`
			Conv    string `json:"conversation_id"`
			Key     string `json:"client_msg_id"`
		}
		if err := decodeRequest(payload, &req); err != nil {
			return nil, err
		}
		if req.Version != 1 {
			return reject("unsupported_media_version")
		}
		result, err = d.e2ee.CancelApplication(ctx, req.Conv, req.Key)
	} else {
		var req struct {
			Version uint32 `json:"version"`
			e2eeclient.MediaSendRequest
		}
		if err := decodeRequest(payload, &req); err != nil {
			return nil, err
		}
		if req.Version != 1 {
			return reject("unsupported_media_version")
		}
		if d.sess == nil {
			return nil, ErrNoEndpoint
		}
		if err := d.ensureReady(ctx); err != nil {
			return nil, err
		}
		result, err = d.e2ee.SendMedia(ctx, req.MediaSendRequest, d.localMedia, media.New(d.sess))
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, e2ee.ErrPublicationTerminal) {
			return reject("publication_terminal")
		}
		if code := e2eeCode(err); code != "" {
			return reject(code)
		}
		var rejected *media.Rejection
		if errors.As(err, &rejected) {
			return reject(rejected.Code)
		}
		return reject(localMediaCode(err))
	}
	return okEnvelope(result)
}
