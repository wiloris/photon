package dispatcher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"time"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	"github.com/wiloris/photon/photon-core/adapters/mediafs"
	"github.com/wiloris/photon/photon-core/ports"
	photonpb "github.com/wiloris/photon/photon-core/protobuf"
	"github.com/wiloris/photon/photon-core/services/media"
	"github.com/wiloris/photon/photon-core/services/session"
)

type LocalMediaConfig struct {
	Enabled     bool   `json:"enabled"`
	BudgetBytes uint64 `json:"budget_bytes"`
	MaxSources  int    `json:"max_sources"`
	MaxRecords  int    `json:"max_records"`
}

func (c LocalMediaConfig) limits() media.LocalLimits {
	l := media.DefaultLocalLimits()
	if c.BudgetBytes != 0 {
		l.Bytes = c.BudgetBytes
	}
	if c.MaxSources != 0 {
		l.Sources = c.MaxSources
	}
	if c.MaxRecords != 0 {
		l.Records = c.MaxRecords
	}
	return l
}
func (c LocalMediaConfig) validate(cfg Config) error {
	if !c.Enabled {
		return nil
	}
	if !c.limits().Valid() || cfg.Storage != nil || !filepath.IsAbs(cfg.StoragePath) || !cfg.E2EE.enabled() {
		return errors.New("dispatcher: media requires owned file storage, E2EE and valid local limits")
	}
	return nil
}
func isMediaSourceAction(a int32) bool {
	return a >= int32(photonpb.Action_ACTION_LOCAL_MEDIA_SOURCE_CREATE) && a <= int32(photonpb.Action_ACTION_LOCAL_MEDIA_SOURCE_CANCEL)
}

// The bbolt lock of StoragePath owns this root too. No second composition may
// point a different database at these derived directories. Called under e2eeMu
// (or during New, before the instance is exposed).
func (d *Dispatcher) openLocalMedia() {
	d.localMediaErr = nil
	root := d.cfg.StoragePath + ".media"
	if err := mediafs.EnsureDirectory(root); err != nil {
		d.localMediaErr = err
		return
	}
	// Validate the parent before creating its account directory.
	parent, err := mediafs.Open(root)
	if err != nil {
		d.localMediaErr = err
		return
	}
	parent.Close()
	sum := sha256.Sum256([]byte(d.e2eeAt.Account))
	root = filepath.Join(root, hex.EncodeToString(sum[:]))
	if err = mediafs.EnsureDirectory(root); err != nil {
		d.localMediaErr = err
		return
	}
	objects, err := mediafs.Open(root)
	if err != nil {
		d.localMediaErr = err
		return
	}
	d.localObjects = objects
	p, err := media.NewPreparation(d.ctx, d.st, objects, aesgcm.New(), d.e2eeKey, d.e2eeAt.Account, media.DefaultMaxCipherBytes)
	if err == nil {
		err = p.SetBudget(d.ctx, d.cfg.Media.limits().Bytes)
		if err == nil {
			err = p.Recover(d.ctx)
		}
	}
	if err != nil {
		if p != nil {
			p.Close()
		}
		// Key loss/reset never leaves an abandoned plaintext source exposed.
		if cleanupErr := objects.ClearTransient(d.ctx); cleanupErr != nil {
			err = cleanupErr
		}
		d.localMediaErr = err
		return
	}
	d.mediaViews, err = media.NewViews(filepath.Join(d.cfg.StoragePath+".media", "views"), media.DefaultMaxCipherBytes, 10*time.Minute)
	if err != nil {
		p.Close()
		d.localMediaErr = err
		return
	}
	d.localMedia = p
	d.e2ee.SetMediaTasks(p)
}
func (d *Dispatcher) closeLocalMedia() error {
	var viewErr error
	if d.mediaViews != nil {
		viewErr = d.mediaViews.Close()
		d.mediaViews = nil
	}
	if d.mediaWorker != nil {
		d.mediaWorker.Close()
		d.mediaWorker = nil
	}
	if d.localMedia != nil {
		d.localMedia.Close()
		d.localMedia = nil
	}
	var err error
	if d.localObjects != nil {
		err = d.localObjects.ClearTransient(context.Background())
		if closeErr := d.localObjects.Close(); err == nil {
			err = closeErr
		}
		d.localObjects = nil
	}
	return errors.Join(err, viewErr)
}

func (d *Dispatcher) mediaSourceAction(ctx context.Context, action int32, payload []byte) ([]byte, error) {
	// This lock also serializes source IO with identity replacement and reset.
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
	var out any
	var err error
	if action == int32(photonpb.Action_ACTION_LOCAL_MEDIA_SOURCE_CREATE) {
		var req struct {
			Version uint32 `json:"version"`
			ID      string `json:"request_id"`
			Name    string `json:"name"`
			MIME    string `json:"mime"`
			Size    uint64 `json:"size"`
		}
		if err = decodeRequest(payload, &req); err != nil {
			return nil, err
		}
		if req.Version != 1 {
			return reject("unsupported_media_version")
		}
		out, err = d.localMedia.CreateSource(ctx, media.PrepareRequest{ID: req.ID, Name: req.Name, MIME: req.MIME, Size: req.Size}, d.cfg.Media.limits())
	} else {
		var req struct {
			Version uint32 `json:"version"`
			ID      string `json:"source_id"`
		}
		if err = decodeRequest(payload, &req); err != nil {
			return nil, err
		}
		if req.Version != 1 {
			return reject("unsupported_media_version")
		}
		switch action {
		case int32(photonpb.Action_ACTION_LOCAL_MEDIA_SOURCE_COMMIT):
			out, err = d.localMedia.CommitSource(ctx, req.ID)
		case int32(photonpb.Action_ACTION_LOCAL_MEDIA_SOURCE_STATUS):
			out, err = d.localMedia.SourceStatus(ctx, req.ID)
		case int32(photonpb.Action_ACTION_LOCAL_MEDIA_SOURCE_CANCEL):
			out, err = d.localMedia.CancelSource(ctx, req.ID)
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return reject(localMediaCode(err))
	}
	return okEnvelope(out)
}
func localMediaCode(err error) string {
	switch {
	case errors.Is(err, media.ErrQuota):
		return "media_quota"
	case errors.Is(err, media.ErrPreparationConflict):
		return "idempotency_conflict"
	case errors.Is(err, media.ErrSourceState):
		return "media_source_closed"
	case errors.Is(err, media.ErrSourceSize):
		return "media_source_size"
	case errors.Is(err, media.ErrPreparation):
		return "invalid_request"
	case errors.Is(err, media.ErrLocalDisabled), errors.Is(err, media.ErrSecretRecord):
		return "media_local_state_unavailable"
	case errors.Is(err, media.ErrLocalData):
		return "media_local_data_lost"
	case errors.Is(err, ports.ErrNotFound):
		return "media_source_not_found"
	default:
		return "media_unavailable"
	}
}
