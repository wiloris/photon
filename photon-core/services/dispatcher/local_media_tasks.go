package dispatcher

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2eeclient"
	"github.com/wiloris/photon/photon-core/services/media"
	"github.com/wiloris/photon/photon-core/services/session"
)

// Called under e2eeMu after New: constructors never initiate network IO. Start,
// Resume, control or explicit RUN activates recovery of persisted runnable tasks.
func (d *Dispatcher) startMediaWorker() {
	if d.mediaWorker != nil {
		return
	}
	cl, p := d.e2ee, d.localMedia
	d.mediaWorker = media.NewWorker(d.ctx, p, func(ctx context.Context, task media.Task) (media.TaskResult, error) {
		ctx, cancel := context.WithTimeout(ctx, mediaTransferTimeout)
		defer cancel()
		var transport *media.Client
		needsNetwork := task.Desired == "run"
		if needsNetwork && task.Kind == "download" {
			var req e2eeclient.MediaDownloadRequest
			if json.Unmarshal(task.Request, &req) != nil {
				return media.TaskResult{Phase: "failed", Code: "local_state_unavailable"}, nil
			}
			state, err := cl.MediaCacheStatus(ctx, req.ConversationID, req.MLSSeq, req.MediaID, p)
			if err != nil || state.State == "ready" {
				needsNetwork = false
			}
		}
		if needsNetwork {
			if d.sess == nil {
				return media.TaskResult{}, ErrNoEndpoint
			}
			if err := d.ensureReady(ctx); err != nil {
				return media.TaskResult{}, err
			}
			transport = media.New(d.sess)
		}
		return cl.ExecuteMediaTask(ctx, task, p, transport)
	})
}
func (d *Dispatcher) mediaTaskAction(ctx context.Context, action int32, payload []byte) ([]byte, error) {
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
	if action == 888 {
		var req struct {
			Version uint32 `json:"version"`
			e2eeclient.MediaDownloadRequest
		}
		if err := decodeRequest(payload, &req); err != nil {
			return nil, err
		}
		if req.Version != 1 {
			return reject("unsupported_media_version")
		}
		out, err = d.startMediaDownload(ctx, req.MediaDownloadRequest)
	} else if action == 876 {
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
		out, err = d.startMediaTask(ctx, req.MediaSendRequest)
	} else {
		var req struct {
			Version  uint32 `json:"version"`
			ID       string `json:"task_id"`
			After    string `json:"after"`
			Limit    int    `json:"limit"`
			Revision uint64 `json:"expected_revision"`
			NewKey   string `json:"client_msg_id"`
		}
		if err := decodeRequest(payload, &req); err != nil {
			return nil, err
		}
		if req.Version != 1 {
			return reject("unsupported_media_version")
		}
		switch action {
		case 877, 878, 879:
			if req.Revision == 0 {
				return reject("invalid_request")
			}
			d.startMediaWorker()
			desired := map[int32]string{877: "pause", 878: "run", 879: "cancel"}[action]
			out, err = d.mediaWorker.ControlAt(ctx, req.ID, desired, req.Revision)
		case 880:
			var old media.Task
			old, err = d.localMedia.GetTask(ctx, req.ID)
			if err == nil && old.Kind == "download" {
				if !old.Terminal() || req.NewKey == "" || req.NewKey == old.ClientMsgID {
					err = media.ErrTaskState
				} else {
					var retry e2eeclient.MediaDownloadRequest
					if json.Unmarshal(old.Request, &retry) != nil {
						err = media.ErrSecretRecord
					} else {
						retry.ClientMsgID = req.NewKey
						out, err = d.startMediaDownload(ctx, retry)
					}
				}
				break
			}
			if err == nil {
				if !(old.Phase == "cancelled" || (old.Phase == "failed" && old.Error == "publication_terminal")) || req.NewKey == "" || req.NewKey == old.ClientMsgID {
					err = media.ErrTaskState
				} else {
					var retry e2eeclient.MediaSendRequest
					if json.Unmarshal(old.Request, &retry) != nil {
						err = media.ErrSecretRecord
					} else {
						retry.RetryOf = retry.ClientMsgID
						retry.ClientMsgID = req.NewKey
						out, err = d.startMediaTask(ctx, retry)
					}
				}
			}
		case 881:
			var task media.Task
			task, err = d.localMedia.GetTask(ctx, req.ID)
			out = task.TaskSnapshot
		case 882:
			out, err = d.localMedia.ListTasks(ctx, req.After, req.Limit)
		case 883:
			d.startMediaWorker()
			d.mediaWorker.Wake()
			out = map[string]bool{"running": true}
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, media.ErrTaskGeneration) {
			return reject("media_task_conflict")
		}
		if errors.Is(err, media.ErrTaskState) {
			return reject("media_task_state")
		}
		if errors.Is(err, ports.ErrNotFound) {
			return reject("media_task_not_found")
		}
		return reject(localMediaCode(err))
	}
	return okEnvelope(out)
}
func (d *Dispatcher) startMediaTask(ctx context.Context, req e2eeclient.MediaSendRequest) (media.TaskSnapshot, error) {
	request, err := json.Marshal(req)
	if err != nil {
		return media.TaskSnapshot{}, err
	}
	// Idempotent Start never re-reads source bytes after the operation exists.
	if old, err := d.localMedia.GetTask(ctx, media.TaskID(req.ConversationID, req.ClientMsgID)); err == nil {
		if !bytes.Equal(old.Request, request) {
			return media.TaskSnapshot{}, media.ErrPreparationConflict
		}
		d.startMediaWorker()
		d.mediaWorker.Wake()
		return old.TaskSnapshot, nil
	} else if !errors.Is(err, ports.ErrNotFound) {
		return media.TaskSnapshot{}, err
	}
	total, err := e2eeclient.ValidateMediaTask(ctx, req, d.localMedia)
	if err != nil {
		return media.TaskSnapshot{}, err
	}
	out, err := d.localMedia.StartTask(ctx, req.ConversationID, req.ClientMsgID, request, total)
	if err == nil {
		d.startMediaWorker()
		d.mediaWorker.Wake()
	}
	return out, err
}

func (d *Dispatcher) startMediaDownload(ctx context.Context, req e2eeclient.MediaDownloadRequest) (media.TaskSnapshot, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return media.TaskSnapshot{}, err
	}
	if old, err := d.localMedia.GetTask(ctx, media.DownloadTaskID(req.ConversationID, req.ClientMsgID)); err == nil {
		if !bytes.Equal(old.Request, raw) {
			return media.TaskSnapshot{}, media.ErrPreparationConflict
		}
		d.startMediaWorker()
		d.mediaWorker.Wake()
		return old.TaskSnapshot, nil
	} else if !errors.Is(err, ports.ErrNotFound) {
		return media.TaskSnapshot{}, err
	}
	total, err := d.e2ee.ValidateMediaDownload(ctx, req)
	if err != nil {
		return media.TaskSnapshot{}, err
	}
	out, err := d.localMedia.StartDownloadTask(ctx, req.ConversationID, req.ClientMsgID, raw, total)
	if err == nil {
		d.startMediaWorker()
		d.mediaWorker.Wake()
	}
	return out, err
}
