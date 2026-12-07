package e2eeclient

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/media"
)

// MediaSendRequest contains only source identities and presentation metadata,
// never keys, paths, remote refs or descriptors supplied by the SDK.
type MediaSendRequest struct {
	RetryOf        string                  `json:"retry_of,omitempty"`
	ConversationID string                  `json:"conversation_id"`
	ClientMsgID    string                  `json:"client_msg_id"`
	Text           string                  `json:"text"`
	Attachments    []MediaSourceAttachment `json:"attachments"`
}
type MediaSourceAttachment struct {
	ID              string                      `json:"id"`
	Category        string                      `json:"category"`
	Representations []MediaSourceRepresentation `json:"representations"`
}
type MediaSourceRepresentation struct {
	SourceID string `json:"source_id"`
	Role     string `json:"role"`
}

// SendMedia composes existing preparation, whole-object transport and the sole
// E2EE PendingSend. After staging, retries never inspect source or upload again.
func (c *Client) SendMedia(ctx context.Context, req MediaSendRequest, prep *media.Preparation, transport *media.Client) (SendResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if req.ConversationID == "" || req.ClientMsgID == "" {
		return SendResult{}, media.ErrApplication
	}
	request, err := json.Marshal(req)
	if err != nil {
		return SendResult{}, err
	}
	if len(request) > media.MaxApplicationBytes {
		return SendResult{}, media.ErrApplication
	}
	conv, key := req.ConversationID, req.ClientMsgID
	if p, seq, found, err := c.svc.SavedApplication(ctx, conv, key, request); err != nil {
		return SendResult{}, err
	} else if found {
		if seq != 0 {
			return SendResult{MLSSeq: seq}, nil
		}
		return c.deliver(ctx, conv, p)
	}
	if c.mediaTasks != nil {
		allowed, err := c.mediaTasks.TaskMaySend(ctx, req.ConversationID, req.ClientMsgID)
		if err != nil {
			return SendResult{}, err
		}
		if !allowed {
			return SendResult{}, media.ErrTaskState
		}
	}
	if req.RetryOf != "" {
		previous, err := c.svc.PendingSends(ctx, conv)
		if err != nil {
			return SendResult{}, err
		}
		allowed := false
		for _, p := range previous {
			if p.Key == req.RetryOf && p.Key != key && p.Version == 1 && (p.Failed == "cancelled" || p.Failed == "expired") {
				allowed = true
			}
		}
		if !allowed && c.mediaTasks != nil {
			old, err := c.mediaTasks.GetTask(ctx, media.TaskID(conv, req.RetryOf))
			if err == nil && old.Phase == "cancelled" {
				allowed = true
			}
		}
		if !allowed {
			return SendResult{}, e2ee.ErrPublicationTerminal
		}
	}
	peers, err := c.svc.Peers(ctx, conv)
	if err != nil {
		return SendResult{}, err
	}
	if err := c.syncLocked(ctx, conv, peers); err != nil {
		return SendResult{}, err
	}
	if err := c.peersReady(ctx, conv, peers); err != nil {
		return SendResult{}, err
	}
	// Negotiate before upload: an old server must not receive a new-profile blob.
	var capability struct {
		Version uint32 `json:"version"`
	}
	if err := c.do(ctx, 1318, map[string]any{}, &capability); err != nil {
		return SendResult{}, err
	}
	if capability.Version != 1 {
		return SendResult{}, errors.New("e2eeclient: media publication unsupported")
	}
	app, err := preparedApplication(ctx, req, prep)
	if err != nil {
		return SendResult{}, err
	}
	for _, a := range req.Attachments {
		for _, r := range a.Representations {
			var err error
			if req.RetryOf == "" {
				err = prep.ClaimPublication(ctx, r.SourceID, conv, key)
			} else {
				err = prep.ClaimPublicationAfterFailure(ctx, r.SourceID, conv, key, req.RetryOf)
			}
			if err != nil {
				return SendResult{}, err
			}
		}
	}
	for i, a := range req.Attachments {
		for j, r := range a.Representations {
			rep, err := transport.UploadPrepared(ctx, prep, conv, r.SourceID)
			if err != nil {
				return SendResult{}, err
			}
			rep.Role = r.Role
			app.Attachments[i].Representations[j] = rep
		}
	}
	raw, err := media.EncodeApplication(app, media.DefaultMaxCipherBytes)
	if err != nil {
		return SendResult{}, err
	}
	taskID := ""
	if c.mediaTasks != nil {
		task, err := c.mediaTasks.GetTask(ctx, media.TaskID(conv, key))
		if err == nil {
			taskID = task.ID
		} else if !errors.Is(err, ports.ErrNotFound) {
			return SendResult{}, err
		}
	}
	p, err := c.svc.StageMediaTaskApplication(ctx, conv, key, raw, request, taskID)
	if err != nil {
		return SendResult{}, err
	}
	return c.deliver(ctx, conv, p)
}

// ValidateMediaTask performs source/shape validation before journaling Start.
func ValidateMediaTask(ctx context.Context, req MediaSendRequest, prep *media.Preparation) (uint64, error) {
	if !e2ee.ValidPublicationIdentity(req.ConversationID, req.ClientMsgID) {
		return 0, media.ErrApplication
	}
	app, err := preparedApplication(ctx, req, prep)
	if err != nil {
		return 0, err
	}
	var total uint64
	for _, a := range app.Attachments {
		for _, r := range a.Representations {
			total += r.Descriptor.CipherSize
		}
	}
	return total, nil
}
func preparedApplication(ctx context.Context, req MediaSendRequest, prep *media.Preparation) (media.Application, error) {
	app := media.Application{Major: 1, Text: req.Text}
	seen := map[string]bool{}
	for _, a := range req.Attachments {
		item := media.ApplicationAttachment{ID: a.ID, Category: a.Category}
		for _, r := range a.Representations {
			if seen[r.SourceID] {
				return media.Application{}, media.ErrApplication
			}
			seen[r.SourceID] = true
			p, err := prep.Lookup(ctx, r.SourceID)
			if err != nil {
				return media.Application{}, err
			}
			if r.Role == "original" {
				item.Name = p.Request.Name
				item.MIME = p.Request.MIME
			}
			item.Representations = append(item.Representations, media.ApplicationRepresentation{Role: r.Role, MediaID: r.SourceID, Profile: p.Profile, Descriptor: p.Descriptor})
		}
		app.Attachments = append(app.Attachments, item)
	}
	if len(app.Attachments) == 0 {
		return media.Application{}, media.ErrApplication
	}
	if _, err := media.EncodeApplication(app, media.DefaultMaxCipherBytes); err != nil {
		return media.Application{}, err
	}
	return app, nil
}
