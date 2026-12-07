package e2eeclient

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/media"
)

// ClientMsgID is the local operation ID; downloads never create PendingSend.
type MediaDownloadRequest struct {
	ConversationID string `json:"conversation_id"`
	ClientMsgID    string `json:"client_msg_id"`
	MLSSeq         uint64 `json:"mls_seq"`
	MediaID        string `json:"media_id"`
}

func (c *Client) ValidateMediaDownload(ctx context.Context, r MediaDownloadRequest) (uint64, error) {
	if r.ClientMsgID == "" || len(r.ClientMsgID) > 128 || len(r.ConversationID) > 128 {
		return 0, media.ErrPreparation
	}
	d, err := c.mediaDescriptor(ctx, r.ConversationID, r.MLSSeq, r.MediaID)
	if err != nil {
		return 0, err
	}
	return d.CipherSize, nil
}
func (c *Client) executeMediaDownload(ctx context.Context, t media.Task, p *media.Preparation, transport *media.Client) (media.TaskResult, error) {
	var r MediaDownloadRequest
	if json.Unmarshal(t.Request, &r) != nil || r.ConversationID != t.ConversationID || r.ClientMsgID != t.ClientMsgID {
		return media.TaskResult{}, media.ErrSecretRecord
	}
	// Cancellation never evicts a verified cache object another reader may use.
	if t.Desired == "cancel" {
		return media.TaskResult{Phase: "cancelled"}, nil
	}
	if t.Desired == "pause" {
		return media.TaskResult{Phase: "waiting"}, nil
	}
	_, err := c.FetchMediaCache(ctx, r.ConversationID, r.MLSSeq, r.MediaID, transport, p)
	if err == nil {
		return media.TaskResult{Phase: "completed"}, nil
	}
	if ctx.Err() != nil {
		return media.TaskResult{}, ctx.Err()
	}
	if errors.Is(err, ErrMediaUnavailable) || errors.Is(err, ports.ErrNotFound) || errors.Is(err, media.ErrIntegrity) || errors.Is(err, media.ErrSecretRecord) || errors.Is(err, media.ErrLocalData) || errors.Is(err, media.ErrQuota) {
		return media.TaskResult{Phase: "failed", Code: "download_unavailable"}, nil
	}
	var rejected *media.Rejection
	if errors.As(err, &rejected) {
		return media.TaskResult{Phase: "failed", Code: "download_rejected"}, nil
	}
	return media.TaskResult{}, err
}
