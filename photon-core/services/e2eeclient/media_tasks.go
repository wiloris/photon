package e2eeclient

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/media"
)

// SetMediaTasks installs the account-scoped policy for ALL pending resends,
// including Sync invoked outside the worker. Composition calls it before start.
func (c *Client) SetMediaTasks(p *media.Preparation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mediaTasks = p
}

func (c *Client) ExecuteMediaTask(ctx context.Context, task media.Task, prep *media.Preparation, transport *media.Client) (media.TaskResult, error) {
	if task.Kind == "download" {
		return c.executeMediaDownload(ctx, task, prep, transport)
	}
	var req MediaSendRequest
	if json.Unmarshal(task.Request, &req) != nil || req.ConversationID != task.ConversationID || req.ClientMsgID != task.ClientMsgID {
		return media.TaskResult{}, media.ErrSecretRecord
	}
	if task.Desired == "pause" {
		return c.inspectMediaTask(ctx, req, task.Request)
	}
	if task.Desired == "cancel" {
		return c.cancelMediaTask(ctx, req, task.Request)
	}
	result, err := c.SendMedia(ctx, req, prep, transport)
	if errors.Is(err, e2ee.ErrPublicationTerminal) {
		return media.TaskResult{Phase: "failed", Code: "publication_terminal"}, nil
	}
	if errors.Is(err, ports.ErrNotFound) || errors.Is(err, media.ErrSecretRecord) || errors.Is(err, media.ErrLocalData) || errors.Is(err, media.ErrPreparationConflict) || errors.Is(err, e2ee.ErrApplicationConflict) {
		return media.TaskResult{Phase: "failed", Code: "local_state_unavailable"}, nil
	}
	if err != nil {
		return media.TaskResult{}, err
	}
	return media.TaskResult{Phase: "sent", MLSSeq: result.MLSSeq}, nil
}
func (c *Client) cancelMediaTask(ctx context.Context, req MediaSendRequest, request []byte) (media.TaskResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, seq, found, err := c.svc.SavedApplication(ctx, req.ConversationID, req.ClientMsgID, request)
	if err != nil {
		return media.TaskResult{}, err
	}
	if seq != 0 {
		return media.TaskResult{Phase: "sent", MLSSeq: seq}, nil
	}
	// After taking the sender lock, no worker can create a PendingSend behind this
	// check. Without a saved operation no MLS ciphertext from this request exists.
	if !found {
		return media.TaskResult{Phase: "cancelled"}, nil
	}
	if p.Failed == "expired" || p.Failed == "cancelled" {
		return media.TaskResult{Phase: "cancelled"}, nil
	}
	status, err := c.cancelApplicationLocked(ctx, req.ConversationID, req.ClientMsgID)
	if err != nil {
		return media.TaskResult{}, err
	}
	if status.State == "accepted" {
		_, err := c.markDelivered(ctx, req.ConversationID, p, SendResult{MLSSeq: status.MLSSeq, MessageHash: status.MessageHash})
		return media.TaskResult{Phase: "sent", MLSSeq: status.MLSSeq}, err
	}
	if status.State == "expired" || status.State == "cancelled" {
		return media.TaskResult{Phase: "cancelled"}, nil
	}
	return media.TaskResult{}, media.ErrTaskState
}

// A paused/cancelled task must not stop incoming Sync. It may reconcile an
// accepted receipt, but never Prepare, Encrypt, Send or create a new intent.
func (c *Client) reconcileTaskPending(ctx context.Context, conv string, p e2ee.PendingSend) {
	if p.Failed != "" || len(p.Ciphertext) == 0 {
		return
	}
	status, err := c.publication(ctx, conv, p, false)
	if err != nil {
		return
	}
	switch status.State {
	case "accepted":
		_, _ = c.markDelivered(ctx, conv, p, SendResult{MLSSeq: status.MLSSeq, MessageHash: status.MessageHash})
	case "cancelled", "expired":
		_ = c.svc.FailPublication(ctx, conv, p.Key, status.State)
	}
}

func (c *Client) inspectMediaTask(ctx context.Context, req MediaSendRequest, request []byte) (media.TaskResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, seq, found, err := c.svc.SavedApplication(ctx, req.ConversationID, req.ClientMsgID, request)
	if err != nil {
		return media.TaskResult{}, err
	}
	if seq != 0 {
		return media.TaskResult{Phase: "sent", MLSSeq: seq}, nil
	}
	if !found || len(p.Ciphertext) == 0 {
		return media.TaskResult{Phase: "waiting"}, nil
	}
	if p.Failed != "" {
		return media.TaskResult{Phase: "failed", Code: "publication_terminal"}, nil
	}
	status, err := c.publication(ctx, req.ConversationID, p, false)
	if err != nil {
		return media.TaskResult{}, err
	}
	if status.State == "accepted" {
		_, err := c.markDelivered(ctx, req.ConversationID, p, SendResult{MLSSeq: status.MLSSeq, MessageHash: status.MessageHash})
		return media.TaskResult{Phase: "sent", MLSSeq: status.MLSSeq}, err
	}
	if status.State == "expired" || status.State == "cancelled" {
		if err := c.svc.FailPublication(ctx, req.ConversationID, p.Key, status.State); err != nil {
			return media.TaskResult{}, err
		}
		return media.TaskResult{Phase: "failed", Code: "publication_terminal"}, nil
	}
	return media.TaskResult{Phase: "waiting"}, nil
}

// The managed association lives inside PendingSend, so reopening an E2EE client
// without a task policy (or losing the task row) cannot silently re-enable Send.
func (c *Client) taskMaySend(ctx context.Context, conv string, p e2ee.PendingSend) (bool, error) {
	if p.TaskID != "" {
		if c.mediaTasks == nil {
			return false, nil
		}
		if p.TaskID != media.TaskID(conv, p.Key) {
			return false, media.ErrSecretRecord
		}
		task, err := c.mediaTasks.GetTask(ctx, p.TaskID)
		if errors.Is(err, ports.ErrNotFound) {
			return false, media.ErrSecretRecord
		}
		if err != nil {
			return false, err
		}
		return task.Desired == "run" && !task.Terminal(), nil
	}
	if c.mediaTasks != nil {
		return c.mediaTasks.TaskMaySend(ctx, conv, p.Key)
	}
	return true, nil
}
