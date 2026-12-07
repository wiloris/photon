package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

var ErrTaskState = errors.New("media: task state does not permit operation")
var ErrTaskGeneration = errors.New("media: stale task generation")

const MaxTasks = 4096

// TaskSnapshot contains no request text, descriptors, keys or filesystem paths.
// AttemptBytes measures bytes consumed for this whole-upload attempt, NOT
// remotely durable ranges. Resume restarts whole objects until protocol stage 4.
type TaskSnapshot struct {
	Kind           string `json:"kind,omitempty"` // empty is legacy upload
	ID             string `json:"task_id"`
	ConversationID string `json:"conversation_id"`
	ClientMsgID    string `json:"client_msg_id"`
	Revision       uint64 `json:"revision"`
	Generation     uint64 `json:"generation"`
	Desired        string `json:"desired"`
	Phase          string `json:"phase"`
	Attempt        uint64 `json:"attempt"`
	AttemptBytes   uint64 `json:"attempt_bytes"`
	TotalBytes     uint64 `json:"total_bytes"`
	MLSSeq         uint64 `json:"mls_seq,omitempty"`
	Error          string `json:"error,omitempty"`
	NextAttempt    int64  `json:"next_attempt,omitempty"`
	UpdatedAt      int64  `json:"updated_at"`
}

func (t TaskSnapshot) Terminal() bool {
	return t.Phase == "completed" || t.Phase == "sent" || t.Phase == "cancelled" || t.Phase == "failed"
}

// Task is an internal encrypted journal record. Only Snapshot crosses the ABI.
type Task struct {
	LastControlRevision uint64 `json:"last_control_revision,omitempty"`
	LastControlDesired  string `json:"last_control_desired,omitempty"`
	TaskSnapshot
	Request []byte `json:"request"`
}

func (Task) String() string     { return "media.Task{redacted}" }
func (t Task) GoString() string { return t.String() }

type TaskPage struct {
	Tasks []TaskSnapshot `json:"tasks"`
	Next  string         `json:"next,omitempty"`
}

func TaskID(conv, key string) string {
	b, _ := json.Marshal([]string{conv, key})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
func (p *Preparation) taskKey(id string) []byte { return []byte(p.scope + "/task/" + id) }
func validTaskID(id string) bool {
	b, e := hex.DecodeString(id)
	return e == nil && len(b) == 32 && id == strings.ToLower(id)
}
func (p *Preparation) loadTask(ctx context.Context, tx ports.ReadTx, id string) (Task, error) {
	var t Task
	if !validTaskID(id) {
		return t, ErrPreparation
	}
	b, err := tx.Get(Namespace, p.taskKey(id))
	if err != nil {
		return t, err
	}
	if len(b) > MaxApplicationBytes+4096 {
		return t, ErrSecretRecord
	}
	plain, err := p.crypto.Decrypt(ctx, p.key, b, append([]byte(Namespace+"/task/v1/"), p.taskKey(id)...))
	if err != nil {
		return t, ErrSecretRecord
	}
	defer clear(plain)
	if json.Unmarshal(plain, &t) != nil || t.ID != id || taskIdentity(t.Kind, t.ConversationID, t.ClientMsgID) != id || t.Generation == 0 || t.Revision == 0 || len(t.Request) > MaxApplicationBytes {
		return Task{}, ErrSecretRecord
	}
	if t.Kind != "" && t.Kind != "download" {
		return Task{}, ErrSecretRecord
	}
	switch t.Desired {
	case "run", "pause", "cancel":
	default:
		return Task{}, ErrSecretRecord
	}
	switch t.Phase {
	case "queued", "running", "waiting", "reconciling", "sent", "completed", "cancelled", "failed":
	default:
		return Task{}, ErrSecretRecord
	}
	return t, nil
}
func (p *Preparation) saveTask(ctx context.Context, tx ports.WriteTx, t Task) error {
	plain, err := json.Marshal(t)
	if err != nil {
		return err
	}
	defer clear(plain)
	b, err := p.crypto.Encrypt(ctx, p.key, plain, append([]byte(Namespace+"/task/v1/"), p.taskKey(t.ID)...))
	if err != nil {
		return ErrSecretRecord
	}
	return tx.Put(Namespace, p.taskKey(t.ID), b)
}
func (p *Preparation) StartTask(ctx context.Context, conv, key string, request []byte, total uint64) (TaskSnapshot, error) {
	return p.startTask(ctx, "", conv, key, request, total)
}
func DownloadTaskID(conv, key string) string { return taskIdentity("download", conv, key) }
func taskIdentity(kind, conv, key string) string {
	if kind == "" {
		return TaskID(conv, key)
	}
	b, _ := json.Marshal([]string{kind, conv, key})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
func (p *Preparation) StartDownloadTask(ctx context.Context, conv, key string, request []byte, total uint64) (TaskSnapshot, error) {
	return p.startTask(ctx, "download", conv, key, request, total)
}
func (p *Preparation) startTask(ctx context.Context, kind, conv, key string, request []byte, total uint64) (TaskSnapshot, error) {

	p.taskMu.Lock()
	defer p.taskMu.Unlock()
	if err := p.active(ctx); err != nil {
		return TaskSnapshot{}, err
	}
	if conv == "" || key == "" || len(conv) > 128 || len(key) > 128 || len(request) == 0 || len(request) > MaxApplicationBytes || !json.Valid(request) {
		return TaskSnapshot{}, ErrPreparation
	}
	id := taskIdentity(kind, conv, key)
	out := Task{TaskSnapshot: TaskSnapshot{Kind: kind, ID: id, ConversationID: conv, ClientMsgID: key, Generation: 1, Revision: 1, Desired: "run", Phase: "queued", TotalBytes: total, UpdatedAt: time.Now().UnixMilli()}, Request: append([]byte(nil), request...)}
	err := p.st.Update(ctx, func(tx ports.WriteTx) error {
		old, err := p.loadTask(ctx, tx, id)
		if err == nil {
			if !bytes.Equal(old.Request, request) {
				return ErrPreparationConflict
			}
			out = old
			return nil
		}
		if !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		n := 0
		if err := tx.ForEachPrefixFrom(Namespace, []byte(p.scope+"/task/"), nil, func(_, _ []byte) error {
			n++
			if n >= MaxTasks {
				return ErrQuota
			}
			return nil
		}); err != nil {
			return err
		}
		return p.saveTask(ctx, tx, out)
	})
	return out.TaskSnapshot, err
}
func (p *Preparation) GetTask(ctx context.Context, id string) (Task, error) {
	p.taskMu.Lock()
	defer p.taskMu.Unlock()
	if err := p.active(ctx); err != nil {
		return Task{}, err
	}
	var t Task
	err := p.st.View(ctx, func(tx ports.ReadTx) error { var err error; t, err = p.loadTask(ctx, tx, id); return err })
	return t, err
}
func (p *Preparation) ListTasks(ctx context.Context, after string, limit int) (TaskPage, error) {
	p.taskMu.Lock()
	defer p.taskMu.Unlock()
	out := TaskPage{Tasks: []TaskSnapshot{}}
	if err := p.active(ctx); err != nil {
		return out, err
	}
	if after != "" && !validTaskID(after) {
		return out, ErrPreparation
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		return out, ErrPreparation
	}
	var cursor []byte
	if after != "" {
		cursor = p.taskKey(after)
	}
	pre := []byte(p.scope + "/task/")
	stop := errors.New("page complete")
	err := p.st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEachPrefixFrom(Namespace, pre, cursor, func(k, _ []byte) error {
			if len(out.Tasks) == limit {
				out.Next = out.Tasks[len(out.Tasks)-1].ID
				return stop
			}
			t, err := p.loadTask(ctx, tx, string(k[len(pre):]))
			if err != nil {
				return err
			}
			out.Tasks = append(out.Tasks, t.TaskSnapshot)
			return nil
		})
	})
	if errors.Is(err, stop) {
		err = nil
	}
	return out, err
}

// ControlTask journals desired state before cancelling any active worker.
// Cancel is terminal only after publication reconciliation; it is never inferred
// from a transport error or a file's absence.
func (p *Preparation) ControlTask(ctx context.Context, id, desired string) (TaskSnapshot, error) {
	return p.ControlTaskAt(ctx, id, desired, 0)
}
func (p *Preparation) ControlTaskAt(ctx context.Context, id, desired string, expectedRevision uint64) (TaskSnapshot, error) {
	if desired != "run" && desired != "pause" && desired != "cancel" {
		return TaskSnapshot{}, ErrPreparation
	}
	p.taskMu.Lock()
	defer p.taskMu.Unlock()
	if err := p.active(ctx); err != nil {
		return TaskSnapshot{}, err
	}
	var out Task
	err := p.st.Update(ctx, func(tx ports.WriteTx) error {
		t, err := p.loadTask(ctx, tx, id)
		if err != nil {
			return err
		}
		out = t
		if expectedRevision != 0 && expectedRevision != t.Revision {
			if expectedRevision == t.LastControlRevision && desired == t.LastControlDesired {
				return nil
			}
			return ErrTaskGeneration
		}
		if t.Terminal() && !(t.Phase == "failed" && desired == "cancel") {
			if desired == "cancel" || desired == "pause" {
				return nil
			}
			return ErrTaskState
		}
		if t.Desired == "cancel" && desired != "cancel" {
			return ErrTaskState
		}
		if t.Desired == desired {
			return nil
		}
		t.LastControlRevision = t.Revision
		t.LastControlDesired = desired
		t.Revision++
		t.Generation++
		t.Desired = desired
		t.NextAttempt = 0
		t.UpdatedAt = time.Now().UnixMilli()
		t.Error = ""
		if desired == "cancel" || desired == "pause" {
			t.Phase = "reconciling"
		} else {
			t.Phase = "queued"
		}
		out = t
		return p.saveTask(ctx, tx, t)
	})
	return out.TaskSnapshot, err
}
func (p *Preparation) TaskMaySend(ctx context.Context, conv, key string) (bool, error) {
	t, err := p.GetTask(ctx, TaskID(conv, key))
	if errors.Is(err, ports.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return t.Desired == "run" && !t.Terminal(), nil
}

// BeginTask fences results from any prior process or cancelled attempt.
func (p *Preparation) BeginTask(ctx context.Context, id string, generation uint64) (Task, error) {
	p.taskMu.Lock()
	defer p.taskMu.Unlock()
	var out Task
	if err := p.active(ctx); err != nil {
		return out, err
	}
	err := p.st.Update(ctx, func(tx ports.WriteTx) error {
		t, err := p.loadTask(ctx, tx, id)
		if err != nil {
			return err
		}
		if t.Generation != generation {
			return ErrTaskGeneration
		}
		if t.Terminal() || (t.Desired == "pause" && t.Phase != "reconciling") || t.NextAttempt > time.Now().UnixMilli() {
			return ErrTaskState
		}
		t.Generation++
		t.Attempt++
		t.AttemptBytes = 0
		t.NextAttempt = 0
		t.Error = ""
		t.Phase = "running"
		if t.Desired == "cancel" || t.Desired == "pause" {
			t.Phase = "reconciling"
		}
		t.UpdatedAt = time.Now().UnixMilli()
		out = t
		return p.saveTask(ctx, tx, t)
	})
	return out, err
}

// UpdateTask uses compare-and-set generation. A late worker cannot undo Pause,
// Cancel, a retry or another process's recovery decision.
func (p *Preparation) UpdateTask(ctx context.Context, id string, generation uint64, phase string, progress uint64, seq uint64, code string, next int64) (TaskSnapshot, error) {
	p.taskMu.Lock()
	defer p.taskMu.Unlock()
	var out Task
	if err := p.active(ctx); err != nil {
		return TaskSnapshot{}, err
	}
	switch phase {
	case "running", "waiting", "reconciling", "sent", "completed", "cancelled", "failed":
	default:
		return TaskSnapshot{}, ErrPreparation
	}
	if len(code) > 64 || strings.ContainsAny(code, " /\\\n\r") {
		return TaskSnapshot{}, ErrPreparation
	}
	err := p.st.Update(ctx, func(tx ports.WriteTx) error {
		t, err := p.loadTask(ctx, tx, id)
		if err != nil {
			return err
		}
		if t.Generation != generation || t.Terminal() {
			return ErrTaskGeneration
		}
		if (phase == "completed" && t.Kind != "download") || (phase == "sent" && t.Kind == "download") {
			return ErrTaskState
		}
		if phase == "sent" && seq == 0 {
			return ErrPreparation
		}
		if phase == "cancelled" && t.Desired != "cancel" {
			return ErrTaskState
		}
		t.Phase = phase
		t.AttemptBytes = min(progress, t.TotalBytes)
		t.MLSSeq = seq
		t.Error = code
		t.NextAttempt = next
		t.UpdatedAt = time.Now().UnixMilli()
		out = t
		return p.saveTask(ctx, tx, t)
	})
	return out.TaskSnapshot, err
}
