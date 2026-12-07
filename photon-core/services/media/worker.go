package media

import (
	"context"
	"sync"
	"time"
)

type TaskResult struct {
	Phase  string
	MLSSeq uint64
	Code   string
}

// TaskExecutor delegates publication to the existing E2EE client. Task journal
// never stores MLS ciphertext, keys or a second pending send.
type TaskExecutor func(context.Context, Task) (TaskResult, error)
type Worker struct {
	p                *Preparation
	execute          TaskExecutor
	ctx              context.Context
	cancel           context.CancelFunc
	done             chan struct{}
	wake             chan struct{}
	mu               sync.Mutex
	active           string
	activeGeneration uint64
	stopAttempt      context.CancelFunc
}

func NewWorker(ctx context.Context, p *Preparation, execute TaskExecutor) *Worker {
	ctx, cancel := context.WithCancel(ctx)
	w := &Worker{p: p, execute: execute, ctx: ctx, cancel: cancel, done: make(chan struct{}), wake: make(chan struct{}, 1)}
	go w.run()
	return w
}
func (w *Worker) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}
func (w *Worker) Close() { w.cancel(); <-w.done }
func (w *Worker) Control(ctx context.Context, id, desired string) (TaskSnapshot, error) {
	return w.ControlAt(ctx, id, desired, 0)
}
func (w *Worker) ControlAt(ctx context.Context, id, desired string, revision uint64) (TaskSnapshot, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	out, err := w.p.ControlTaskAt(ctx, id, desired, revision)
	if err != nil {
		return out, err
	}
	if w.active == id && w.stopAttempt != nil && out.Generation != w.activeGeneration {
		w.stopAttempt()
	}
	w.Wake()
	return out, nil
}
func (w *Worker) run() {
	defer close(w.done)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	cursor := ""
	for w.ctx.Err() == nil {
		page, err := w.p.ListTasks(w.ctx, cursor, 100)
		if err != nil {
			cursor = ""
			select {
			case <-w.ctx.Done():
				return
			case <-ticker.C:
			}
			continue
		}
		worked := false
		for _, snapshot := range page.Tasks {
			cursor = snapshot.ID
			if snapshot.Terminal() || (snapshot.Desired == "pause" && snapshot.Phase != "reconciling") || snapshot.NextAttempt > time.Now().UnixMilli() {
				continue
			}
			w.mu.Lock()
			task, err := w.p.BeginTask(w.ctx, snapshot.ID, snapshot.Generation)
			if err != nil {
				w.mu.Unlock()
				continue
			}
			ctx, cancel := context.WithCancel(w.ctx)
			w.active = task.ID
			w.activeGeneration = task.Generation
			w.stopAttempt = cancel
			w.mu.Unlock()
			var progressMu sync.Mutex
			var transferred uint64
			last := time.Time{}
			ctx = WithTransferProgress(ctx, func(delta uint64) {
				progressMu.Lock()
				defer progressMu.Unlock()
				transferred += delta
				if time.Since(last) >= 250*time.Millisecond {
					_, _ = w.p.UpdateTask(ctx, task.ID, task.Generation, task.Phase, transferred, 0, "", 0)
					last = time.Now()
				}
			})
			result, runErr := w.execute(ctx, task)
			cancel()
			w.mu.Lock()
			w.active = ""
			w.stopAttempt = nil
			w.mu.Unlock()
			progressMu.Lock()
			n := transferred
			progressMu.Unlock()
			if w.ctx.Err() != nil {
				return
			} // running record is recoverable after restart
			if runErr != nil {
				delay := time.Second * time.Duration(1<<min(task.Attempt, 6))
				_, _ = w.p.UpdateTask(w.ctx, task.ID, task.Generation, "waiting", n, 0, "transfer_unavailable", time.Now().Add(delay).UnixMilli())
			} else {
				_, _ = w.p.UpdateTask(w.ctx, task.ID, task.Generation, result.Phase, n, result.MLSSeq, result.Code, 0)
			}
			// Any stale completion is ignored by CAS. In particular Cancel remains
			// reconciling until a fresh generation confirms its publication outcome.
			worked = true
			break
		}
		if worked {
			continue
		}
		if page.Next != "" {
			cursor = page.Next
			continue
		}
		cursor = ""
		select {
		case <-w.ctx.Done():
			return
		case <-w.wake:
		case <-ticker.C:
		}
	}
}

type transferProgressKey struct{}

func WithTransferProgress(ctx context.Context, report func(uint64)) context.Context {
	return context.WithValue(ctx, transferProgressKey{}, report)
}
func ReportTransferProgress(ctx context.Context, n uint64) {
	if report, ok := ctx.Value(transferProgressKey{}).(func(uint64)); ok && ctx.Err() == nil {
		report(n)
	}
}
