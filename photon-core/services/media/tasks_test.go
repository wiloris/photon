package media_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/media"
)

func waitTask(t *testing.T, p *media.Preparation, id string, match func(media.Task) bool) media.Task {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		task, err := p.GetTask(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if match(task) {
			return task
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("task did not reach expected state")
	return media.Task{}
}
func TestTasksPersistPrivateRequestAndGeneration(t *testing.T) {
	st, objects, db, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	request := []byte(`{"caption":"PRIVATE-CAPTION-DO-NOT-STORE-OPEN"}`)
	task, err := p.StartTask(ctx, "conv", "key", request, 999)
	if err != nil {
		t.Fatal(err)
	}
	first, err := p.BeginTask(ctx, task.ID, task.Generation)
	if err != nil {
		t.Fatal(err)
	}
	paused, err := p.ControlTask(ctx, task.ID, "pause")
	if err != nil {
		t.Fatal(err)
	}
	repeat, err := p.ControlTask(ctx, task.ID, "pause")
	if err != nil || repeat.Generation != paused.Generation {
		t.Fatal("duplicate pause changed generation")
	}
	if _, err := p.UpdateTask(ctx, task.ID, first.Generation, "sent", 999, 5, "", 0); !errors.Is(err, media.ErrTaskGeneration) {
		t.Fatal("stale completion accepted", err)
	}
	if allowed, err := p.TaskMaySend(ctx, "conv", "key"); err != nil || allowed {
		t.Fatal("paused resend allowed", err)
	}
	if err := st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEach(media.Namespace, func(_, v []byte) error {
			if bytes.Contains(v, []byte("PRIVATE-CAPTION")) {
				t.Fatal("plaintext request in storage")
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	p.Close()
	st.Close(ctx)
	reopened := openDB(t, db)
	defer reopened.Close(ctx)
	next := service(t, reopened, objects, stateKey, "alice")
	saved, err := next.GetTask(ctx, task.ID)
	if err != nil || saved.Desired != "pause" || !bytes.Equal(saved.Request, request) {
		t.Fatal("restart changed intent", err)
	}
	if _, err := next.StartTask(ctx, "conv", "key", []byte(`{"caption":"different"}`), 999); !errors.Is(err, media.ErrPreparationConflict) {
		t.Fatal("request replaced")
	}
	for _, key := range []string{"two", "three"} {
		if _, err := next.StartTask(ctx, "conv", key, request, 999); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	after := ""
	for {
		page, err := next.ListTasks(ctx, after, 1)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range page.Tasks {
			if seen[s.ID] {
				t.Fatal("duplicate page")
			}
			seen[s.ID] = true
		}
		if page.Next == "" {
			break
		}
		after = page.Next
	}
	if len(seen) != 3 {
		t.Fatal("incomplete pages")
	}
}

func TestTaskWorkerCancelFencesLateSuccess(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	task, err := p.StartTask(ctx, "conv", "key", []byte(`{"private":"caption"}`), 100)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	worker := media.NewWorker(ctx, p, func(ctx context.Context, task media.Task) (media.TaskResult, error) {
		if task.Desired == "cancel" {
			return media.TaskResult{Phase: "cancelled"}, nil
		}
		close(started)
		<-release // simulate non-cooperative late transport completion
		return media.TaskResult{Phase: "sent", MLSSeq: 42}, nil
	})
	defer worker.Close()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("worker not started")
	}
	if _, err := worker.Control(ctx, task.ID, "cancel"); err != nil {
		t.Fatal(err)
	}
	close(release)
	got := waitTask(t, p, task.ID, func(t media.Task) bool { return t.Phase == "cancelled" })
	if got.MLSSeq != 0 || got.Desired != "cancel" {
		t.Fatal("late completion resurrected cancellation")
	}
	if _, err := worker.Control(ctx, task.ID, "run"); !errors.Is(err, media.ErrTaskState) {
		t.Fatal("cancelled task resumed")
	}
}
func TestTaskWorkerShutdownAndRecovery(t *testing.T) {
	st, objects, db, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	task, err := p.StartTask(ctx, "conv", "key", []byte(`{"version":1}`), 100)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	worker := media.NewWorker(ctx, p, func(ctx context.Context, task media.Task) (media.TaskResult, error) {
		close(entered)
		<-ctx.Done()
		return media.TaskResult{}, ctx.Err()
	})
	<-entered
	worker.Close()
	before, _ := p.GetTask(ctx, task.ID)
	p.Close()
	st.Close(ctx)
	db2 := openDB(t, db)
	defer db2.Close(ctx)
	next := service(t, db2, objects, stateKey, "alice")
	resumed := media.NewWorker(ctx, next, func(ctx context.Context, task media.Task) (media.TaskResult, error) {
		if task.Generation <= before.Generation || !bytes.Equal(task.Request, []byte(`{"version":1}`)) {
			t.Error("recovery lost fencing or request")
		}
		media.ReportTransferProgress(ctx, 100)
		return media.TaskResult{Phase: "sent", MLSSeq: 7}, nil
	})
	defer resumed.Close()
	result := waitTask(t, next, task.ID, func(t media.Task) bool { return t.Phase == "sent" })
	if result.Attempt != 2 || result.AttemptBytes != 100 {
		t.Fatal("wrong resumed progress", result.TaskSnapshot)
	}
}
