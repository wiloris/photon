package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/services/media"
)

func TestMediaTaskActionsPersistAndCancelWithoutNetwork(t *testing.T) {
	dir := t.TempDir()
	d := sourceDispatcher(t, dir)
	var source media.SourceGrant
	if code := sourceCall(t, d, 870, `{"version":1,"request_id":"task-source","name":"private-name.txt","mime":"text/plain","size":3}`, &source); code != "" {
		t.Fatal(code)
	}
	if err := os.WriteFile(source.Path, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	if code := sourceCall(t, d, 871, `{"version":1,"source_id":"task-source"}`, nil); code != "" {
		t.Fatal(code)
	}
	request := `{"version":1,"conversation_id":"c","client_msg_id":"task-message","text":"PRIVATE task caption","attachments":[{"id":"asset","category":"document","representations":[{"source_id":"task-source","role":"original"}]}]}`
	var task media.TaskSnapshot
	if code := sourceCall(t, d, 876, request, &task); code != "" {
		t.Fatal(code)
	}
	if task.ID == "" || task.TotalBytes == 0 || task.Revision != 1 {
		t.Fatal("missing task snapshot")
	}
	if code := sourceCall(t, d, 877, fmt.Sprintf(`{"version":1,"task_id":%q,"expected_revision":1}`, task.ID), &task); code != "" {
		t.Fatal(code)
	}
	if task.Desired != "pause" || task.Revision != 2 {
		t.Fatal(task)
	}
	// Start retry must not resume an already paused task.
	if code := sourceCall(t, d, 876, request, &task); code != "" || task.Desired != "pause" {
		t.Fatal("Start changed desired state", code)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	next := sourceDispatcher(t, dir)
	if next.mediaWorker != nil {
		t.Fatal("constructor activated network worker")
	}
	if code := sourceCall(t, next, 881, fmt.Sprintf(`{"version":1,"task_id":%q}`, task.ID), &task); code != "" || task.Desired != "pause" {
		t.Fatal("restart lost pause", code)
	}
	if code := sourceCall(t, next, 879, fmt.Sprintf(`{"version":1,"task_id":%q,"expected_revision":2}`, task.ID), &task); code != "" {
		t.Fatal(code)
	}
	until := time.Now().Add(5 * time.Second)
	for time.Now().Before(until) {
		if code := sourceCall(t, next, 881, fmt.Sprintf(`{"version":1,"task_id":%q}`, task.ID), &task); code != "" {
			t.Fatal(code)
		}
		if task.Phase == "cancelled" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if task.Phase != "cancelled" {
		t.Fatal("local pre-publication cancel needs network", task)
	}
	// A delayed old Resume cannot undo the newer cancellation command.
	if code := sourceCall(t, next, 878, fmt.Sprintf(`{"version":1,"task_id":%q,"expected_revision":2}`, task.ID), nil); code != "media_task_conflict" {
		t.Fatal("stale control accepted", code)
	}
	var page media.TaskPage
	if code := sourceCall(t, next, 882, `{"version":1,"limit":1}`, &page); code != "" || len(page.Tasks) != 1 {
		t.Fatal(code)
	}
	raw, _ := json.Marshal(page)
	if len(raw) == 0 {
		t.Fatal("empty snapshot")
	}
}

func TestMediaAccountSwitchJoinsWorkerBeforeClosingOldStore(t *testing.T) {
	d := sourceDispatcher(t, t.TempDir())
	ctx := context.Background()
	old := d.localMedia
	source, err := old.CreateSource(ctx, media.PrepareRequest{ID: "old-source", Name: "private.txt", MIME: "text/plain", Size: 3}, media.DefaultLocalLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(source.Path, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	task, err := old.StartTask(ctx, "conv", "same-key", []byte(`{"version":1}`), 100)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	cancelled := make(chan error, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	d.mediaWorker = media.NewWorker(ctx, old, func(run context.Context, _ media.Task) (media.TaskResult, error) {
		close(started)
		<-run.Done()
		// Identity replacement must still be waiting for the executor to leave.
		_, err := old.GetTask(ctx, task.ID)
		cancelled <- err
		<-release
		return media.TaskResult{Phase: "sent", MLSSeq: 123}, nil
	})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start")
	}
	switched := make(chan error, 1)
	go func() { switched <- d.setupIdentity("100000002", "d2", true) }()
	select {
	case err := <-cancelled:
		if err != nil {
			t.Fatal("old key/store closed before worker joined", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("account switch did not cancel worker")
	}
	select {
	case err := <-switched:
		t.Fatal("account switched with old worker alive", err)
	case <-time.After(50 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-switched:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("account switch stuck")
	}
	if d.localMedia == nil || d.localMedia == old || d.mediaWorker != nil {
		t.Fatal("old media composition reused")
	}
	if _, err := old.GetTask(ctx, task.ID); !errors.Is(err, media.ErrSecretRecord) {
		t.Fatal("old service still usable", err)
	}
	if _, err := os.Stat(source.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("old plaintext staging survived account switch", err)
	}
	page, err := d.localMedia.ListTasks(ctx, "", 100)
	if err != nil || len(page.Tasks) != 0 {
		t.Fatal("old tasks leaked into new account", err)
	}
	fresh, err := d.localMedia.StartTask(ctx, "conv", "same-key", []byte(`{"version":1}`), 100)
	if err != nil || fresh.Phase != "queued" || fresh.MLSSeq != 0 || fresh.Attempt != 0 {
		t.Fatal("late old success reached new account", err)
	}
}
