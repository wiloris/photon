package media_test

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/services/media"
)

func TestDownloadTaskPauseDuringCacheIOAndRestart(t *testing.T) {
	st, objects, db, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	r, err := p.Prepare(ctx, request(6), bytes.NewBufferString("secret"))
	if err != nil {
		t.Fatal(err)
	}
	ct := ciphertext(t, p)
	task, err := p.StartDownloadTask(ctx, "conv", "download", []byte(`{"op":"download"}`), r.Descriptor.CipherSize)
	if err != nil {
		t.Fatal(err)
	}
	if task.Kind != "download" || task.ID == media.TaskID("conv", "download") {
		t.Fatal("download aliases send")
	}
	started := make(chan struct{})
	worker := media.NewWorker(ctx, p, func(c context.Context, t media.Task) (media.TaskResult, error) {
		if t.Desired == "pause" {
			return media.TaskResult{Phase: "waiting"}, nil
		}
		if t.Desired == "cancel" {
			return media.TaskResult{Phase: "cancelled"}, nil
		}
		err := p.CacheCiphertext(c, "download-cache", r.Descriptor, media.DefaultCacheBytes, func(w io.Writer) error {
			_, err := w.Write(ct[:100])
			if err != nil {
				return err
			}
			media.ReportTransferProgress(c, 100) // Must not deadlock under cache mutex.
			close(started)
			<-c.Done()
			return c.Err()
		})
		return media.TaskResult{Phase: "completed"}, err
	})
	defer worker.Close()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("download progress blocked")
	}
	stopped := make(chan error, 1)
	go func() { _, err := worker.ControlAt(ctx, task.ID, "pause", 1); stopped <- err }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pause blocked behind download")
	}
	waitTask(t, p, task.ID, func(s media.Task) bool { return s.Desired == "pause" && s.Phase == "waiting" })
	worker.Close()
	p.Close()
	st.Close(ctx)
	st = openDB(t, db)
	defer st.Close(ctx)
	p = service(t, st, objects, stateKey, "alice")
	if err := p.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	recovered, err := p.GetTask(ctx, task.ID)
	if err != nil || recovered.Desired != "pause" {
		t.Fatal("pause lost", err)
	}
	state, err := p.CachedStatus(ctx, "download-cache", r.Descriptor)
	if err != nil || state.State != "missing" {
		t.Fatal("partial object published", err)
	}
	if _, err := p.ControlTaskAt(ctx, task.ID, "run", recovered.Revision); err != nil {
		t.Fatal(err)
	}
	next := media.NewWorker(ctx, p, func(c context.Context, t media.Task) (media.TaskResult, error) {
		err := p.CacheCiphertext(c, "download-cache", r.Descriptor, media.DefaultCacheBytes, func(w io.Writer) error {
			n, err := w.Write(ct)
			media.ReportTransferProgress(c, uint64(n))
			return err
		})
		return media.TaskResult{Phase: "completed"}, err
	})
	defer next.Close()
	waitTask(t, p, task.ID, func(s media.Task) bool { return s.Phase == "completed" })
	var plain bytes.Buffer
	if err := p.ExportCached(ctx, "download-cache", r.Descriptor, &plain); err != nil || plain.String() != "secret" {
		t.Fatal(err)
	}
}
