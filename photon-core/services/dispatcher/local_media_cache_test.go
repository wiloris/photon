package dispatcher

import (
	"github.com/wiloris/photon/photon-core/services/media"
	"testing"
)

func TestMediaCacheActionsValidateWithoutNetwork(t *testing.T) {
	d := sourceDispatcher(t, t.TempDir())
	for _, a := range []int32{884, 885, 886, 887} {
		if code := sourceCall(t, d, a, `{"version":2}`, nil); code != "unsupported_media_version" {
			t.Fatalf("%d: %s", a, code)
		}
		if code := sourceCall(t, d, a, `{"version":1,"conversation_id":"c","mls_seq":0,"media_id":"m"}`, nil); code != "invalid_request" {
			t.Fatalf("%d: %s", a, code)
		}
	}
	req := `{"version":1,"conversation_id":"c","mls_seq":1,"media_id":"m"}`
	if code := sourceCall(t, d, 886, req, nil); code != "invalid_request" {
		t.Fatal("omitted pin silently unpinned", code)
	}
	for _, a := range []int32{884, 885} {
		// An unknown message is rejected before trying to establish a connection.
		if code := sourceCall(t, d, a, req, nil); code == "" {
			t.Fatalf("%d accepted missing authenticated message", a)
		}
	}
	for i := 0; i < 2; i++ {
		var snapshot media.CacheSnapshot
		if code := sourceCall(t, d, 887, req, &snapshot); code != "" || snapshot.State != "missing" {
			t.Fatal(code, snapshot)
		}
	}
	if d.mediaWorker != nil {
		t.Fatal("cache controls started upload worker")
	}
}

func TestMediaDownloadStartRejectsUnknownMessageOffline(t *testing.T) {
	d := sourceDispatcher(t, t.TempDir())
	if code := sourceCall(t, d, 888, `{"version":2}`, nil); code != "unsupported_media_version" {
		t.Fatal(code)
	}
	if code := sourceCall(t, d, 888, `{"version":1,"conversation_id":"c","client_msg_id":"download","mls_seq":1,"media_id":"m"}`, nil); code == "" {
		t.Fatal("unauthenticated download accepted")
	}
	if d.mediaWorker != nil {
		t.Fatal("invalid request activated worker")
	}
}
