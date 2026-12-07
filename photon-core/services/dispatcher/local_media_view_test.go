package dispatcher

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMediaViewActionsFailClosedAndCleanOrphans(t *testing.T) {
	dir := t.TempDir()
	d := sourceDispatcher(t, dir)
	if code := sourceCall(t, d, 890, `{"version":1,"conversation_id":"c","mls_seq":1,"media_id":"m"}`, nil); code != "media_attachment_unavailable" {
		t.Fatal(code)
	}
	if code := sourceCall(t, d, 890, `{"version":2}`, nil); code != "unsupported_media_version" {
		t.Fatal(code)
	}
	if code := sourceCall(t, d, 890, `{"version":1}`, nil); code != "invalid_request" {
		t.Fatal(code)
	}
	if code := sourceCall(t, d, 891, `{"version":1,"view_id":"../key"}`, nil); code != "invalid_request" {
		t.Fatal(code)
	}
	if d.mediaWorker != nil {
		t.Fatal("view started transfer worker")
	}
	d.Close()
	orphan := filepath.Join(dir, "s.db.media", "views", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err := os.WriteFile(orphan, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	sourceDispatcher(t, dir)
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatal("restart retained plaintext", err)
	}
}
