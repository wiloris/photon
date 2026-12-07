package dispatcher

import (
	"github.com/wiloris/photon/photon-core/services/media"
	"testing"
)

func TestMediaGalleryOfflineAction(t *testing.T) {
	d := sourceDispatcher(t, t.TempDir())
	var page media.GalleryPage
	if code := sourceCall(t, d, 889, `{"version":1,"conversation_id":"c","limit":1}`, &page); code != "" {
		t.Fatal(code)
	}
	if page.HistoryScope != "local_device" || page.Indexing || len(page.Entries) != 0 {
		t.Fatal("empty local history misrepresented")
	}
	for _, body := range []string{`{"version":1,"conversation_id":"c","limit":101}`, `{"version":1,"conversation_id":"../c"}`, `{"version":1}`} {
		if code := sourceCall(t, d, 889, body, nil); code == "" {
			t.Fatal("invalid request accepted")
		}
	}
	if code := sourceCall(t, d, 889, `{"version":1,"conversation_id":"c","cursor":"tampered"}`, nil); code != "media_gallery_cursor_invalid" {
		t.Fatal(code)
	}
	if code := sourceCall(t, d, 889, `{"version":2,"conversation_id":"c"}`, nil); code != "unsupported_media_version" {
		t.Fatal(code)
	}
}
