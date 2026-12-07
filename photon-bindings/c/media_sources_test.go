package main

import (
	"encoding/json"
	"testing"
)

// Local source actions must cross the actual C boundary without being mistaken
// for server actions or unknown enum values, even when Media is disabled.
func TestMediaSourceActionsThroughABI(t *testing.T) {
	h := mustCreate(t, `{}`)
	for _, action := range []int32{870, 871, 872, 873, 874, 875, 876, 877, 878, 879, 880, 881, 882, 883, 884, 885, 886, 887, 888, 889, 890, 891} {
		rc, out := tsSendAction(h, action, cstr(t, `{"version":1}`), true)
		if rc != tsOK || out == nil {
			t.Fatalf("action %d: rc=%d, response=%v", action, rc, out)
		}
		body := tsGoString(tsStringData(out))
		tsFreeString(out)
		var response struct {
			OK    bool   `json:"ok"`
			Error string `json:"error"`
		}
		if err := json.Unmarshal([]byte(body), &response); err != nil {
			t.Fatal(err)
		}
		if response.OK || response.Error != "media_not_configured" {
			t.Fatalf("action %d: %s", action, body)
		}
	}
}
