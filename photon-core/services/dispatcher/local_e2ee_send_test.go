package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/wiloris/photon/photon-core/services/session"
)

func TestE2EESendStrictBeforeClientAccess(t *testing.T) {
	base := `"conversation_id":"c","client_msg_id":"m","text":"secret"`
	cases := []string{"null", "[]", "{}", "{" + base + "} {}", "{" + base + `,"text":"second"}`,
		"{" + base + `,"te\u0078t":"second"}`, "{" + base + `,"Text":"second"}`,
		`{"conversation_id":null,"client_msg_id":"m","text":"secret"}`,
		`{"conversation_id":"c","client_msg_id":"m","text":1}`,
		"{" + base + `,"peers":null}`, "{" + base + `,"peers":[null]}`,
		"{" + base + `,"peers":[1]}`, "{" + base + `,"peers":[""]}`}
	for _, field := range []string{"attachments", "media_ids", "reply_to", "thread_root", "as_channel", "forwarded_from", "photon_id", "replace", "unknown"} {
		for _, value := range []string{"null", "[]", `"value"`, "false"} {
			cases = append(cases, "{"+base+`,"`+field+`":`+value+"}")
		}
	}
	for _, payload := range cases {
		t.Run(payload, func(t *testing.T) {
			// No configured client/storage: reaching either would return unavailable,
			// not invalid payload. Invalid metadata must never reach Send.
			_, err := (&Dispatcher{}).e2eeAction(context.Background(), actionE2EESend, []byte(payload))
			if !errors.Is(err, session.ErrInvalidPayload) {
				t.Fatalf("got %v", err)
			}
		})
	}
}
func TestE2EESendStrictPreservesSupportedFields(t *testing.T) {
	for _, suffix := range []string{"", `,"peers":[]`, `,"peers":["alice","bob","alice","carol"]`} {
		req, err := decodeE2EESend([]byte(`{"conversation_id":"c","client_msg_id":"m","text":" текст "` + suffix + "}"))
		var expected struct{ Peers []string }
		if e := json.Unmarshal([]byte("{"+strings.TrimPrefix(suffix, ",")+"}"), &expected); e != nil {
			t.Fatal(e)
		}
		if len(req.Peers) != len(expected.Peers) || (len(expected.Peers) > 0 && !reflect.DeepEqual(req.Peers, expected.Peers)) {
			t.Fatalf("peers: got %q want %q", req.Peers, expected.Peers)
		}
		if err != nil || req.Conv != "c" || req.MsgKey != "m" || req.Text != " текст " {
			t.Fatalf("%+v %v", req, err)
		}
	}
}

func TestE2EESendStrictRequiredFields(t *testing.T) {
	for _, field := range []string{"conversation_id", "client_msg_id", "text"} {
		for _, value := range []string{"missing", "empty", "null", "number", "object", "array", "bool"} {
			t.Run(field+"/"+value, func(t *testing.T) {
				fields := map[string]any{"conversation_id": "c", "client_msg_id": "m", "text": "text"}
				switch value {
				case "missing":
					delete(fields, field)
				case "empty":
					fields[field] = ""
				case "null":
					fields[field] = nil
				case "number":
					fields[field] = 1
				case "object":
					fields[field] = map[string]any{}
				case "array":
					fields[field] = []string{}
				case "bool":
					fields[field] = true
				}
				payload, _ := json.Marshal(fields)
				_, err := (&Dispatcher{}).e2eeAction(context.Background(), actionE2EESend, payload)
				if !errors.Is(err, session.ErrInvalidPayload) {
					t.Fatalf("got %v", err)
				}
			})
		}
	}
}

// Compatibility with encoding/json: malformed Unicode is replaced, not rejected.
func TestE2EESendStrictUnicode(t *testing.T) {
	for _, tc := range []struct{ name, raw, want string }{
		{"utf8", string([]byte{'"', 0xff, '"'}), "�"},
		{"high", `"\ud83d"`, "�"},
		{"low", `"\ude00"`, "�"},
		{"pair", `"\ud83d\ude00"`, "😀"},
		{"valid", `"текст"`, "текст"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := decodeE2EESend([]byte(`{"conversation_id":"c","client_msg_id":"m","text":` + tc.raw + "}"))
			if err != nil || req.Text != tc.want {
				t.Fatalf("text %q want %q: %v", req.Text, tc.want, err)
			}
		})
	}
}
