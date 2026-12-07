package main

import (
	"encoding/json"
	"testing"
)

func TestE2EESendStrictThroughABI(t *testing.T) {
	h := mustCreate(t, "{}")
	base := `"conversation_id":"c","client_msg_id":"m","text":"secret"`
	for _, extra := range []string{`"attachments":[]`, `"media_ids":null`, `"reply_to":"x"`, `"thread_root":"x"`, `"as_channel":true`, `"forwarded_from":{}`, `"unknown":null`, `"text":"duplicate"`, `"te\u0078t":"duplicate"`, `"peers":[null]`} {
		rc, out := tsSendAction(h, 848, cstr(t, "{"+base+","+extra+"}"), true)
		if rc != tsErrInvalidArgument || out != nil {
			t.Fatalf("%s: rc=%d out=%v", extra, rc, out)
		}
	}
	for _, payload := range []string{"null", "[]", "{" + base + "} {}"} {
		rc, out := tsSendAction(h, 848, cstr(t, payload), true)
		if rc != tsErrInvalidArgument || out != nil {
			t.Fatalf("%s: rc=%d", payload, rc)
		}
	}
}

func TestE2EESendStrictRequiredThroughABI(t *testing.T) {
	h := mustCreate(t, "{}")
	for _, field := range []string{"conversation_id", "client_msg_id", "text", "peers"} {
		for _, kind := range []string{"missing", "empty", "null", "number", "object", "bool"} {
			if field == "peers" && (kind == "missing" || kind == "empty") {
				continue
			}
			t.Run(field+"/"+kind, func(t *testing.T) {
				fields := map[string]any{"conversation_id": "c", "client_msg_id": "m", "text": "text"}
				switch kind {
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
				case "bool":
					fields[field] = true
				}
				payload, _ := json.Marshal(fields)
				rc, out := tsSendAction(h, 848, cstr(t, string(payload)), true)
				if rc != tsErrInvalidArgument || out != nil {
					t.Fatalf("rc=%d out=%v", rc, out)
				}
			})
		}
	}
}

// Positive parsing control, not a successful MLS send: this handle deliberately
// has no E2EE configuration. The expected error proves parsing reached that gate.
func TestE2EESendStrictAcceptedThroughABI(t *testing.T) {
	h := mustCreate(t, "{}")
	for _, raw := range []string{`"text"`, `"\ud83d"`, `"\ude00"`, `"\ud83d\ude00"`, string([]byte{'"', 0xff, '"'})} {
		t.Run(raw, func(t *testing.T) {
			payload := `{"conversation_id":"c","client_msg_id":"m","text":` + raw + `,"peers":["alice","bob","alice"]}`
			rc, out := tsSendAction(h, 848, cstr(t, payload), true)
			if rc == tsOK || rc == tsErrInvalidArgument || out != nil {
				t.Fatalf("rc=%d out=%v", rc, out)
			}
			if got := tsGoString(tsGetLastError(h)); got != "dispatcher: e2ee is not configured" {
				t.Fatalf("error %q", got)
			}
		})
	}
}
