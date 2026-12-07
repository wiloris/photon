package main

import "testing"

func TestChannelAttestationThroughABI(t *testing.T) {
	h := mustCreate(t, "{}")
	for action, raws := range map[int32][]string{
		852: {`{}`, `{"creation_request_id":"r","document":null}`, `{"creation_request_id":"r","creation_request_id":"s"}`},
		853: {`{}`, `{"conversation_id":"c","document":null}`, `{"conversation_id":"c","document":{"unknown":null}}`},
	} {
		for _, raw := range raws {
			rc, out := tsSendAction(h, action, cstr(t, raw), true)
			if rc != tsErrInvalidArgument || out != nil {
				t.Fatalf("action %d: rc=%d out=%v", action, rc, out)
			}
		}
	}
	for action, raw := range map[int32]string{852: `{"creation_request_id":"r"}`, 853: `{"conversation_id":"c","document":{}}`} {
		rc, out := tsSendAction(h, action, cstr(t, raw), true)
		if rc == tsOK || rc == tsErrInvalidArgument || out != nil {
			t.Fatalf("valid shape: rc=%d out=%v", rc, out)
		}
		if msg := tsGoString(tsGetLastError(h)); msg != "dispatcher: e2ee is not configured" {
			t.Fatal(msg)
		}
	}
}
