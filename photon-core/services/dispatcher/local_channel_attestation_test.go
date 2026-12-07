package dispatcher

import (
	"context"
	"errors"
	"github.com/wiloris/photon/photon-core/services/session"
	"testing"
)

func TestChannelAttestationActionBoundaries(t *testing.T) {
	for action, cases := range map[int32][]string{
		852: {`{}`, `null`, `[]`, `{"creation_request_id":"r","document":null}`, `{"creation_request_id":"r","conversation_id":""}`, `{"creation_request_id":"r","creation_request_id":"s"}`, `{"creation_request_id":3}`},
		853: {`{}`, `null`, `{"conversation_id":"c","document":null}`, `{"conversation_id":"c","document":{},"creation_request_id":null}`, `{"conversation_id":"c","document":{"unknown":null}}`, `{"conversation_id":"c","document":{"version":1,"version":2}}`},
	} {
		for _, raw := range cases {
			_, err := (&Dispatcher{}).e2eeAction(context.Background(), action, []byte(raw))
			if !errors.Is(err, session.ErrInvalidPayload) {
				t.Fatalf("action %d %s: %v", action, raw, err)
			}
		}
	}
	for action, raw := range map[int32]string{852: `{"creation_request_id":"r"}`, 853: `{"conversation_id":"c","document":{}}`} {
		_, err := (&Dispatcher{}).e2eeAction(context.Background(), action, []byte(raw))
		if !errors.Is(err, ErrE2EEUnavailable) {
			t.Fatalf("valid shape must reach configured-client gate: %d %v", action, err)
		}
	}
}
