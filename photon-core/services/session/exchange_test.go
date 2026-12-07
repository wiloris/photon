package session

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

func TestExchangeRetriesReadButDoesNotRepeatMutationAfterLostReply(t *testing.T) {
	for _, tc := range []struct {
		name     string
		retry    bool
		attempts int
	}{{"status", true, 2}, {"mutation", false, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			var dialed int
			tr := &fakeTransport{next: func() (ports.Connection, error) {
				dialed++
				answer := dialed > 1
				return newFakeConn(t, func(_ *testing.T, _ int, stream io.ReadWriteCloser) {
					defer stream.Close()
					body := make([]byte, 3)
					if _, err := io.ReadFull(stream, body); err != nil {
						return
					}
					if answer {
						_, _ = io.WriteString(stream, `{"ok":true,"data":{"status":"none"}}`)
					}
				}), nil
			}}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := oneShot(ctx, tr, "127.0.0.1:443", tc.retry, func(ports.Connection) ([]byte, error) {
				return []byte("{}\n"), nil
			})
			if dialed != tc.attempts || (tc.retry && err != nil) || (!tc.retry && !errors.Is(err, io.EOF)) {
				t.Fatalf("attempts=%d, error=%v", dialed, err)
			}
		})
	}
}
