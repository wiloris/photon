package session

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// endless — кадр, не кончающийся в пределах limit: начало JSON-строки и хвост до 2×limit, пока читатель не
// уйдёт. Возвращает, сколько байт читатель принял. Хвост конечен, чтобы клиент без предела не исчерпал память
// процесса тестов, а различался числом принятых байт.
func endless(w io.Writer, limit int) int64 {
	n, err := io.WriteString(w, `{"ok":true,"data":"`)
	total := int64(n)
	if err != nil {
		return total
	}
	chunk := []byte(strings.Repeat("a", 64<<10))
	for total < int64(2*limit) {
		n, err := w.Write(chunk)
		total += int64(n)
		if err != nil {
			break
		}
	}
	return total
}

// slack — сколько сверх предела читатель может забрать буфером декодера.
const slack = 1 << 20

// Бесконечный ответ на действие — ErrMalformedFrame после MaxResponseBytes, а не рост памяти без предела.
func TestFrameLimit_Response(t *testing.T) {
	sent := make(chan int64, 1)
	s, _ := newReadySession(t, func(t *testing.T, idx int, srv io.ReadWriteCloser) {
		defer srv.Close()
		if idx == 0 {
			okHandshake(nil)(t, 0, srv)
			return
		}
		var hdr, payload map[string]interface{}
		if readFrames(t, srv, &hdr, &payload) != nil {
			return
		}
		sent <- endless(srv, MaxResponseBytes)
	}, ModeAction)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := s.Do(ctx, 211, []byte(`{}`)); !errors.Is(err, ErrMalformedFrame) {
		t.Fatalf("Do: %v, want ErrMalformedFrame", err)
	}
	if n := <-sent; n > MaxResponseBytes+slack {
		t.Fatalf("клиент принял %d байт ответа, предел %d", n, MaxResponseBytes)
	}
}

// Бесконечное подтверждение handshake — отказ подключения.
func TestFrameLimit_HandshakeAck(t *testing.T) {
	sent := make(chan int64, 1)
	conn := newFakeConn(t, func(t *testing.T, idx int, srv io.ReadWriteCloser) {
		defer srv.Close()
		var auth, mode map[string]interface{}
		if readFrames(t, srv, &auth, &mode) != nil {
			return
		}
		sent <- endless(srv, MaxAckBytes)
	})
	s, _ := New(Config{Transport: &fakeTransport{conn: conn}, Endpoint: "e", SessionToken: "tok", Mode: ModeAction})
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := s.Connect(ctx); !errors.Is(err, ErrMalformedFrame) {
		t.Fatalf("Connect: %v, want ErrMalformedFrame", err)
	}
	if n := <-sent; n > MaxAckBytes+slack {
		t.Fatalf("клиент принял %d байт подтверждения, предел %d", n, MaxAckBytes)
	}
}

// Push больше MaxPushBytes — отказ разбора; push в пределе принимается.
func TestFrameLimit_Push(t *testing.T) {
	s, conn := newReadySession(t, okHandshake(nil), ModeSubscribe)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn.pushes <- []byte(`{"event":"e","data":"` + strings.Repeat("a", MaxPushBytes) + `"}`)
	if _, err := s.AcceptPush(ctx); !errors.Is(err, ErrMalformedFrame) {
		t.Fatalf("push сверх предела: %v, want ErrMalformedFrame", err)
	}
	conn.pushes <- []byte(`{"event":"e","data":"` + strings.Repeat("a", MaxPushBytes-64) + `"}`)
	if p, err := s.AcceptPush(ctx); err != nil || p.Event != "e" {
		t.Fatalf("push в пределе: %v", err)
	}
}

// Тело DoStream сверх MaxStreamBody — ErrBodyTooLarge, и в sink не попадает больше предела; в пределе —
// доставляется целиком.
func TestFrameLimit_StreamBody(t *testing.T) {
	const max = 4096
	for _, tc := range []struct {
		size    int
		wantErr bool
	}{{max, false}, {max + 1, true}, {20 * max, true}} {
		body := bodyOf(tc.size)
		conn := newFakeConn(t, func(t *testing.T, idx int, srv io.ReadWriteCloser) {
			defer srv.Close()
			if idx == 0 {
				okHandshake(nil)(t, 0, srv)
				return
			}
			var hdr, pl map[string]any
			if readFrames(t, srv, &hdr, &pl) != nil {
				return
			}
			writeJSON(t, srv, map[string]any{"ok": true, "data": map[string]any{}, "body_length": len(body)})
			// Мелкими кусками: предел обязан считать накопленное, а не только размер одной записи.
			for off := 0; off < len(body); off += 512 {
				if _, err := srv.Write(body[off:min(off+512, len(body))]); err != nil {
					return
				}
			}
		})
		s, _ := New(Config{Transport: &fakeTransport{conn: conn}, Endpoint: "e", SessionToken: "tok", Mode: ModeAction, MaxStreamBody: max})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := s.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		var got countingSink
		_, err := s.DoStream(ctx, 701, []byte(`{"media_id":"m1"}`), nil, &got)
		cancel()
		s.Close()
		if tc.wantErr {
			if !errors.Is(err, ErrBodyTooLarge) || got.n > max {
				t.Fatalf("тело %d: %v, в sink %d байт", tc.size, err, got.n)
			}
		} else if err != nil || got.n != tc.size {
			t.Fatalf("тело %d в пределе: %v, в sink %d", tc.size, err, got.n)
		}
	}
	if s, _ := New(Config{Transport: &fakeTransport{}, Endpoint: "e", Mode: ModeAction}); s.cfg.MaxStreamBody != DefaultMaxStreamBody {
		t.Fatal("предел по умолчанию не выставлен")
	}
}

type countingSink struct{ n int }

func (c *countingSink) Write(p []byte) (int, error) { c.n += len(p); return len(p), nil }
