package dispatcher

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// SendActionContext: отмена контекста вызывающего прерывает вызов к молчащему серверу задолго до CallTimeout.
func TestSendActionContext_Cancel(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0") // UDP молчит: QUIC-рукопожатие не завершится
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	cfg, err := ParseConfig([]byte(`{"bridge":{"endpoint":"` + pc.LocalAddr().String() + `","session_token":"s","connect_timeout_ms":30000,"call_timeout_ms":30000,"tls":{"insecure_skip_verify":true}}}`))
	if err != nil {
		t.Fatal(err)
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(150 * time.Millisecond); cancel() }()
	start := time.Now()
	_, err = d.SendActionContext(ctx, 211, []byte(`{}`))
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("вызов прерван через %v — отмена не дошла до сети", took)
	}
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("ошибка %v, want context.Canceled", err)
	}
	if _, err := d.SendActionContext(ctx, 211, []byte(`{}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("уже отменённый контекст: %v", err)
	}
}
