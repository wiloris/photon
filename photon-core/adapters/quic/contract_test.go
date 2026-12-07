package quic

import (
	"context"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/tests/streamcontract"
)

// Контракт ports.Stream (ADR-144) на QUIC. Обе стороны — потоки этого
// адаптера: серверное соединение quic-go обёрнуто тем же connection, поэтому
// пир видит прерывание на языке порта (ErrStreamAborted), а не quic-go.
func TestStreamContract(t *testing.T) {
	streamcontract.Run(t, streamcontract.Caps{
		RemoteAbort:               true,
		StopNotifiesWhileSending:  true,
		StopNotifiesAfterSend:     true,
		AbortUnblocksStalledWrite: true,
		ConnLossExact:             true,
		StreamLimit:               100, // MaxIncomingStreams quic-go по умолчанию
	}, func(t *testing.T) streamcontract.Conns {
		srvc := make(chan quicgo.Connection, 1)
		srv := newTestServer(t, func(c quicgo.Connection) { srvc <- c })
		tr := New(Config{TLSConfig: srv.clientTLS()})
		t.Cleanup(func() { _ = tr.Close() })
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cli, err := tr.Connect(ctx, ports.Endpoint(srv.addr))
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		t.Cleanup(func() { _ = cli.Close() })
		var sc quicgo.Connection
		select {
		case sc = <-srvc:
		case <-time.After(5 * time.Second):
			t.Fatal("сервер не принял соединение")
		}
		server := &connection{conn: sc}
		t.Cleanup(func() { _ = server.Close() })
		return streamcontract.Conns{A: cli, B: server, CloseB: func() { _ = server.Close() }}
	})
}
