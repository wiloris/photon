package diag

import (
	"context"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
)

// Обёртка наблюдения не меняет поведения: необязательные интерфейсы
// транспорта и соединения проходят сквозь неё ровно тогда, когда их
// реализует обёрнутый объект.
//
// Найдено при переносе диагностики на линию с лестницей транспортов и входом
// устройства: обёртка, встраивающая ports.Transport/ports.Connection как
// интерфейс, прятала session.BrokenReporter (лестница переставала понижать
// молчащий QUIC до TCP — падал TestLadderTrust_QUICUpButMuteFallsToTCP) и
// session.ChannelBinder (вход устройства терял привязку к TLS-каналу,
// ADR-136 п. 2).

type plainTransport struct{ conn ports.Connection }

func (p *plainTransport) Connect(context.Context, ports.Endpoint) (ports.Connection, error) {
	return p.conn, nil
}
func (p *plainTransport) Close() error { return nil }

type reportingInner struct {
	plainTransport
	reported []ports.Endpoint
}

func (r *reportingInner) ReportBroken(ep ports.Endpoint) { r.reported = append(r.reported, ep) }

type plainConn struct{ ports.Connection }

func (plainConn) RemoteEndpoint() ports.Endpoint { return "" }
func (plainConn) Close() error                   { return nil }

type bindingConn struct{ plainConn }

func (bindingConn) ExportKeyingMaterial(label string, _ []byte, n int) ([]byte, error) {
	return []byte(label)[:n], nil
}

func newOptDiag(t *testing.T) *Diag {
	t.Helper()
	d, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestWrapTransportKeepsBrokenReporter(t *testing.T) {
	d := newOptDiag(t)
	inner := &reportingInner{}
	w := WrapTransport(inner, d, ConnAction)
	r, ok := w.(brokenReporter)
	if !ok {
		t.Fatal("обёртка спрятала ReportBroken обёрнутого транспорта")
	}
	r.ReportBroken("h:1")
	if len(inner.reported) != 1 || inner.reported[0] != "h:1" {
		t.Fatalf("ReportBroken не дошёл до обёрнутого: %v", inner.reported)
	}
	if _, ok := WrapTransport(&plainTransport{}, d, ConnAction).(brokenReporter); ok {
		t.Fatal("обёртка выдумала ReportBroken, которого у обёрнутого нет")
	}
}

func TestWrapConnectionKeepsChannelBinder(t *testing.T) {
	d := newOptDiag(t)
	c, err := WrapTransport(&plainTransport{conn: bindingConn{}}, d, ConnAction).Connect(context.Background(), "h:1")
	if err != nil {
		t.Fatal(err)
	}
	b, ok := c.(channelBinder)
	if !ok {
		t.Fatal("обёртка спрятала ExportKeyingMaterial соединения")
	}
	if got, err := b.ExportKeyingMaterial("abc", nil, 2); err != nil || string(got) != "ab" {
		t.Fatalf("ExportKeyingMaterial = %q, %v", got, err)
	}
	c2, _ := WrapTransport(&plainTransport{conn: plainConn{}}, d, ConnAction).Connect(context.Background(), "h:1")
	if _, ok := c2.(channelBinder); ok {
		t.Fatal("обёртка выдумала ExportKeyingMaterial, которого у соединения нет")
	}
}
