package quic

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// Отказы TLS помечены для лестницы (docs/transport-trust.md §2.1) как отказ
// безопасности, недоступность — нет. Ошибка QUIC с TLS-кодом заодно
// сообщает net.ErrClosed, и без пометки её было бы легко принять за обрыв.

func security(err error) bool {
	var sf interface{ SecurityFailure() bool }
	return errors.As(err, &sf) && sf.SecurityFailure()
}

func connectQUIC(t *testing.T, conf *tls.Config, addr string, hs time.Duration) error {
	t.Helper()
	tr := New(Config{TLSConfig: conf, HandshakeTimeout: hs})
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := tr.Connect(ctx, ports.Endpoint(addr))
	if err == nil {
		c.Close()
	}
	return err
}

func TestConnect_TLSFailuresMarked(t *testing.T) {
	srv := newTestServer(t, nil)

	// Локальный отказ: цепочка до неизвестного корня.
	if err := connectQUIC(t, &tls.Config{ServerName: "localhost", NextProtos: []string{defaultALPN}}, srv.addr, 2*time.Second); !security(err) {
		t.Fatalf("недоверенный сертификат не помечен: %v", err)
	}

	// Локальный отказ проверки вызывающего (так встаёт ServerTrust): помечен
	// и исходная ошибка различима.
	errTrust := errors.New("trust: rejected")
	conf := srv.clientTLS()
	conf.VerifyConnection = func(tls.ConnectionState) error { return errTrust }
	err := connectQUIC(t, conf, srv.addr, 2*time.Second)
	if !security(err) || !errors.Is(err, errTrust) {
		t.Fatalf("отказ VerifyConnection: %v (помечен %v)", err, security(err))
	}

	// Удалённый отказ: сервер не знает ALPN клиента.
	conf = srv.clientTLS()
	conf.NextProtos = []string{"photon-tcp-v1"}
	if err := connectQUIC(t, conf, srv.addr, 2*time.Second); !security(err) {
		t.Fatalf("удалённый alert не помечен: %v", err)
	}
}

// Молчащий адрес — таймаут рукопожатия: net.Error без пометки, лестница
// идёт дальше.
func TestConnect_SilentPeerNotMarked(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	err = connectQUIC(t, &tls.Config{ServerName: "localhost", NextProtos: []string{defaultALPN}}, pc.LocalAddr().String(), 300*time.Millisecond)
	var ne net.Error
	if err == nil || security(err) || !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("молчащий адрес: %v — want таймаут без пометки", err)
	}
}
