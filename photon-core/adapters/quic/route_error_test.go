package quic

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/wiloris/photon/photon-core/services/autodial"
)

// Классификация отказа подключения для лестницы: локальная ошибка транспорта (нет маршрута IPv6, EPERM
// отправки) — переход на следующую ступень; CRYPTO_ERROR (TLS, ServerTrust) — остановка; ошибка от сервера —
// не перекрашивается.
func TestDialErrorClassification(t *testing.T) {
	wrap := func(err error) error {
		switch {
		case isCryptoError(err):
			err = &TLSError{Err: err}
		case isLocalTransportFailure(err):
			err = &RouteError{Err: err}
		}
		return fmt.Errorf("quic: connect x: %w", err)
	}
	local := &quicgo.TransportError{ErrorCode: quicgo.InternalError, ErrorMessage: "write udp [::]:1->[2001:db8::1]:443: sendmsg: operation not permitted"}
	if err := wrap(local); !autodial.DefaultFallback(err) {
		t.Fatalf("локальная ошибка отправки не даёт перехода: %v", err)
	}
	crypto := &quicgo.TransportError{ErrorCode: 0x12a, ErrorMessage: "servertrust: цепочка"}
	if err := wrap(crypto); autodial.DefaultFallback(err) || !autodial.IsSecurityFailure(err) {
		t.Fatalf("CRYPTO_ERROR даёт переход: %v", err)
	}
	remote := &quicgo.TransportError{Remote: true, ErrorCode: quicgo.InternalError}
	var re *RouteError
	if err := wrap(remote); errors.As(err, &re) {
		t.Fatalf("ошибка сервера перекрашена в локальную: %v", err)
	}
}

// Настоящий отказ локальной отправки: адрес IPv6 вне маршрутов хоста (документационный 2001:db8::/32). На
// хосте с маршрутом по умолчанию IPv6 пакет уйдёт и ответа не будет — тогда испытание проверяет только, что
// таймаут тоже даёт переход.
func TestDialUnroutableIPv6FallsBack(t *testing.T) {
	tr := New(Config{HandshakeTimeout: 500 * time.Millisecond})
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := tr.Connect(ctx, "[2001:db8::1]:443")
	if err == nil {
		t.Fatal("подключение к документационному адресу удалось")
	}
	var ne net.Error
	if !errors.As(err, &ne) || !autodial.DefaultFallback(err) {
		t.Fatalf("отказ маршрута не даёт перехода лестнице: %v", err)
	}
	t.Logf("отказ: %v", err)
}
