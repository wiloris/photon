package tcp

import (
	"testing"

	"github.com/wiloris/photon/photon-core/tests/streamcontract"
)

// Контракт ports.Stream (ADR-144) на TCP. Возможности — stream-contract.md
// §6–§7: RESET двунаправлен, отказ от приёма при открытой своей отправке
// только локальный, запись кадра в сокет не прерывается.
func TestStreamContract(t *testing.T) {
	streamcontract.Run(t, streamcontract.Caps{
		RemoteAbort:               true,
		AbortBothWays:             true,
		StopNotifiesWhileSending:  false,
		StopNotifiesAfterSend:     true,
		AbortUnblocksStalledWrite: false,
		ConnLossExact:             true,
		StreamLimit:               DefaultMaxStreams,
	}, func(t *testing.T) streamcontract.Conns {
		p := newPair(t)
		return streamcontract.Conns{A: p.client, B: p.server, CloseB: func() { _ = p.server.Close() }}
	})
}
