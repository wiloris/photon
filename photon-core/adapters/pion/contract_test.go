package pion

import (
	"testing"

	"github.com/wiloris/photon/photon-core/tests/streamcontract"
)

// Контракт ports.Stream (ADR-144) на SCTP. Обещается только то, что SCTP
// умеет (stream-contract.md §6–§7): удалённого прерывания и удалённого отказа
// от приёма нет — набор проверяет записанную деградацию (пир видит io.EOF,
// отказ локален), а не пропускает эти пункты.
func TestStreamContract(t *testing.T) {
	streamcontract.Run(t, streamcontract.Caps{
		RemoteAbort:               false,
		StopNotifiesWhileSending:  false,
		StopNotifiesAfterSend:     false,
		AbortUnblocksStalledWrite: false, // Write не блокируется вовсе (BlockWrite выключен)
		ConnLossExact:             false, // best effort, §6
		WriteNeverBlocks:          true,
	}, func(t *testing.T) streamcontract.Conns {
		a, b := newPeer(t), newPeer(t)
		as, bs := connect(t, a, b)
		return streamcontract.Conns{A: as, B: bs, CloseB: func() { _ = bs.Close() }}
	})
}
