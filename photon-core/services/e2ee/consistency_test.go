package e2ee

import "testing"

// Правило ADR-147 §4: вердикты только текущих участников. Расхождение с устройством, которого в группе уже нет
// (удалено как отколовшееся или скомпрометированное), не мешает подтверждению и не делает клиента изолированным;
// то же расхождение с текущим участником — мешает.
func TestVerdictsOnlyOfCurrentMembers(t *testing.T) {
	self := Identity("bob", "b3")
	alice, removed := Identity("alice", "a1"), Identity("bob", "b2")
	ms := []Member{{Identity: self}, {Identity: alice}}
	c := ConvState{JoinEpoch: 2, Peers: map[string]PeerMark{
		string(alice):   {Epoch: 3, Agree: true},
		string(removed): {Epoch: 2, Agree: false},
	}}
	if !confirmed(c, ms, self) {
		t.Fatal("расхождение с удалённым устройством помешало подтверждению")
	}
	if isolated(c, ms, self) {
		t.Fatal("расхождение с удалённым устройством сделало изолированным")
	}
	withRemoved := append(ms, Member{Identity: removed})
	if confirmed(c, withRemoved, self) {
		t.Fatal("расхождение с текущим участником не помешало подтверждению")
	}
	c.Peers[string(alice)] = PeerMark{Epoch: 3, Agree: false}
	if !isolated(c, withRemoved, self) {
		t.Fatal("расхождения со всеми другими аккаунтами — не изоляция")
	}
}
