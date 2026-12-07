package servertrust

import (
	"strings"
	"testing"
)

// ADR-141, переходный этап: тип статуса Photon и прежний тип принимаются оба, состояние продолжается через
// смену типа без потери защиты от отката, чужие типы — отказ шага 1.

func (r *freshRig) statusTyped(ptype string, version uint64) []byte {
	p := payloadJSON(version, r.now.Add(-day), nil, nil, nil)
	env, err := SignEnvelope(ptype, []byte(p), r.rootKey(0), r.rootKey(1))
	if err != nil {
		r.t.Fatal(err)
	}
	return env
}

func TestStatusNamespace_BothTypesAccepted(t *testing.T) {
	if PayloadType == LegacyPayloadType || PayloadType != "application/vnd.photon.server-trust-status.v1+json" {
		t.Fatalf("типы статуса: %q / %q", PayloadType, LegacyPayloadType)
	}
	r := newFreshRig(t) // базовый статус v3 — уже типа Photon
	// Прежний тип, следующая версия — применяется.
	res, st := r.v.ApplyStatus(r.st, r.statusTyped(LegacyPayloadType, 4), r.now, r.now)
	if res.Outcome != Applied {
		t.Fatalf("прежний тип v4: %v", res)
	}
	// Снова Photon, следующая версия — применяется.
	res, st = r.v.ApplyStatus(st, r.statusTyped(PayloadType, 5), r.now, r.now)
	if res.Outcome != Applied {
		t.Fatalf("тип Photon v5: %v", res)
	}
	// Откат не проходит ни под одним именем типа.
	for _, ptype := range []string{PayloadType, LegacyPayloadType} {
		if res, _ := r.v.ApplyStatus(st, r.statusTyped(ptype, 4), r.now, r.now); res.Outcome != Stale {
			t.Errorf("откат на v4 типом %q: %v, want stale", ptype, res)
		}
	}
	// Тот же payload под другим именем типа — повтор той же версии, а не новая версия и не конфликт.
	if res, _ := r.v.ApplyStatus(st, r.statusTyped(LegacyPayloadType, 5), r.now, r.now); res.Outcome != Replay {
		t.Errorf("v5 прежним типом после v5 Photon: %v, want replay", res)
	}
	// Подписи по-прежнему 2 из 3: прежний тип с одной подписью — отказ.
	p := payloadJSON(6, r.now.Add(-day), nil, nil, nil)
	one, _ := SignEnvelope(LegacyPayloadType, []byte(p), r.rootKey(0))
	if res, _ := r.v.ApplyStatus(st, one, r.now, r.now); res.Outcome == Applied {
		t.Fatalf("прежний тип с одной подписью принят: %v", res)
	}
}

// Подпись связана с типом (PAE): статус, подписанный одним именем, не проверяется, если имя в конверте
// подменено на другое допустимое.
func TestStatusNamespace_TypeBoundBySignature(t *testing.T) {
	r := newFreshRig(t)
	p := payloadJSON(4, r.now.Add(-day), nil, nil, nil)
	env, err := SignEnvelope(LegacyPayloadType, []byte(p), r.rootKey(0), r.rootKey(1))
	if err != nil {
		t.Fatal(err)
	}
	swapped := []byte(strings.Replace(string(env), LegacyPayloadType, PayloadType, 1))
	if res, _ := r.v.ApplyStatus(r.st, swapped, r.now, r.now); res.Outcome == Applied {
		t.Fatalf("тип подменён после подписи — принято: %v", res)
	}
}

// Типы статуса не совпадают ни с одним другим типом, который подписывают те же ключи (делегирование —
// корни, свежесть — делегированный ключ): иначе двойной приём позволил бы выдать один документ за другой.
func TestStatusTypesDisjointFromOtherTypes(t *testing.T) {
	for _, other := range []string{DelegationType, FreshnessType} {
		if StatusPayloadType(other) {
			t.Fatalf("тип %q принимается как статус", other)
		}
	}
	for _, bad := range []string{"", "application/vnd.photon.server-trust-status.v2+json", "application/vnd.example.server-trust-status.v1+json"} {
		if StatusPayloadType(bad) {
			t.Errorf("тип %q принят как статус", bad)
		}
	}
	r := newFreshRig(t)
	if res, _ := r.v.ApplyStatus(r.st, r.statusTyped(DelegationType, 4), r.now, r.now); res.Outcome != Rejected1 {
		t.Fatalf("статус под типом делегирования: %v, want status:1", res)
	}
}
