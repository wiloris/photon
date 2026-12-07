package servertrust

import (
	"crypto/x509"
	"flag"
	"testing"
	"time"
)

// T-1 (PC-1) и T-2 (PC-2): векторы EKU листа и CA и альтернативных путей — отдельным файлом
// eku-paths.json. Генерируется своим флагом: существующие chain/status/sequences/expired-root.json
// (107 векторов, их же читает Kotlin `:servertrust`) этим генератором не перезаписываются.
//
//	go test ./servertrust/ -run TestGeneratePCVectors -args -update-pc
var updatePC = flag.Bool("update-pc", false, "перегенерировать eku-paths.json набора -vectors-set")

func TestGeneratePCVectors(t *testing.T) {
	if !*updatePC {
		t.Skip("генерация только с -args -update-pc")
	}
	pickSet(t)
	rootSpec := func(cn string) spec {
		return spec{cn: gen.cn + " root " + cn, ca: true, pathLen: 2, nb: t0.Add(-365 * day), na: t0.Add(20 * 365 * day)}
	}
	interSpec := func(cn string, eku []x509.ExtKeyUsage, pol ...string) spec {
		return spec{cn: gen.cn + " " + cn, ca: true, pathLen: 0, policies: pol, eku: eku,
			nb: t0.Add(-30 * day), na: t0.Add(5 * 365 * day)}
	}
	leafSpec := func(cn string, eku []x509.ExtKeyUsage) spec {
		return spec{cn: gen.cn + " leaf " + cn, pathLen: -1, policies: []string{oidBridge}, ip: ipBridge,
			eku: eku, nb: t0.Add(-24 * hour), na: t0.Add(44 * day)}
	}
	sa := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	anyEKU := []x509.ExtKeyUsage{x509.ExtKeyUsageAny}

	R1, R2, R3 := mk(t, rootSpec("R1"), nil), mk(t, rootSpec("R2"), nil), mk(t, rootSpec("R3"), nil)
	Ib := mk(t, interSpec("I_bridge", sa, oidBridge), R1)
	IbAny := mk(t, interSpec("I_bridge anyEKU", anyEKU, oidBridge), R1)
	IbNone := mk(t, interSpec("I_bridge no EKU", nil, oidBridge), R1)

	LnoEKU := mk(t, leafSpec("no EKU", nil), Ib)
	LanyEKU := mk(t, leafSpec("anyEKU only", anyEKU), Ib)
	LsaAny := mk(t, leafSpec("serverAuth + anyEKU", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageAny}), Ib)
	LunderAny := mk(t, leafSpec("under anyEKU CA", sa), IbAny)
	LunderNone := mk(t, leafSpec("under no-EKU CA", sa), IbNone)

	// PC-2: один ключ промежуточного — два сертификата (от R1 и перекрёстный от R2).
	Ialt := mk(t, interSpec("I_alt", sa, oidBridge), R1)
	altX := interSpec("I_alt cross by R2", sa, oidBridge)
	altX.pubOf = Ialt
	IaltX := mk(t, altX, R2)
	Lalt := mk(t, leafSpec("alt paths", sa), Ialt)
	// Тот же ключ: сертификат от R1 без политики точки, перекрёстный от R2 — с политикой.
	Ipol := mk(t, interSpec("I_pol no policy by R1", sa), R1)
	polX := interSpec("I_pol with policy by R2", sa, oidBridge)
	polX.pubOf = Ipol
	IpolX := mk(t, polX, R2)
	Lpol := mk(t, leafSpec("alt paths policy", sa), Ipol)
	// Зеркально: сертификат от R1 с политикой, перекрёстный от R2 — без (проходящий путь — другой по порядку).
	Ipol2 := mk(t, interSpec("I_pol2 with policy by R1", sa, oidBridge), R1)
	pol2X := interSpec("I_pol2 no policy by R2", sa)
	pol2X.pubOf = Ipol2
	Ipol2X := mk(t, pol2X, R2)
	Lpol2 := mk(t, leafSpec("alt paths policy mirrored", sa), Ipol2)
	// Оба сертификата ключа без политики.
	Inop := mk(t, interSpec("I_nopol by R1", sa), R1)
	nopX := interSpec("I_nopol cross by R2", sa)
	nopX.pubOf = Inop
	InopX := mk(t, nopX, R2)
	Lnop := mk(t, leafSpec("alt paths no policy", sa), Inop)

	b := newBuilder(t, R1, R2, R3)
	for name, n := range map[string]*node{
		"I_bridge": Ib, "I_any": IbAny, "I_none": IbNone,
		"L_no_eku": LnoEKU, "L_any_eku": LanyEKU, "L_sa_any": LsaAny, "L_under_any": LunderAny, "L_under_none": LunderNone,
		"I_alt": Ialt, "I_alt_x": IaltX, "L_alt": Lalt,
		"I_pol": Ipol, "I_pol_x": IpolX, "L_pol": Lpol,
		"I_pol2": Ipol2, "I_pol2_x": Ipol2X, "L_pol2": Lpol2,
		"I_nop": Inop, "I_nop_x": InopX, "L_nop": Lnop,
	} {
		b.cert(name, n)
	}
	none := []string{}
	var zero time.Time
	empty := st(0, "", none, none, zero, zero)
	ok := func(l *node) vState { return st(0, "", none, none, zero, l.cert.NotBefore) }
	one := func(name, why string, chain []string, expect string, init, final vState) {
		b.add(vector{Name: name, Why: why, State: init, Steps: []vStep{chainStep(chain, "bridge", ipBridge, t0, expect)}, FinalState: final})
	}
	// PC-1 (спецификация §4 шаг 3).
	one("p01-leaf-no-eku", "PC-1: у листа нет расширения EKU — serverAuth отсутствует (Go считает такой лист допустимым)", []string{"L_no_eku", "I_bridge"}, "eku", empty, empty)
	one("p02-leaf-any-eku-only", "PC-1: у листа только anyExtendedKeyUsage — serverAuth отсутствует", []string{"L_any_eku", "I_bridge"}, "eku", empty, empty)
	one("p03-leaf-serverauth-and-any", "лист с serverAuth и anyEKU — serverAuth есть", []string{"L_sa_any", "I_bridge"}, "ok", empty, ok(LsaAny))
	one("p04-ca-any-eku", "CA с anyExtendedKeyUsage допустим (шаг 3)", []string{"L_under_any", "I_any"}, "ok", empty, ok(LunderAny))
	one("p05-ca-no-eku", "CA без расширения EKU допустим (шаг 3 касается CA, у которых EKU есть)", []string{"L_under_none", "I_none"}, "ok", empty, ok(LunderNone))
	// PC-2 (спецификация §4, «если путей несколько»).
	disR1 := st(0, "", none, ids(R1), zero, zero)
	one("p10-alt-path-one-root-distrusted", "PC-2: два пути через один ключ промежуточного (R1 и перекрёстный R2); R1 недоверен — путь через R2 принят",
		[]string{"L_alt", "I_alt", "I_alt_x"}, "ok", disR1, st(0, "", none, ids(R1), zero, Lalt.cert.NotBefore))
	disBoth := st(0, "", none, ids(R1, R2), zero, zero)
	one("p11-alt-path-both-roots-distrusted", "PC-2: оба корня путей недоверены — пути нет", []string{"L_alt", "I_alt", "I_alt_x"}, "untrusted", disBoth, disBoth)
	one("p12-alt-path-first-fails-policy", "PC-2: путь через сертификат от R1 нарушает политику, через перекрёстный от R2 — проходит; цепочка принимается",
		[]string{"L_pol", "I_pol", "I_pol_x"}, "ok", empty, ok(Lpol))
	one("p12b-alt-path-other-fails-policy", "PC-2 (зеркально p12): нарушает политику перекрёстный путь, проходит путь от R1 — вместе с p12 ловит выбор любого фиксированного пути",
		[]string{"L_pol2", "I_pol2", "I_pol2_x"}, "ok", empty, ok(Lpol2))
	one("p13-alt-path-all-fail-policy", "PC-2: оба пути нарушают политику — отказ policy", []string{"L_nop", "I_nop", "I_nop_x"}, "policy", empty, empty)
	b.write("eku-paths.json")
}
