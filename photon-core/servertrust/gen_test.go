package servertrust

// Генератор общих тестовых векторов (docs/server-trust.md §9).
//
//	go test -run TestGenerateVectors ./servertrust -args -update
//
// Ключи — ТЕСТОВЫЕ: создаются в памяти на время генерации и нигде не сохраняются; в файлы попадают
// только сертификаты (открытые ключи) и подписанные конверты. Ожидаемые исходы и состояния заданы
// здесь по сценарию, а не вычислены проверяемым кодом — TestVectors сверяет с ними реализацию.
// Повторная генерация даёт другие ключи и подписи (ECDSA недетерминирован), но те же ожидания.

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "перегенерировать набор векторов (-vectors-set: photon | legacy)")

// vectorsSet — какой набор порождает генератор. photon — набор пространства имён Photon (ADR-141); legacy —
// прежний набор, общий с реализацией на Kotlin: он заморожен, а порождение его заново сохранено только ради
// воспроизводимости (новые сертификаты — новые байты, и обе реализации обновляли бы его вместе).
var vectorsSet = flag.String("vectors-set", "photon", "набор векторов: photon | legacy")

// genSet — параметры набора векторов.
type genSet struct{ dir, format, ptype, cn string }

var vectorSets = map[string]genSet{
	"photon": {filepath.Join("testdata", "vectors-photon"), "photon-server-trust-vectors/1", PayloadType, "PHOTON TEST ONLY"},
	"legacy": {filepath.Join("testdata", "vectors"), "engram-server-trust-vectors/1", LegacyPayloadType, "ENGRAM TEST ONLY"},
}

// gen — набор текущего прогона генератора.
var gen genSet

func pickSet(t *testing.T) {
	g, ok := vectorSets[*vectorsSet]
	if !ok {
		t.Fatalf("-vectors-set %q: ожидается photon или legacy", *vectorsSet)
	}
	gen = g
}

const testOnlyNotice = "ТОЛЬКО ДЛЯ ТЕСТОВ. Корни, промежуточные и листы созданы генератором " +
	"servertrust/gen_test.go; закрытые ключи не сохранялись. Не использовать как рабочие."

var (
	t0       = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	hour     = time.Hour
	day      = 24 * time.Hour
	ipBridge = "203.0.113.10"
	ipEnstor = "203.0.113.11"
	// Тестовые OID политик: документационный PEN 32473 (RFC 5612, «Example Enterprise Number for
	// Documentation Use») — только испытания. Рабочие — 1.3.6.1.4.1.<PEN владельца>.1.1 / .1.2 (ADR §4.2).
	// Дуги короткие: 2.25.<UUID> (128 бит) не разбирает Go < 1.22, которым собран Mattermost 9.11.18.
	oidBridge = "1.3.6.1.4.1.32473.1.1"
	oidEnstor = "1.3.6.1.4.1.32473.1.2"
)

// ---------- тестовое PKI ----------

type node struct {
	cert *x509.Certificate
	key  any // *ecdsa.PrivateKey или *rsa.PrivateKey
}

type spec struct {
	cn       string
	ca       bool
	pathLen  int // -1 — без ограничения
	policies []string
	eku      []x509.ExtKeyUsage
	ip       string
	nb, na   time.Time
	rsaKey   bool
	pubOf    *node // взять ключ этого узла (перекрёстный сертификат)
}

func newECKey(t *testing.T) *ecdsa.PrivateKey {
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func mk(t *testing.T, s spec, parent *node) *node {
	t.Helper()
	var key any
	var pub any
	switch {
	case s.pubOf != nil:
		key = s.pubOf.key
		pub = s.pubOf.cert.PublicKey
	case s.rsaKey:
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		key, pub = k, &k.PublicKey
	default:
		k := newECKey(t)
		key, pub = k, &k.PublicKey
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: s.cn},
		NotBefore:             s.nb,
		NotAfter:              s.na,
		BasicConstraintsValid: true,
		IsCA:                  s.ca,
		ExtKeyUsage:           s.eku,
	}
	if s.ca {
		tmpl.KeyUsage = x509.KeyUsageCertSign | x509.KeyUsageCRLSign
		if s.pathLen == 0 {
			tmpl.MaxPathLen, tmpl.MaxPathLenZero = 0, true
		} else {
			tmpl.MaxPathLen = s.pathLen
		}
	} else {
		tmpl.KeyUsage = x509.KeyUsageDigitalSignature
	}
	if s.ip != "" {
		tmpl.IPAddresses = []net.IP{net.ParseIP(s.ip)}
	}
	if len(s.policies) > 0 {
		tmpl.ExtraExtensions = []pkix.Extension{policiesExt(t, s.policies...)}
	}
	if s.pubOf != nil {
		tmpl.Subject = s.pubOf.cert.Subject
		tmpl.SubjectKeyId = s.pubOf.cert.SubjectKeyId
	}
	pcert, pkey := tmpl, key
	if parent != nil {
		pcert, pkey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, pcert, pub, pkey)
	if err != nil {
		t.Fatalf("%s: %v", s.cn, err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &node{c, key}
}

// policiesExt — certificatePolicies (2.5.29.32) вручную: генератор не зависит от длины дуг (прежние векторы
// несли 128-битную дугу 2.25.<UUID>, которую asn1.ObjectIdentifier не вмещает).
func policiesExt(t *testing.T, oids ...string) pkix.Extension {
	var seq []byte
	for _, o := range oids {
		seq = append(seq, derTLV(0x30, derOID(t, o))...)
	}
	return pkix.Extension{Id: asn1.ObjectIdentifier{2, 5, 29, 32}, Value: derTLV(0x30, seq)}
}

func derOID(t *testing.T, dotted string) []byte {
	parts := strings.Split(dotted, ".")
	arcs := make([]*big.Int, len(parts))
	for i, p := range parts {
		n, ok := new(big.Int).SetString(p, 10)
		if !ok {
			t.Fatalf("OID %q", dotted)
		}
		arcs[i] = n
	}
	first := new(big.Int).Add(new(big.Int).Mul(arcs[0], big.NewInt(40)), arcs[1])
	var body []byte
	for _, a := range append([]*big.Int{first}, arcs[2:]...) {
		body = append(body, base128(a)...)
	}
	return derTLV(0x06, body)
}

func base128(n *big.Int) []byte {
	if n.Sign() == 0 {
		return []byte{0}
	}
	var out []byte
	x := new(big.Int).Set(n)
	m := big.NewInt(0x7f)
	for x.Sign() > 0 {
		b := byte(new(big.Int).And(x, m).Int64())
		out = append([]byte{b}, out...)
		x.Rsh(x, 7)
	}
	for i := 0; i < len(out)-1; i++ {
		out[i] |= 0x80
	}
	return out
}

func derTLV(tag byte, body []byte) []byte {
	n := len(body)
	switch {
	case n < 0x80:
		return append([]byte{tag, byte(n)}, body...)
	case n < 0x100:
		return append([]byte{tag, 0x81, byte(n)}, body...)
	default:
		return append([]byte{tag, 0x82, byte(n >> 8), byte(n)}, body...)
	}
}

func pemOf(c *x509.Certificate) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Raw}))
}

// ---------- статусы ----------

type signer struct {
	key   *ecdsa.PrivateKey
	keyid string
	bad   bool // подпись верной длины, но не проверяющаяся
}

func payloadJSON(version uint64, issued time.Time, revoked, distrusted []string, mlnb *time.Time) string {
	q := func(xs []string) string {
		out := make([]string, len(xs))
		for i, x := range xs {
			out[i] = `"` + x + `"`
		}
		return "[" + strings.Join(out, ",") + "]"
	}
	s := fmt.Sprintf(`{"version":%d,"issued_at":"%s","revoked_intermediates":%s,"distrusted_roots":%s`,
		version, fmtTime(issued), q(revoked), q(distrusted))
	if mlnb != nil {
		s += fmt.Sprintf(`,"min_leaf_not_before":"%s"`, fmtTime(*mlnb))
	}
	return s + "}"
}

func envelopeJSON(t *testing.T, ptype, payload string, signers ...signer) string {
	digest := sha256.Sum256(PAE(ptype, []byte(payload)))
	var sigs []string
	for _, s := range signers {
		sig, err := ecdsa.SignASN1(rand.Reader, s.key, digest[:])
		if err != nil {
			t.Fatal(err)
		}
		if s.bad {
			sig, _ = ecdsa.SignASN1(rand.Reader, s.key, bytes.Repeat([]byte{1}, 32))
		}
		e := `{"sig":"` + base64.StdEncoding.EncodeToString(sig) + `"`
		if s.keyid != "" {
			e += `,"keyid":"` + s.keyid + `"`
		}
		sigs = append(sigs, e+"}")
	}
	return `{"payloadType":"` + ptype + `","payload":"` + base64.StdEncoding.EncodeToString([]byte(payload)) +
		`","signatures":[` + strings.Join(sigs, ",") + `]}`
}

// ---------- построитель файла ----------

type builder struct {
	t  *testing.T
	vf vectorFile
}

func newBuilder(t *testing.T, roots ...*node) *builder {
	b := &builder{t: t, vf: vectorFile{
		Format: gen.format, TestOnly: testOnlyNotice,
		Endpoints: map[string]string{"bridge": oidBridge, "enstor": oidEnstor},
		Certs:     map[string]string{}, Envelopes: map[string]string{},
	}}
	for _, r := range roots {
		b.vf.Roots = append(b.vf.Roots, pemOf(r.cert))
	}
	return b
}

func (b *builder) cert(name string, n *node) string { b.vf.Certs[name] = pemOf(n.cert); return name }
func (b *builder) env(name, json string) string     { b.vf.Envelopes[name] = json; return name }
func (b *builder) add(v vector)                     { b.vf.Vectors = append(b.vf.Vectors, v) }

func (b *builder) write(name string) {
	out, err := json.MarshalIndent(b.vf, "", "  ")
	if err != nil {
		b.t.Fatal(err)
	}
	p := filepath.Join(gen.dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		b.t.Fatal(err)
	}
	if err := os.WriteFile(p, append(out, '\n'), 0o644); err != nil {
		b.t.Fatal(err)
	}
}

// st — ожидаемое состояние; payload — исходный JSON payload (или "").
func st(version uint64, payload string, revoked, distrusted []string, mlnb, tf time.Time) vState {
	v := vState{Version: version, PayloadB64: base64.StdEncoding.EncodeToString([]byte(payload)),
		Revoked: sortedCopy(revoked), Distrusted: sortedCopy(distrusted)}
	if !mlnb.IsZero() {
		x := fmtTime(mlnb)
		v.MinLeafNotBefore = &x
	}
	if !tf.IsZero() {
		x := fmtTime(tf)
		v.TFloor = &x
	}
	return v
}

func sortedCopy(xs []string) []string {
	out := append([]string{}, xs...)
	sort.Strings(out)
	return out
}

func ts(x time.Time) string  { return fmtTime(x) }
func tp(x time.Time) *string { s := fmtTime(x); return &s }
func ids(ns ...*node) []string {
	out := make([]string, len(ns))
	for i, n := range ns {
		out[i] = KeyID(n.cert)
	}
	return out
}

func chainStep(names []string, ep, addr string, clock time.Time, expect string) vStep {
	return vStep{Op: "chain", Chain: names, Endpoint: ep, Addr: addr, Clock: ts(clock), Expect: expect}
}

func statusStep(env string, clock, u time.Time, expect string) vStep {
	return vStep{Op: "status", Envelope: env, Clock: ts(clock), U: tp(u), Expect: expect}
}

func baselineStep(env string, clock time.Time, expect string) vStep {
	return vStep{Op: "status", Envelope: env, Clock: ts(clock), Baseline: true, Expect: expect}
}

// ---------- сценарии ----------

func TestGenerateVectors(t *testing.T) {
	if !*update {
		t.Skip("генерация только с -args -update")
	}
	pickSet(t)

	rootSpec := func(cn string) spec {
		return spec{cn: gen.cn + " root " + cn, ca: true, pathLen: 2, nb: t0.Add(-365 * day), na: t0.Add(20 * 365 * day)}
	}
	interSpec := func(cn string, pol ...string) spec {
		return spec{cn: gen.cn + " " + cn, ca: true, pathLen: 0, policies: pol,
			eku: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, nb: t0.Add(-30 * day), na: t0.Add(5 * 365 * day)}
	}
	leafSpec := func(cn, ip string, pol ...string) spec {
		return spec{cn: gen.cn + " leaf " + cn, pathLen: -1, policies: pol, ip: ip,
			eku: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, nb: t0.Add(-24 * hour), na: t0.Add(44 * day)}
	}

	R1, R2, R3 := mk(t, rootSpec("R1"), nil), mk(t, rootSpec("R2"), nil), mk(t, rootSpec("R3"), nil)
	F := mk(t, rootSpec("F (foreign, not in build)"), nil)
	R1n := mk(t, rootSpec("R1-next"), nil)
	r3e := rootSpec("R3-expired")
	r3e.na = t0.Add(-24 * hour)
	R3e := mk(t, r3e, nil)

	Ib := mk(t, interSpec("I_bridge", oidBridge), R1)
	Ie := mk(t, interSpec("I_enstor", oidEnstor), R1)
	Ib2 := mk(t, interSpec("I_bridge by R2", oidBridge), R2)
	Iold := mk(t, interSpec("I_old", oidBridge), R1)
	pl1 := interSpec("I_bridge pathLen 1", oidBridge)
	pl1.pathLen = 1
	Ipl1 := mk(t, pl1, R1)
	Inopol := mk(t, interSpec("I_bridge no policy"), R1)
	cli := interSpec("I_bridge clientAuth", oidBridge)
	cli.eku = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	Icli := mk(t, cli, R1)
	If := mk(t, interSpec("I_bridge foreign", oidBridge), F)
	xs := spec{cn: "cross", ca: true, pathLen: 1, nb: t0.Add(-30 * day), na: t0.Add(10 * 365 * day), pubOf: R1n}
	XR1n := mk(t, xs, R1)
	Ibn := mk(t, interSpec("I_bridge by R1-next", oidBridge), R1n)
	Ix := mk(t, interSpec("I_bridge by R3-expired", oidBridge), R3e)

	Lb := mk(t, leafSpec("bridge", ipBridge, oidBridge), Ib)
	Le := mk(t, leafSpec("enstor", ipEnstor, oidEnstor), Ie)
	Lb2 := mk(t, leafSpec("bridge via R2", ipBridge, oidBridge), Ib2)
	lca := leafSpec("bridge CA", ipBridge, oidBridge)
	lca.ca, lca.pathLen = true, -1
	Lca := mk(t, lca, Ib)
	lrsa := leafSpec("bridge RSA", ipBridge, oidBridge)
	lrsa.rsaKey = true
	Lrsa := mk(t, lrsa, Ib)
	lcli := leafSpec("bridge clientAuth", ipBridge, oidBridge)
	lcli.eku = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	Lcli := mk(t, lcli, Ib)
	Lpol := mk(t, leafSpec("bridge with enstor policy", ipBridge, oidEnstor), Ib)
	Lip := mk(t, leafSpec("bridge other IP", "203.0.113.99", oidBridge), Ib)
	lnew := leafSpec("bridge newer", ipBridge, oidBridge)
	lnew.nb, lnew.na = t0.Add(9*day), t0.Add(53*day)
	Lnew := mk(t, lnew, Ib)
	Lpl1 := mk(t, leafSpec("under pathLen 1", ipBridge, oidBridge), Ipl1)
	Lnopol := mk(t, leafSpec("under no-policy", ipBridge, oidBridge), Inopol)
	Licli := mk(t, leafSpec("under clientAuth CA", ipBridge, oidBridge), Icli)
	Lf := mk(t, leafSpec("foreign", ipBridge, oidBridge), If)
	Lbn := mk(t, leafSpec("bridge via R1-next", ipBridge, oidBridge), Ibn)
	Lx := mk(t, leafSpec("bridge via R3-expired", ipBridge, oidBridge), Ix)

	k := func(n *node) *ecdsa.PrivateKey { return n.key.(*ecdsa.PrivateKey) }
	sg := func(ns ...*node) []signer {
		out := make([]signer, len(ns))
		for i, n := range ns {
			out[i] = signer{key: k(n)}
		}
		return out
	}
	none := []string{}
	var zero time.Time
	U := t0 // notBefore листа Lb + 24 ч — время выпуска листа доставившего соединения

	// ======================= chain.json =======================
	{
		b := newBuilder(t, R1, R2, R3)
		for name, n := range map[string]*node{"L_bridge": Lb, "I_bridge": Ib, "L_enstor": Le, "I_enstor": Ie,
			"L_bridge_R2": Lb2, "I_bridge_R2": Ib2, "L_ca": Lca, "L_rsa": Lrsa, "L_clientauth": Lcli,
			"L_enstor_policy": Lpol, "L_other_ip": Lip, "L_newer": Lnew, "L_pathlen1": Lpl1, "I_pathlen1": Ipl1,
			"L_nopolicy_issuer": Lnopol, "I_nopolicy": Inopol, "L_under_clientauth": Licli, "I_clientauth": Icli,
			"L_foreign": Lf, "I_foreign": If, "L_next": Lbn, "I_next": Ibn, "X_next_by_R1": XR1n} {
			b.cert(name, n)
		}
		lb := []string{"L_bridge", "I_bridge"}
		nb := Lb.cert.NotBefore
		empty := st(0, "", none, none, zero, zero)
		okTF := st(0, "", none, none, zero, nb)
		one := func(name, why string, chain []string, ep, addr string, clock time.Time, expect string, init, final vState) {
			b.add(vector{Name: name, Why: why, State: init, Steps: []vStep{chainStep(chain, ep, addr, clock, expect)}, FinalState: final})
		}
		one("c01-ok-bridge", "штатная цепочка bridge; t_floor := notBefore листа", lb, "bridge", ipBridge, t0, "ok", empty, okTF)
		one("c02-ok-enstor", "штатная цепочка enstor", []string{"L_enstor", "I_enstor"}, "enstor", ipEnstor, t0, "ok", empty, st(0, "", none, none, zero, Le.cert.NotBefore))
		one("c03-enstor-leaf-on-bridge", "G3: лист enstor не принимается для bridge", []string{"L_enstor", "I_enstor"}, "bridge", ipEnstor, t0, "policy", empty, empty)
		one("c04-bridge-leaf-on-enstor", "G3: лист bridge не принимается для enstor", lb, "enstor", ipBridge, t0, "policy", empty, empty)
		one("c05-other-ip", "адрес соединения не в SAN листа", []string{"L_other_ip", "I_bridge"}, "bridge", ipBridge, t0, "addr", empty, empty)
		one("c06-leaf-expired", "срок листа истёк (граница + 1 с)", lb, "bridge", ipBridge, Lb.cert.NotAfter.Add(time.Second), "validity", empty, empty)
		one("c06b-leaf-last-second", "последняя секунда срока листа — ещё действителен", lb, "bridge", ipBridge, Lb.cert.NotAfter, "ok", empty, okTF)
		one("c07-leaf-not-yet-valid", "часы на 1 с раньше notBefore", lb, "bridge", ipBridge, nb.Add(-time.Second), "validity", empty, empty)
		one("c08-clock-lag-23h", "часы отстают на 23 ч: notBefore = выпуск − 24 ч, лист принят (D5)", lb, "bridge", ipBridge, t0.Add(-23*hour), "ok", empty, okTF)
		one("c09-clock-lag-25h", "часы отстают на 25 ч: свежий лист не принят", lb, "bridge", ipBridge, t0.Add(-25*hour), "validity", empty, empty)
		tfAfter := st(0, "", none, none, zero, Lb.cert.NotAfter.Add(hour))
		one("c10-clock-back-tfloor", "часы назад не возвращают истёкшее: T = t_floor", lb, "bridge", ipBridge, t0, "validity", tfAfter, tfAfter)
		tfLater := st(0, "", none, none, zero, t0.Add(day))
		one("c10b-tfloor-not-lowered", "успешное соединение не опускает t_floor", lb, "bridge", ipBridge, t0, "ok", tfLater, tfLater)
		rev := st(0, "", ids(Ib), none, zero, zero)
		one("c11-revoked-intermediate", "промежуточный отозван статусом", lb, "bridge", ipBridge, t0, "revoked", rev, rev)
		dis := st(0, "", none, ids(R1), zero, zero)
		b.add(vector{Name: "c12-distrusted-root", Why: "корень R1 недоверен: цепочка через R1 — нет пути; через R2 — принята",
			State: dis, Steps: []vStep{chainStep(lb, "bridge", ipBridge, t0, "untrusted"), chainStep([]string{"L_bridge_R2", "I_bridge_R2"}, "bridge", ipBridge, t0, "ok")},
			FinalState: st(0, "", none, ids(R1), zero, Lb2.cert.NotBefore)})
		ml := st(0, "", none, none, t0.Add(9*day), zero)
		b.add(vector{Name: "c13-min-leaf-not-before", Why: "лист выпущен раньше min_leaf_not_before — отказ; более новый — принят",
			State: ml, Steps: []vStep{chainStep(lb, "bridge", ipBridge, t0.Add(10*day), "min_leaf_not_before"), chainStep([]string{"L_newer", "I_bridge"}, "bridge", ipBridge, t0.Add(10*day), "ok")},
			FinalState: st(0, "", none, none, t0.Add(9*day), Lnew.cert.NotBefore)})
		one("c14-leaf-is-ca", "лист с CA:true", []string{"L_ca", "I_bridge"}, "bridge", ipBridge, t0, "leaf", empty, empty)
		one("c15-leaf-rsa", "ключ листа не ECDSA P-256", []string{"L_rsa", "I_bridge"}, "bridge", ipBridge, t0, "leaf", empty, empty)
		one("c16-leaf-eku", "у листа нет serverAuth", []string{"L_clientauth", "I_bridge"}, "bridge", ipBridge, t0, "eku", empty, empty)
		one("c17-intermediate-pathlen", "выпустивший лист промежуточный без pathLen 0", []string{"L_pathlen1", "I_pathlen1"}, "bridge", ipBridge, t0, "intermediate", empty, empty)
		one("c18-intermediate-no-policy", "у промежуточного нет OID точки", []string{"L_nopolicy_issuer", "I_nopolicy"}, "bridge", ipBridge, t0, "policy", empty, empty)
		one("c19-intermediate-eku", "у промежуточного EKU без serverAuth", []string{"L_under_clientauth", "I_clientauth"}, "bridge", ipBridge, t0, "eku", empty, empty)
		one("c20-foreign-root", "цепочка к корню вне сборки", []string{"L_foreign", "I_foreign"}, "bridge", ipBridge, t0, "untrusted", empty, empty)
		one("c21-no-intermediate", "сервер не прислал промежуточный", []string{"L_bridge"}, "bridge", ipBridge, t0, "untrusted", empty, empty)
		nx := []string{"L_next", "I_next", "X_next_by_R1"}
		one("c22-root-rollover", "смена корня: лист → I' → перекрёстный R1-next от R1 → якорь R1", nx, "bridge", ipBridge, t0, "ok", empty, st(0, "", none, none, zero, Lbn.cert.NotBefore))
		dn := st(0, "", none, ids(R1n), zero, zero)
		one("c23-rollover-new-root-distrusted", "ключ нового корня недоверен: перекрёстный сертификат отвергается", nx, "bridge", ipBridge, t0, "revoked", dn, dn)
		one("c24-rollover-old-root-distrusted", "старый корень недоверен: пути через перекрёстный нет", nx, "bridge", ipBridge, t0, "untrusted", dis, dis)
		one("c25-extra-cert", "лишний сертификат в цепочке не мешает", []string{"L_bridge", "I_enstor", "I_bridge"}, "bridge", ipBridge, t0, "ok", empty, okTF)
		b.write("chain.json")
	}

	// ======================= status.json =======================
	{
		b := newBuilder(t, R1, R2, R3)
		P5 := payloadJSON(5, t0.Add(-10*day), ids(Iold), none, nil)
		base := st(5, P5, ids(Iold), none, zero, t0.Add(-10*day))
		baseD3 := st(5, P5, ids(Iold), ids(R3), zero, t0.Add(-10*day))
		revB := ids(Iold, Ib)
		P6 := payloadJSON(6, t0.Add(-hour), revB, none, nil)
		applied6 := st(6, P6, revB, none, zero, t0.Add(-hour))
		e := func(name, payload string, ss ...signer) string {
			return b.env(name, envelopeJSON(t, gen.ptype, payload, ss...))
		}
		one := func(name, why string, init vState, step vStep, final vState) {
			b.add(vector{Name: name, Why: why, State: init, Steps: []vStep{step}, FinalState: final})
		}
		// Порог и G8.
		one("s01-one-root", "G8: подпись одного корня", base, statusStep(e("p6_R1", P6, sg(R1)...), t0, U, "status:5"), base)
		one("s02-one-root-twice", "F1: две подписи одного корня — один корень", base, statusStep(e("p6_R1R1", P6, sg(R1, R1)...), t0, U, "status:5"), base)
		one("s03-two-roots", "порог 2 из 3", base, statusStep(e("p6_R1R2", P6, sg(R1, R2)...), t0, U, "applied"), applied6)
		one("s03b-two-other-roots", "любые два", base, statusStep(e("p6_R2R3", P6, sg(R2, R3)...), t0, U, "applied"), applied6)
		Pmax := payloadJSON(MaxVersion, t0.Add(-hour), ids(Iold), none, nil)
		one("s04-one-root-max-version", "G8: один корень не исчерпывает версию", base, statusStep(e("pmax_R1", Pmax, sg(R1)...), t0, U, "status:5"), base)
		Pd23 := payloadJSON(6, t0.Add(-hour), ids(Iold), ids(R2, R3), nil)
		one("s05-one-root-distrusts-two", "G8: один корень отзывает два других", base, statusStep(e("pd23_R1", Pd23, sg(R1)...), t0, U, "status:5"), base)
		one("s06-signer-distrusted-by-same-status", "R1+R2 отзывают R2 и R3: R2 не считается подписавшим", base, statusStep(e("pd23_R1R2", Pd23, sg(R1, R2)...), t0, U, "status:5"), base)
		Pd2 := payloadJSON(6, t0.Add(-hour), ids(Iold), ids(R2), nil)
		one("s07-signer-distrusts-itself", "R1+R2 отзывают R2", base, statusStep(e("pd2_R1R2", Pd2, sg(R1, R2)...), t0, U, "status:5"), base)
		Pd3 := payloadJSON(6, t0.Add(-hour), ids(Iold), ids(R3), nil)
		one("s08-three-sign-third-distrusted", "R1+R2+R3 отзывают R3: подпись R3 не учитывается, R1+R2 достаточно",
			base, statusStep(e("pd3_R1R2R3", Pd3, sg(R1, R2, R3)...), t0, U, "applied"), st(6, Pd3, ids(Iold), ids(R3), zero, t0.Add(-hour)))
		one("s09-signer-already-distrusted", "R3 уже недоверен: R1+R3 — один корень", baseD3, statusStep(e("p6_R1R3", P6, sg(R1, R3)...), t0, U, "status:5"), baseD3)
		one("s10-two-remaining", "R3 недоверен: R1+R2 работают", baseD3, statusStep("p6_R1R2", t0, U, "applied"), st(6, P6, revB, ids(R3), zero, t0.Add(-hour)))
		one("s11-two-remaining-distrust-one", "R3 недоверен: R1+R2 не могут недоверить R2", baseD3, statusStep("pd2_R1R2", t0, U, "status:5"), baseD3)
		one("s12-foreign-signature", "подпись ключом вне сборки не считается", base, statusStep(e("p6_R1F", P6, signer{key: k(R1)}, signer{key: k(F)}), t0, U, "status:5"), base)
		one("s13-bad-signature-ignored", "неверная подпись не даёт отказа сама: R1+R2+мусор", base, statusStep(e("p6_R1R2bad", P6, signer{key: k(R1)}, signer{key: k(R2)}, signer{key: k(R3), bad: true}), t0, U, "applied"), applied6)
		one("s13b-bad-signature-not-counted", "R1 + неверная подпись R2 — один корень", base, statusStep(e("p6_R1R2x", P6, signer{key: k(R1)}, signer{key: k(R2), bad: true}), t0, U, "status:5"), base)
		one("s14-keyid-is-hint-only", "keyid подписей ложный — решение по проверке ключом", base,
			statusStep(e("p6_keyid", P6, signer{key: k(R1), keyid: KeyID(R2.cert)}, signer{key: k(R2), keyid: "anything"}), t0, U, "applied"), applied6)
		// Версии (F3).
		e("p5_R1R2", P5, sg(R1, R2)...)
		one("s15-replay", "та же версия, те же байты — повтор", base, statusStep("p5_R1R2", t0, U, "replay"), base)
		P5b := payloadJSON(5, t0.Add(-9*day), revB, none, nil)
		one("s16-conflict", "та же версия, другие байты — конфликт, без изменений", base, statusStep(e("p5b_R1R2", P5b, sg(R1, R2)...), t0, U, "conflict"), base)
		P3 := payloadJSON(3, t0.Add(-20*day), none, none, nil)
		one("s17-stale", "версия ниже — устаревший, отзывы не теряются", base, statusStep(e("p3_R1R2", P3, sg(R1, R2)...), t0, U, "stale"), base)
		// Дата (F2) и граница 24 ч.
		pf := func(off time.Duration) string { return payloadJSON(6, t0.Add(off), revB, none, nil) }
		one("s18-issued-T-plus-24h", "граница: issued_at = T + 24 ч — принят; t_floor := min(issued_at, U)", base, statusStep(e("pf24_R1R2", pf(24*hour), sg(R1, R2)...), t0, U, "applied"), st(6, pf(24*hour), revB, none, zero, U))
		one("s19-issued-T-plus-24h-1s", "граница + 1 с — отказ шага 3", base, statusStep(e("pf24s_R1R2", pf(24*hour+time.Second), sg(R1, R2)...), t0, U, "status:3"), base)
		one("s20-issued-far-future", "ошибочная дата +30 ч — отказ, состояние не изменено", base, statusStep(e("pf30_R1R2", pf(30*hour), sg(R1, R2)...), t0, U, "status:3"), base)
		// T_floor.
		one("s21-tfloor-capped-by-U", "U раньше issued_at: t_floor := U", base, statusStep("p6_R1R2", t0, t0.Add(-2*hour), "applied"), st(6, P6, revB, none, zero, t0.Add(-2*hour)))
		tfHigh := st(5, P5, ids(Iold), none, zero, t0.Add(5*day))
		one("s22-tfloor-not-lowered", "t_floor выше issued_at — не опускается", tfHigh, statusStep("p6_R1R2", t0, U, "applied"), st(6, P6, revB, none, zero, t0.Add(5*day)))
		baseNow := st(5, P5, ids(Iold), none, zero, t0)
		P6h := pf(hour)
		one("s23-clock-lags-tfloor-ok", "часы отстают на 30 ч, но t_floor верен: T = t_floor, статус принят (сравнение с T, не с C)",
			baseNow, statusStep(e("p6h_R1R2", P6h, sg(R1, R2)...), t0.Add(-30*hour), U, "applied"), st(6, P6h, revB, none, zero, t0))
		empty := st(0, "", none, none, zero, zero)
		P1 := payloadJSON(1, t0, ids(Iold), none, nil)
		one("s24-first-run-clock-lags", "первый запуск, часы отстают на 30 ч, t_floor пуст — отказ без изменений", empty, statusStep(e("p1_R1R2", P1, sg(R1, R2)...), t0.Add(-30*hour), U, "status:3"), empty)
		var ratchet []vStep
		var last string
		for v := uint64(6); v <= 10; v++ {
			p := payloadJSON(v, t0.Add(24*hour), revB, none, nil)
			ratchet = append(ratchet, statusStep(e(fmt.Sprintf("pr%d_R1R2", v), p, sg(R1, R2)...), t0, U, "applied"))
			last = p
		}
		b.add(vector{Name: "s25-future-series-bounded", Why: "серия статусов с датой T+24 ч не уводит t_floor дальше U", State: base, Steps: ratchet, FinalState: st(10, last, revB, none, zero, U)})
		// Базовый статус сборки.
		Pb1 := payloadJSON(1, t0.Add(-30*day), ids(Iold), none, nil)
		one("s26-baseline-first-run", "базовый статус: U = issued_at", empty, baselineStep(e("pb1_R1R2", Pb1, sg(R1, R2)...), t0, "applied"), st(1, Pb1, ids(Iold), none, zero, t0.Add(-30*day)))
		Pb2 := payloadJSON(2, t0.Add(-25*day), none, none, nil)
		one("s27-baseline-older-on-update", "обновление: базовый статус меньшей версии не применяется", base, baselineStep(e("pb2_R1R2", Pb2, sg(R1, R2)...), t0, "stale"), base)
		Pb9 := payloadJSON(9, t0.Add(-2*day), revB, none, nil)
		one("s28-baseline-newer-on-update", "обновление: базовый статус большей версии применяется, t_floor не уменьшается", base, baselineStep(e("pb9_R1R3", Pb9, sg(R1, R3)...), t0, "applied"), st(9, Pb9, revB, none, zero, t0.Add(-2*day)))
		mlnb := t0.Add(-hour)
		Pm := payloadJSON(6, t0.Add(-hour), revB, none, &mlnb)
		one("s29-min-leaf-not-before", "min_leaf_not_before применяется (max)", base, statusStep(e("pm_R1R2", Pm, sg(R1, R2)...), t0, U, "applied"), st(6, Pm, revB, none, mlnb, t0.Add(-hour)))
		// Строгий разбор payload (шаг 2): подписаны R1+R2, отказ — только из-за формата.
		bad2 := map[string]string{
			"s30-dup-key":             `{"version":6,"version":7,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s31-trailing-data":       `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]} x`,
			"s32-second-object":       `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}{}`,
			"s33-null-array":          `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":null,"distrusted_roots":[]}`,
			"s34-version-zero":        `{"version":0,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s35-version-2pow53":      `{"version":9007199254740992,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s36-version-string":      `{"version":"6","issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s37-version-fraction":    `{"version":6.0,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s38-version-leading-0":   `{"version":06,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s39-version-negative":    `{"version":-6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s40-version-exponent":    `{"version":6e0,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s41-time-offset":         `{"version":6,"issued_at":"2026-10-31T23:00:00+00:00","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s42-time-fraction":       `{"version":6,"issued_at":"2026-10-31T23:00:00.5Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s43-time-invalid-date":   `{"version":6,"issued_at":"2026-02-30T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s44-time-leap-second":    `{"version":6,"issued_at":"2026-10-31T23:59:60Z","revoked_intermediates":[],"distrusted_roots":[]}`,
			"s45-dup-in-array":        `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":["` + KeyID(Ib.cert) + `","` + KeyID(Ib.cert) + `"],"distrusted_roots":[]}`,
			"s46-keyid-short":         `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":["` + KeyID(Ib.cert)[:42] + `"],"distrusted_roots":[]}`,
			"s47-keyid-padded":        `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":["` + KeyID(Ib.cert) + `="],"distrusted_roots":[]}`,
			"s48-missing-field":       `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[]}`,
			"s49-restore-field":       `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[],"restore_intermediates":["` + KeyID(Iold.cert) + `"]}`,
			"s50-not-object":          `[6]`,
			"s51-invalid-utf8":        "{\"version\":6,\"issued_at\":\"2026-10-31T23:00:00Z\",\"revoked_intermediates\":[],\"distrusted_roots\":[],\"x\xff\":1}",
			"s52-mlnb-bad-format":     `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":[],"distrusted_roots":[],"min_leaf_not_before":"2026-10-31"}`,
			"s53-keyid-not-canonical": `{"version":6,"issued_at":"2026-10-31T23:00:00Z","revoked_intermediates":["` + nonCanonicalKeyID(KeyID(Ib.cert)) + `"],"distrusted_roots":[]}`,
		}
		for _, name := range sortedKeys(bad2) {
			one(name, "строгий разбор payload (§5): "+name[4:], base, statusStep(e("env_"+name, bad2[name], sg(R1, R2)...), t0, U, "status:2"), base)
		}
		// Конверт (шаг 1).
		good := envelopeJSON(t, gen.ptype, P6, sg(R1, R2)...)
		var gobj map[string]any
		_ = json.Unmarshal([]byte(good), &gobj)
		sigsJSON, _ := json.Marshal(gobj["signatures"])
		p64 := base64.StdEncoding.EncodeToString([]byte(P6))
		// Для s68/s71 нужен payload, у которого base64 есть дополнение («=»): пробел в конце JSON
		// допустим и меняет длину. Подписи у этих конвертов не проверяются — отказ на шаге 1.
		padded := P6
		for len(padded)%3 == 0 {
			padded += " "
		}
		pad64 := base64.StdEncoding.EncodeToString([]byte(padded))
		if !strings.HasSuffix(pad64, "=") {
			t.Fatal("нет дополнения")
		}
		bad1 := map[string]string{
			"s60-not-json":               `not json`,
			"s61-unknown-envelope-field": `{"payloadType":"` + gen.ptype + `","payload":"` + p64 + `","signatures":` + string(sigsJSON) + `,"x":1}`,
			"s62-dup-payloadtype":        `{"payloadType":"` + gen.ptype + `","payloadType":"` + gen.ptype + `","payload":"` + p64 + `","signatures":` + string(sigsJSON) + `}`,
			"s63-no-signatures":          `{"payloadType":"` + gen.ptype + `","payload":"` + p64 + `"}`,
			"s64-empty-signatures":       `{"payloadType":"` + gen.ptype + `","payload":"` + p64 + `","signatures":[]}`,
			"s65-signatures-object":      `{"payloadType":"` + gen.ptype + `","payload":"` + p64 + `","signatures":{}}`,
			"s66-sig-unknown-field":      `{"payloadType":"` + gen.ptype + `","payload":"` + p64 + `","signatures":[{"sig":"AAAA","x":1}]}`,
			"s67-sig-not-base64":         `{"payloadType":"` + gen.ptype + `","payload":"` + p64 + `","signatures":[{"sig":"!!!"}]}`,
			"s68-payload-unpadded":       `{"payloadType":"` + gen.ptype + `","payload":"` + strings.TrimRight(pad64, "=") + `","signatures":` + string(sigsJSON) + `}`,
			"s69-keyid-number":           `{"payloadType":"` + gen.ptype + `","payload":"` + p64 + `","signatures":[{"sig":"AAAA","keyid":1}]}`,
			"s70-wrong-payloadtype":      envelopeJSON(t, "application/json", P6, sg(R1, R2)...),
			"s72-payload-newline":        `{"payloadType":"` + gen.ptype + `","payload":"` + p64[:8] + `\n` + p64[8:] + `","signatures":` + string(sigsJSON) + `}`,
			"s71-payload-noncanonical":   `{"payloadType":"` + gen.ptype + `","payload":"` + nonCanonicalB64(pad64) + `","signatures":` + string(sigsJSON) + `}`,
		}
		for _, name := range sortedKeys(bad1) {
			one(name, "строгий разбор конверта (§5): "+name[4:], base, statusStep(b.env("env_"+name, bad1[name]), t0, U, "status:1"), base)
		}
		b.write("status.json")
	}

	// ======================= sequences.json =======================
	{
		b := newBuilder(t, R1, R2, R3)
		for name, n := range map[string]*node{"L_bridge": Lb, "I_bridge": Ib, "L_enstor": Le, "I_enstor": Ie, "L_bridge_R2": Lb2, "I_bridge_R2": Ib2} {
			b.cert(name, n)
		}
		lb, le, lb2 := []string{"L_bridge", "I_bridge"}, []string{"L_enstor", "I_enstor"}, []string{"L_bridge_R2", "I_bridge_R2"}
		e := func(name, payload string, ss ...signer) string {
			return b.env(name, envelopeJSON(t, gen.ptype, payload, ss...))
		}
		P5 := payloadJSON(5, t0.Add(-10*day), ids(Iold), none, nil)
		base := st(5, P5, ids(Iold), none, zero, t0.Add(-10*day))
		revB := ids(Iold, Ib)
		// Восстановление v → v+1 (ADR §4.8): v6 опубликован с ошибочной датой (R-TIME), v7 — с верной.
		Pbad := payloadJSON(6, t0.Add(30*hour), revB, none, nil)
		P7 := payloadJSON(7, t0, revB, none, nil)
		e("v6_bad_date", Pbad, sg(R1, R2)...)
		e("v7_fixed", P7, sg(R2, R3)...)
		fin7 := st(7, P7, revB, none, zero, t0)
		b.add(vector{Name: "q01-recovery-client-correct-clock", Why: "клиент A (часы верны): v6 с датой +30 ч отвергнут; v7 применён; отзыв действует; старый v6 снова отвергнут",
			State: base, Steps: []vStep{
				statusStep("v6_bad_date", t0, U, "status:3"),
				statusStep("v7_fixed", t0, U, "applied"),
				chainStep(lb, "bridge", ipBridge, t0, "revoked"),
				chainStep(lb2, "bridge", ipBridge, t0, "ok"),
				statusStep("v6_bad_date", t0, U, "status:3"),
			}, FinalState: fin7})
		ahead := t0.Add(40 * hour)
		b.add(vector{Name: "q02-recovery-client-clock-ahead", Why: "клиент B (часы +40 ч, R-TIME): v6 принят, но t_floor ограничен U; v7 применён (7 > 6); старый v6 — устаревший",
			State: base, Steps: []vStep{
				statusStep("v6_bad_date", ahead, U, "applied"),
				statusStep("v7_fixed", ahead, U, "applied"),
				chainStep(lb, "bridge", ipBridge, ahead, "revoked"),
				statusStep("v6_bad_date", ahead, U, "stale"),
			}, FinalState: fin7})
		Pb1 := payloadJSON(1, t0.Add(-30*day), ids(Iold), none, nil)
		e("baseline_v1", Pb1, sg(R1, R2)...)
		b.add(vector{Name: "q03-recovery-fresh-client", Why: "клиент C (первый запуск): базовый v1, затем сразу v7 (v6 не видел)",
			State: st(0, "", none, none, zero, zero), Steps: []vStep{
				baselineStep("baseline_v1", t0, "applied"),
				statusStep("v7_fixed", t0, U, "applied"),
				chainStep(lb, "bridge", ipBridge, t0, "revoked"),
			}, FinalState: fin7})
		// R-TIME: дата далеко в будущем у клиента с часами далеко впереди — не выводит из строя после исправления часов.
		Pfar := payloadJSON(6, t0.Add(60*day), ids(Iold), none, nil)
		e("v6_far_future", Pfar, sg(R1, R2)...)
		b.add(vector{Name: "q04-rtime-far-future-not-bricking", Why: "часы +59 сут принимают статус с датой +60 сут, но t_floor := U; после исправления часов лист принимается",
			State: base, Steps: []vStep{
				statusStep("v6_far_future", t0.Add(59*day), U, "applied"),
				chainStep(lb2, "bridge", ipBridge, t0, "ok"),
			}, FinalState: st(6, Pfar, ids(Iold), none, zero, U)})
		// Запрет восстановления доверия.
		P6 := payloadJSON(6, t0.Add(-hour), revB, none, nil)
		P7omit := payloadJSON(7, t0, ids(Iold), none, nil)
		e("v6_revoke_Ib", P6, sg(R1, R2)...)
		e("v7_omits_Ib", P7omit, sg(R1, R3)...)
		b.add(vector{Name: "q05-no-restore-by-omission", Why: "v7 не перечисляет ранее отозванный I_bridge — отзыв сохраняется",
			State: base, Steps: []vStep{
				statusStep("v6_revoke_Ib", t0, U, "applied"),
				statusStep("v7_omits_Ib", t0, U, "applied"),
				chainStep(lb, "bridge", ipBridge, t0, "revoked"),
			}, FinalState: st(7, P7omit, revB, none, zero, t0)})
		// Перепроверка соединений после применения.
		b.add(vector{Name: "q06-recheck-after-apply", Why: "оба соединения приняты; после отзыва I_bridge перепроверка закрывает только bridge",
			State: base, Steps: []vStep{
				chainStep(lb, "bridge", ipBridge, t0, "ok"),
				chainStep(le, "enstor", ipEnstor, t0, "ok"),
				statusStep("v6_revoke_Ib", t0, U, "applied"),
				chainStep(lb, "bridge", ipBridge, t0, "revoked"),
				chainStep(le, "enstor", ipEnstor, t0, "ok"),
			}, FinalState: st(6, P6, revB, none, zero, t0.Add(-hour))})
		// G8: компрометация R1.
		Pd1 := payloadJSON(6, t0.Add(-hour), ids(Iold), ids(R1), nil)
		Pr2 := payloadJSON(7, t0, ids(Iold), ids(R2), nil)
		e("v6_distrust_R1", Pd1, sg(R2, R3)...)
		e("v7_R1_distrusts_R2", Pr2, sg(R1)...)
		e("v7_R1R2_distrust_R2", Pr2, sg(R1, R2)...)
		b.add(vector{Name: "q07-root-compromise", Why: "R2+R3 недоверяют R1; цепочка через R1 отвергнута, через R2 принята; R1 больше ничего не меняет",
			State: base, Steps: []vStep{
				statusStep("v6_distrust_R1", t0, U, "applied"),
				chainStep(lb, "bridge", ipBridge, t0, "untrusted"),
				chainStep(lb2, "bridge", ipBridge, t0, "ok"),
				statusStep("v7_R1_distrusts_R2", t0, U, "status:5"),
				statusStep("v7_R1R2_distrust_R2", t0, U, "status:5"),
			}, FinalState: st(6, Pd1, ids(Iold), ids(R1), zero, t0.Add(-hour))})
		e("v6_R3_only", P6, sg(R3)...)
		b.add(vector{Name: "q08-two-roots-lost", Why: "доступен один корень: статус не меняется (R-2ROOTS)",
			State: base, Steps: []vStep{statusStep("v6_R3_only", t0, U, "status:5")}, FinalState: base})
		Pmax := payloadJSON(MaxVersion, t0.Add(-hour), ids(Iold), none, nil)
		e("vmax_R1", Pmax, sg(R1)...)
		b.add(vector{Name: "q09-no-version-exhaustion", Why: "R1 подписал максимальную версию — отвергнуто; затем v6 от R2+R3 применяется",
			State: base, Steps: []vStep{statusStep("vmax_R1", t0, U, "status:5"), statusStep("v6_revoke_Ib", t0, U, "applied")},
			FinalState: st(6, P6, revB, none, zero, t0.Add(-hour))})
		b.write("sequences.json")
	}

	// ======================= expired-root.json =======================
	{
		b := newBuilder(t, R1, R2, R3e)
		b.cert("L_via_expired", Lx)
		b.cert("I_via_expired", Ix)
		P5 := payloadJSON(5, t0.Add(-10*day), ids(Iold), none, nil)
		base := st(5, P5, ids(Iold), none, zero, t0.Add(-10*day))
		P6 := payloadJSON(6, t0.Add(-hour), ids(Iold, Ib), none, nil)
		b.env("p6_R1R3e", envelopeJSON(t, gen.ptype, P6, sg(R1, R3e)...))
		b.env("p6_R1R2", envelopeJSON(t, gen.ptype, P6, sg(R1, R2)...))
		b.add(vector{Name: "x01-chain-expired-root", Why: "якорь истёк, промежуточный и лист действительны — отказ (Go и Android обязаны совпасть; Java PKIX без явной проверки принял бы)",
			State: st(0, "", none, none, zero, zero), Steps: []vStep{chainStep([]string{"L_via_expired", "I_via_expired"}, "bridge", ipBridge, t0, "validity")},
			FinalState: st(0, "", none, none, zero, zero)})
		b.add(vector{Name: "x02-status-expired-root-not-counted", Why: "подпись истёкшего корня не считается: R1+R3e — один корень",
			State: base, Steps: []vStep{statusStep("p6_R1R3e", t0, U, "status:5")}, FinalState: base})
		b.add(vector{Name: "x03-status-valid-roots", Why: "R1+R2 действительны", State: base,
			Steps: []vStep{statusStep("p6_R1R2", t0, U, "applied")}, FinalState: st(6, P6, ids(Iold, Ib), none, zero, t0.Add(-hour))})
		b.write("expired-root.json")
	}
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// nonCanonicalKeyID меняет последний символ так, что младшие (лишние) биты ненулевые.
func nonCanonicalKeyID(id string) string {
	const alpha = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	i := strings.IndexByte(alpha, id[len(id)-1])
	return id[:len(id)-1] + string(alpha[(i&^3)|1])
}

// nonCanonicalB64 делает лишние биты последнего значащего символа ненулевыми.
func nonCanonicalB64(s string) string {
	const alpha = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	trim := strings.TrimRight(s, "=")
	pad := len(s) - len(trim)
	if pad == 0 {
		return s + "x" // нет лишних битов — портим длиной
	}
	mask := 3
	if pad == 2 {
		mask = 15
	}
	i := strings.IndexByte(alpha, trim[len(trim)-1])
	return trim[:len(trim)-1] + string(alpha[(i&^mask)|1]) + s[len(trim):]
}
