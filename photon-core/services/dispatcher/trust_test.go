package dispatcher

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/wiloris/photon/photon-core/servertrust"
)

// Тестовые OID: документационный PEN 32473 (RFC 5612) — только испытания (ADR §4.2, ред. 10).
const (
	tOIDBridge = "1.3.6.1.4.1.32473.1.1"
	tOIDEnstor = "1.3.6.1.4.1.32473.1.2"
)

// ── тестовая PKI ────────────────────────────────────────────────────────

type tnode struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func policyExt(oid string) pkix.Extension {
	var arcs []int
	for _, p := range strings.Split(oid, ".") {
		var n int
		fmt.Sscan(p, &n)
		arcs = append(arcs, n)
	}
	body, _ := asn1.Marshal([]struct{ ID asn1.ObjectIdentifier }{{asn1.ObjectIdentifier(arcs)}})
	return pkix.Extension{Id: asn1.ObjectIdentifier{2, 5, 29, 32}, Value: body}
}

func mkCert(t *testing.T, cn string, ca bool, nb, na time.Time, pol string, ips []net.IP, parent *tnode) *tnode {
	t.Helper()
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
	tpl := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "TEST ONLY " + cn},
		NotBefore: nb, NotAfter: na, BasicConstraintsValid: true, IsCA: ca}
	if ca {
		tpl.KeyUsage = x509.KeyUsageCertSign
		if parent != nil {
			tpl.MaxPathLenZero = true
			tpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		}
	} else {
		tpl.KeyUsage = x509.KeyUsageDigitalSignature
		tpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tpl.IPAddresses = ips
	}
	if pol != "" {
		tpl.ExtraExtensions = []pkix.Extension{policyExt(pol)}
	}
	issuer, ikey := tpl, k
	if parent != nil {
		issuer, ikey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, issuer, &k.PublicKey, ikey)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := x509.ParseCertificate(der)
	return &tnode{c, k}
}

type tpki struct {
	R1, R2, R3, RF, RE, Ib, Ie, IF, IE, IbOld *tnode
	// statePath — файл состояния доверия (ADR §4.7) для конфигураций без storage.
	statePath string
	// fp — ключ свежести и делегирование (fresh_helpers_test.go).
	fp *freshPKI
	// freshTTL — срок утверждений, которые отдают фальшивые серверы; 0 — двое суток.
	freshTTL time.Duration
	// delegation — делегирование, которое отдают серверы вместо fp.Delegation (испытание отзыва F).
	delegation []byte
	// mu — delegation и freshTTL читают горутины фальшивых серверов; менять — через setFresh.
	mu sync.Mutex
}

// setFresh — правка документов свежести, которые отдают серверы, во время испытания.
func (p *tpki) setFresh(f func(p *tpki)) { p.mu.Lock(); f(p); p.mu.Unlock() }

func (p *tpki) freshDocs() ([]byte, time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.delegation, p.freshTTL
}

func newPKI(t *testing.T) *tpki {
	now := time.Now()
	d := 24 * time.Hour
	root := func(cn string, nb, na time.Time) *tnode { return mkCert(t, cn, true, nb, na, "", nil, nil) }
	p := &tpki{
		R1: root("R1", now.Add(-365*d), now.Add(3650*d)), R2: root("R2", now.Add(-365*d), now.Add(3650*d)),
		R3: root("R3", now.Add(-365*d), now.Add(3650*d)), RF: root("RF", now.Add(-365*d), now.Add(3650*d)),
		RE:        root("RE", now.Add(-365*d), now.Add(-d)),
		statePath: filepath.Join(t.TempDir(), "server-trust-state.json"),
	}
	inter := func(cn, pol string, par *tnode) *tnode {
		return mkCert(t, cn, true, now.Add(-30*d), now.Add(365*d), pol, nil, par)
	}
	p.Ib, p.Ie, p.IF, p.IE = inter("I_bridge", tOIDBridge, p.R1), inter("I_enstor", tOIDEnstor, p.R1), inter("I_foreign", tOIDBridge, p.RF), inter("I_expired_root", tOIDBridge, p.RE)
	p.IbOld = mkCert(t, "I_bridge expired", true, now.Add(-30*d), now.Add(-d), tOIDBridge, nil, p.R1)
	return p
}

func (p *tpki) leaf(t *testing.T, issuer *tnode, pol string, nb, na time.Time, ip string) tls.Certificate {
	l := mkCert(t, "leaf", false, nb, na, pol, []net.IP{net.ParseIP(ip)}, issuer)
	return tls.Certificate{Certificate: [][]byte{l.cert.Raw, issuer.cert.Raw}, PrivateKey: l.key, Leaf: l.cert}
}

func pemOf(c *x509.Certificate) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Raw}))
}

func (p *tpki) trustJSON() string {
	roots, _ := json.Marshal([]string{pemOf(p.R1.cert), pemOf(p.R2.cert), pemOf(p.R3.cert), pemOf(p.RE.cert)})
	return fmt.Sprintf(`{"roots_pem":%s,"policy_oid":%q,"status_path":"/.well-known/photon-server-trust/status.dsse","state_path":%q}`, roots, tOIDBridge, p.statePath)
}

func (p *tpki) opts(t *testing.T) *TrustOptions {
	var w wireTrust
	if err := json.Unmarshal([]byte(p.trustJSON()), &w); err != nil {
		t.Fatal(err)
	}
	o, err := parseTrust(&w)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// ── 1. конфигурация ─────────────────────────────────────────────────────

func TestTrustConfigParsed(t *testing.T) {
	p := newPKI(t)
	cfg, err := ParseConfig([]byte(`{"bridge":{"endpoint":"203.0.113.10:4443","tls":{"trust":` + p.trustJSON() + `}}}`))
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	tr := cfg.TLS.Trust
	if tr == nil || tr.Endpoint != (servertrust.Endpoint{Name: "bridge", Policy: tOIDBridge}) || tr.StatusPath != "/.well-known/photon-server-trust/status.dsse" || tr.Verifier == nil {
		t.Fatalf("trust = %+v", tr)
	}
	for _, part := range newLadder(cfg, nil).parts {
		if part.(*routeTransport).g == nil {
			t.Fatal("с trust ступень лестницы без проверки ServerTrust по адресу маршрута")
		}
	}
	c := trustTLSConfig(baseTLS(cfg), newTrustGuard(tr), "203.0.113.10")
	if !c.InsecureSkipVerify || c.VerifyConnection == nil || c.VerifyPeerCertificate != nil {
		t.Fatalf("стандартная проверка отключена не вместе с §4.5: %+v", c)
	}
	// Без trust — прежнее поведение: стандартная проверка, VerifyConnection не ставится.
	plain, _ := ParseConfig([]byte(`{"bridge":{"endpoint":"203.0.113.10:4443"}}`))
	if pc := baseTLS(plain); pc.InsecureSkipVerify || pc.VerifyConnection != nil {
		t.Fatalf("конфигурация без trust изменилась: %+v", pc)
	}
	for _, part := range newLadder(plain, nil).parts {
		if part.(*routeTransport).g != nil {
			t.Fatal("без trust ступень получила проверку ServerTrust")
		}
	}
}

func TestTrustConfigRejected(t *testing.T) {
	p := newPKI(t)
	one, _ := json.Marshal([]string{pemOf(p.R1.cert)})
	dup, _ := json.Marshal([]string{pemOf(p.R1.cert), pemOf(p.R1.cert)})
	two, _ := json.Marshal([]string{pemOf(p.R1.cert), pemOf(p.R2.cert)})
	trust := func(roots []byte, oid, path string) string {
		return fmt.Sprintf(`{"roots_pem":%s,"policy_oid":%q,"status_path":%q}`, roots, oid, path)
	}
	cases := []struct{ name, cfg, want string }{
		{"trust+insecure", `{"bridge":{"endpoint":"203.0.113.10:4443","tls":{"insecure_skip_verify":true,"trust":` + p.trustJSON() + `}}}`, "insecure_skip_verify"},
		{"имя вместо IP", `{"bridge":{"endpoint":"vpn.example.org:4443","tls":{"trust":` + p.trustJSON() + `}}}`, "IP-литерал"},
		{"один корень", `{"bridge":{"endpoint":"203.0.113.10:4443","tls":{"trust":` + trust(one, tOIDBridge, "") + `}}}`, "двух корней"},
		{"повтор корня", `{"bridge":{"endpoint":"203.0.113.10:4443","tls":{"trust":` + trust(dup, tOIDBridge, "") + `}}}`, "bridge.tls.trust"},
		{"не PEM", `{"bridge":{"endpoint":"203.0.113.10:4443","tls":{"trust":{"roots_pem":["x","y"],"policy_oid":"1.2.3"}}}}`, "PEM"},
		{"нет OID", `{"bridge":{"endpoint":"203.0.113.10:4443","tls":{"trust":` + trust(two, "", "") + `}}}`, "policy_oid"},
		{"OID не числа", `{"bridge":{"endpoint":"203.0.113.10:4443","tls":{"trust":` + trust(two, "1.3.x", "") + `}}}`, "policy_oid"},
		{"путь статуса", `{"bridge":{"endpoint":"203.0.113.10:4443","tls":{"trust":` + trust(two, tOIDBridge, "status.dsse") + `}}}`, "status_path"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := ParseConfig([]byte(c.cfg))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("ожидалась ошибка с «%s», получено %v", c.want, err)
			}
		})
	}
}

// ── 2. общие векторы цепочек через VerifyConnection ─────────────────────

type chainVectors struct {
	Roots     []string          `json:"roots"`
	Endpoints map[string]string `json:"endpoints"`
	Certs     map[string]string `json:"certs"`
	Vectors   []struct {
		Name  string `json:"name"`
		State struct {
			Revoked          []string `json:"revoked"`
			Distrusted       []string `json:"distrusted"`
			MinLeafNotBefore *string  `json:"min_leaf_not_before"`
			TFloor           *string  `json:"t_floor"`
		} `json:"state"`
		Steps []struct {
			Op       string   `json:"op"`
			Chain    []string `json:"chain"`
			Endpoint string   `json:"endpoint"`
			Addr     string   `json:"addr"`
			Clock    string   `json:"clock"`
			Expect   string   `json:"expect"`
		} `json:"steps"`
	} `json:"vectors"`
}

func parsePEM(t *testing.T, s string) *x509.Certificate {
	b, _ := pem.Decode([]byte(s))
	c, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestTrustGuardMatchesChainVectors: каждый одиночный шаг "chain" общих векторов (тех же, что читает
// Kotlin) проходит через verifyConnection — точку, которую вызывает crypto/tls, — с тем же вердиктом.
// Доказывает, что обвязка передаёт точку, OID, адрес, время и состояние без искажений.
func TestTrustGuardMatchesChainVectors(t *testing.T) {
	// chain.json — 107 исходных векторов (их часть с цепочками); eku-paths.json — PC-1/PC-2.
	total := 0
	for _, f := range []string{"chain.json", "eku-paths.json"} {
		n := guardVectors(t, f)
		t.Logf("%s: векторов цепочек через VerifyConnection: %d", f, n)
		total += n
	}
	if total < 30 {
		t.Fatalf("прогнано только %d векторов цепочек", total)
	}
}

func guardVectors(t *testing.T, file string) int {
	raw, err := os.ReadFile(filepath.Join("..", "..", "servertrust", "testdata", "vectors", file))
	if err != nil {
		t.Fatal(err)
	}
	var vf chainVectors
	if err := json.Unmarshal(raw, &vf); err != nil {
		t.Fatal(err)
	}
	var roots []*x509.Certificate
	for _, r := range vf.Roots {
		roots = append(roots, parsePEM(t, r))
	}
	v, err := servertrust.NewVerifier(roots)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, vec := range vf.Vectors {
		if len(vec.Steps) != 1 || vec.Steps[0].Op != "chain" {
			continue
		}
		s := vec.Steps[0]
		st := servertrust.State{Revoked: map[string]bool{}, Distrusted: map[string]bool{}}
		for _, id := range vec.State.Revoked {
			st.Revoked[id] = true
		}
		for _, id := range vec.State.Distrusted {
			st.Distrusted[id] = true
		}
		if vec.State.MinLeafNotBefore != nil {
			st.MinLeafNotBefore, _ = time.Parse(time.RFC3339, *vec.State.MinLeafNotBefore)
		}
		if vec.State.TFloor != nil {
			st.TFloor, _ = time.Parse(time.RFC3339, *vec.State.TFloor)
		}
		clock, _ := time.Parse(time.RFC3339, s.Clock)
		g := newTrustGuard(&TrustOptions{Verifier: v, Endpoint: servertrust.Endpoint{Name: s.Endpoint, Policy: vf.Endpoints[s.Endpoint]}})
		g.now = func() time.Time { return clock }
		g.setState(st)
		var chain []*x509.Certificate
		for _, c := range s.Chain {
			chain = append(chain, parsePEM(t, vf.Certs[c]))
		}
		got := "ok"
		if _, err := g.verify(tls.ConnectionState{PeerCertificates: chain}, s.Addr); err != nil {
			var ce *servertrust.ChainError
			if !errors.As(err, &ce) {
				t.Fatalf("%s: не ChainError: %v", vec.Name, err)
			}
			got = ce.Code
		}
		if got != s.Expect {
			t.Errorf("%s: получено %q, ожидалось %q", vec.Name, got, s.Expect)
		}
		n++
	}
	return n
}

// ── 3. настоящие рукопожатия TLS 1.3 ────────────────────────────────────

// handshake — рукопожатие клиента (конфигурация как у транспорта Core) с сервером, отдающим cert.
// После рукопожатия — обмен байтом, чтобы клиент принял билет сессии (TLS 1.3 шлёт его после).
func handshake(t *testing.T, client *tls.Config, cert tls.Certificate, tickets bool) (tls.ConnectionState, error) {
	t.Helper()
	cs, ss := net.Pipe()
	srvConf := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, SessionTicketsDisabled: !tickets}
	if tickets {
		srvConf.SetSessionTicketKeys([][32]byte{{1, 2, 3}})
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s := tls.Server(ss, srvConf)
		if s.Handshake() == nil {
			b := make([]byte, 1)
			if _, err := s.Read(b); err == nil {
				_, _ = s.Write(b)
			}
		}
		ss.Close() // сырой конец: tls.Conn.Close ждал бы close_notify на net.Pipe до 5 с
	}()
	c := tls.Client(cs, client)
	defer func() { cs.Close(); <-done }()
	if err := c.Handshake(); err != nil {
		return tls.ConnectionState{}, err
	}
	if _, err := c.Write([]byte{7}); err != nil {
		return tls.ConnectionState{}, err
	}
	if _, err := io.ReadFull(c, make([]byte, 1)); err != nil {
		return tls.ConnectionState{}, err
	}
	return c.ConnectionState(), nil
}

func codeOf(err error) string {
	if err == nil {
		return "ok"
	}
	var ce *servertrust.ChainError
	if errors.As(err, &ce) {
		return ce.Code
	}
	return "другая ошибка: " + err.Error()
}

// TestTrustHandshake — модульные сценарии §16 ADR на уровне TLS: проверка §4.5 стоит в рукопожатии,
// а не рядом с ним.
func TestTrustHandshake(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	d := 24 * time.Hour
	ok := func() tls.Certificate { return p.leaf(t, p.Ib, tOIDBridge, now.Add(-d), now.Add(30*d), "127.0.0.1") }
	cases := []struct {
		name  string
		cert  tls.Certificate
		addr  string
		state func(*servertrust.State)
		want  string
	}{
		{"доверенная цепочка", ok(), "127.0.0.1", nil, "ok"},
		{"чужой корень", p.leaf(t, p.IF, tOIDBridge, now.Add(-d), now.Add(30*d), "127.0.0.1"), "127.0.0.1", nil, servertrust.CodeUntrusted},
		{"истёкший лист", p.leaf(t, p.Ib, tOIDBridge, now.Add(-30*d), now.Add(-d), "127.0.0.1"), "127.0.0.1", nil, servertrust.CodeValidity},
		{"ещё не действующий лист", p.leaf(t, p.Ib, tOIDBridge, now.Add(d), now.Add(30*d), "127.0.0.1"), "127.0.0.1", nil, servertrust.CodeValidity},
		{"истёкший промежуточный", p.leaf(t, p.IbOld, tOIDBridge, now.Add(-2*d), now.Add(30*d), "127.0.0.1"), "127.0.0.1", nil, servertrust.CodeValidity},
		{"истёкший корень", p.leaf(t, p.IE, tOIDBridge, now.Add(-2*d), now.Add(30*d), "127.0.0.1"), "127.0.0.1", nil, servertrust.CodeValidity},
		{"чужой OID (лист enstor)", p.leaf(t, p.Ie, tOIDEnstor, now.Add(-d), now.Add(30*d), "127.0.0.1"), "127.0.0.1", nil, servertrust.CodePolicy},
		{"IP не из SAN", ok(), "127.0.0.2", nil, servertrust.CodeAddr},
		{"адрес неизвестен", ok(), "", nil, servertrust.CodeAddr},
		{"промежуточный отозван", ok(), "127.0.0.1", func(s *servertrust.State) { s.Revoked[servertrust.KeyID(p.Ib.cert)] = true }, servertrust.CodeRevoked},
		{"корень недоверен", ok(), "127.0.0.1", func(s *servertrust.State) { s.Distrusted[servertrust.KeyID(p.R1.cert)] = true }, servertrust.CodeUntrusted},
		// Часы отстают на 25 ч, t_floor = сейчас: время проверки T = max(C, t_floor), лист действует.
		{"часы назад, t_floor верен", ok(), "127.0.0.1", func(s *servertrust.State) { s.TFloor = now }, "ok"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := newTrustGuard(p.opts(t))
			if c.name == "часы назад, t_floor верен" {
				g.now = func() time.Time { return now.Add(-25 * time.Hour) }
			}
			st := servertrust.State{Revoked: map[string]bool{}, Distrusted: map[string]bool{}}
			if c.state != nil {
				c.state(&st)
			}
			g.setState(st)
			_, err := handshake(t, trustTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13}, g, c.addr), c.cert, false)
			if got := codeOf(err); got != c.want {
				t.Fatalf("получено %q, ожидалось %q", got, c.want)
			}
		})
	}
}

// TestTrustAcceptedRaisesTFloor — §4 шаг 9 через рукопожатие: t_floor := notBefore принятого листа.
func TestTrustAcceptedRaisesTFloor(t *testing.T) {
	p := newPKI(t)
	nb := time.Now().Add(-time.Hour).Truncate(time.Second)
	g := newTrustGuard(p.opts(t))
	if _, err := handshake(t, trustTLSConfig(&tls.Config{}, g, "127.0.0.1"), p.leaf(t, p.Ib, tOIDBridge, nb, nb.Add(30*24*time.Hour), "127.0.0.1"), false); err != nil {
		t.Fatal(err)
	}
	if got := g.state().TFloor; !got.Equal(nb) {
		t.Fatalf("t_floor = %v, ожидалось %v", got, nb)
	}
}

// TestTrustResumptionIsRechecked — сценарий M ADR §16 (Go): после отзыва выпускающего промежуточного
// возобновлённая сессия не проходит. Контроль: без отзыва второе рукопожатие действительно
// возобновляется (DidResume) и проверка вызывается снова — иначе тест ничего не измерял бы.
func TestTrustResumptionIsRechecked(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	cert := p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1")

	for _, revoke := range []bool{false, true} {
		g := newTrustGuard(p.opts(t))
		calls := 0
		conf := trustTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13, ClientSessionCache: tls.NewLRUClientSessionCache(4), ServerName: "photon-test"}, g, "127.0.0.1")
		inner := conf.VerifyConnection
		conf.VerifyConnection = func(cs tls.ConnectionState) error { calls++; return inner(cs) }

		if cs, err := handshake(t, conf, cert, true); err != nil || cs.DidResume {
			t.Fatalf("первое рукопожатие: err=%v resume=%v", err, cs.DidResume)
		}
		if revoke {
			st := g.state()
			st.Revoked = map[string]bool{servertrust.KeyID(p.Ib.cert): true}
			g.setState(st)
		}
		cs, err := handshake(t, conf, cert, true)
		if !revoke {
			if err != nil || !cs.DidResume || calls != 2 {
				t.Fatalf("контроль: err=%v DidResume=%v вызовов проверки=%d — возобновление не воспроизведено", err, cs.DidResume, calls)
			}
			continue
		}
		if got := codeOf(err); got != servertrust.CodeRevoked || calls != 2 {
			t.Fatalf("после отзыва возобновление: %q (вызовов проверки %d), ожидалось revoked", got, calls)
		}
	}
}

// ── 4. сквозной QUIC: транспорт Core по умолчанию ───────────────────────

func quicServer(t *testing.T, cert tls.Certificate) string {
	t.Helper()
	ln, err := quicgo.ListenAddr("127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"photon-quic-v1"}, MinVersion: tls.VersionTLS13}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept(context.Background())
			if err != nil {
				return
			}
			go func() { time.Sleep(2 * time.Second); c.CloseWithError(0, "") }()
		}
	}()
	return ln.Addr().String()
}

// TestTrustQUICTransport — конфигурация config_json → newTransport → настоящее QUIC-рукопожатие:
// доверенный лист принимается, чужой корень и чужая точка отвергаются до установления соединения.
func TestTrustQUICTransport(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	for _, c := range []struct {
		name string
		cert tls.Certificate
		ok   bool
		code string
	}{
		{"доверенный", p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"), true, ""},
		{"чужой корень", p.leaf(t, p.IF, tOIDBridge, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"), false, servertrust.CodeUntrusted},
		{"лист enstor", p.leaf(t, p.Ie, tOIDEnstor, now.Add(-time.Hour), now.Add(24*time.Hour), "127.0.0.1"), false, servertrust.CodePolicy},
	} {
		t.Run(c.name, func(t *testing.T) {
			addr := quicServer(t, c.cert)
			cfg, err := ParseConfig([]byte(`{"bridge":{"endpoint":"` + addr + `","connect_timeout_ms":5000,"tls":{"trust":` + p.trustJSON() + `}}}`))
			if err != nil {
				t.Fatal(err)
			}
			g := newTrustGuard(cfg.TLS.Trust)
			freshenGuard(t, g, p)
			tr := newTransport(cfg, g)
			defer tr.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			conn, err := tr.Connect(ctx, cfg.Endpoint)
			if c.ok {
				if err != nil {
					t.Fatalf("Connect: %v", err)
				}
				conn.Close()
				return
			}
			if err == nil {
				conn.Close()
				t.Fatal("соединение установлено, ожидался отказ")
			}
			if !strings.Contains(err.Error(), c.code) {
				t.Fatalf("ошибка без кода %q: %v", c.code, err)
			}
		})
	}
}
