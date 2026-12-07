package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/servertrust"
)

// Полный цикл trust-ops на тестовых корнях: ключ F, делегирование (2 корня), утверждение; ротация и отзыв F;
// отказ выпускать то, что клиент отвергнет.
func TestTrustOpsCycle(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	var rootsPEM []byte
	var rootKeys []string
	var keys []*ecdsa.PrivateKey
	for i := 0; i < 3; i++ {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		tpl := &x509.Certificate{SerialNumber: big.NewInt(int64(i + 1)), Subject: pkix.Name{CommonName: "TEST ROOT"},
			NotBefore: now.Add(-24 * time.Hour), NotAfter: now.Add(3650 * 24 * time.Hour), IsCA: true, BasicConstraintsValid: true,
			KeyUsage: x509.KeyUsageCertSign}
		der, _ := x509.CreateCertificate(rand.Reader, tpl, tpl, &k.PublicKey, k)
		rootsPEM = append(rootsPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
		kd, _ := x509.MarshalECPrivateKey(k)
		p := filepath.Join(dir, "root"+string(rune('1'+i))+".pem")
		os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kd}), 0o600)
		rootKeys = append(rootKeys, p)
		keys = append(keys, k)
	}
	roots := filepath.Join(dir, "roots.pem")
	os.WriteFile(roots, rootsPEM, 0o644)
	payload := `{"version":1,"issued_at":"` + now.Add(-time.Hour).UTC().Format(time.RFC3339) + `","revoked_intermediates":[],"distrusted_roots":[]}`
	statusEnv, _ := servertrust.SignEnvelope(servertrust.PayloadType, []byte(payload), keys[0], keys[1])
	status := filepath.Join(dir, "status.dsse")
	os.WriteFile(status, statusEnv, 0o644)

	f1, f2 := filepath.Join(dir, "f1.pem"), filepath.Join(dir, "f2.pem")
	if err := keygen([]string{"-out", f1}); err != nil {
		t.Fatal(err)
	}
	if err := keygen([]string{"-out", f1}); err == nil {
		t.Fatal("keygen заменил существующий ключ")
	}
	if err := keygen([]string{"-out", f2}); err != nil {
		t.Fatal(err)
	}
	d1, d2, d3 := filepath.Join(dir, "d1"), filepath.Join(dir, "d2"), filepath.Join(dir, "d3")
	if err := delegation([]string{"-version", "1", "-key", f1 + ".pub", "-root-key", rootKeys[0], "-root-key", rootKeys[1], "-roots", roots, "-out", d1}, now); err != nil {
		t.Fatal(err)
	}
	if err := delegation([]string{"-version", "1", "-key", f1 + ".pub", "-root-key", rootKeys[0], "-roots", roots, "-out", d1 + "x"}, now); err == nil {
		t.Fatal("делегирование одним корнем выпущено")
	}
	fr := filepath.Join(dir, "fresh")
	if err := freshness([]string{"-key", f1, "-status", status, "-delegation", d1, "-roots", roots, "-out", fr}, now); err != nil {
		t.Fatal(err)
	}
	if err := freshness([]string{"-key", f1, "-status", status, "-delegation", d1, "-ttl", "400h", "-roots", roots, "-out", fr + "x"}, now); err == nil {
		t.Fatal("утверждение больше 15 сут выпущено")
	}
	// Ротация: v2 {F1, F2}, утверждение F2; отзыв: v3 {F2}, F1 отозван — утверждение F1 не выпускается.
	if err := delegation([]string{"-version", "2", "-key", f1 + ".pub", "-key", f2 + ".pub", "-root-key", rootKeys[1], "-root-key", rootKeys[2], "-roots", roots, "-out", d2}, now); err != nil {
		t.Fatal(err)
	}
	if err := freshness([]string{"-key", f2, "-status", status, "-delegation", d2, "-roots", roots, "-out", fr}, now); err != nil {
		t.Fatal(err)
	}
	k1, _ := readKey(f1)
	id1, _, _ := servertrust.PublicKeyID(&k1.PublicKey)
	if err := delegation([]string{"-version", "3", "-key", f2 + ".pub", "-revoke", id1, "-root-key", rootKeys[0], "-root-key", rootKeys[2], "-roots", roots, "-out", d3}, now); err != nil {
		t.Fatal(err)
	}
	err := freshness([]string{"-key", f1, "-status", status, "-delegation", d3, "-roots", roots, "-out", fr + "y"}, now)
	if err == nil || !strings.Contains(err.Error(), "freshness:5") {
		t.Fatalf("утверждение отозванным F: %v", err)
	}
	// publish: согласованный снимок пишется; несогласованный (утверждение о другом делегировании) — нет.
	bundle := filepath.Join(dir, "trust.bundle")
	if err := freshness([]string{"-key", f2, "-status", status, "-delegation", d3, "-roots", roots, "-out", fr}, now); err != nil {
		t.Fatal(err)
	}
	if err := publish([]string{"-status", status, "-delegation", d3, "-freshness", fr, "-roots", roots, "-out", bundle}, now); err != nil {
		t.Fatalf("publish: %v", err)
	}
	raw, _ := os.ReadFile(bundle)
	if _, err := servertrust.DecodeBundle(raw); err != nil {
		t.Fatalf("снимок не разбирается: %v", err)
	}
	if err := publish([]string{"-status", status, "-delegation", d2, "-freshness", fr, "-roots", roots, "-out", bundle + "x"}, now); err == nil {
		t.Fatal("несогласованный снимок опубликован")
	}
	if _, err := os.Stat(bundle + "x"); err == nil {
		t.Fatal("отвергнутый снимок записан")
	}
	// ADR-141, переходный этап: статус, подписанный до перехода прежним типом, по-прежнему получает утверждение
	// свежести и публикуется (с предупреждением); проверка снимка та же, что у клиента.
	legacyEnv, _ := servertrust.SignEnvelope(servertrust.LegacyPayloadType, []byte(payload), keys[0], keys[2])
	legacy := filepath.Join(dir, "status-legacy.dsse")
	os.WriteFile(legacy, legacyEnv, 0o644)
	frl := filepath.Join(dir, "fresh-legacy")
	if err := freshness([]string{"-key", f2, "-status", legacy, "-delegation", d3, "-roots", roots, "-out", frl}, now); err != nil {
		t.Fatalf("свежесть статуса прежнего типа: %v", err)
	}
	if err := publish([]string{"-status", legacy, "-delegation", d3, "-freshness", frl, "-roots", roots, "-out", bundle + "l"}, now); err != nil {
		t.Fatalf("publish статуса прежнего типа: %v", err)
	}
	if st, _ := os.Stat(f1); st.Mode().Perm() != 0o600 {
		t.Fatalf("права ключа F: %v", st.Mode().Perm())
	}
}
