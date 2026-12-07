package servertrust

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// PAE по примеру из спецификации DSSE (protocol.md): общий для Go и Kotlin эталон байтов подписи.
func TestPAEMatchesDSSESpec(t *testing.T) {
	got := PAE("http://example.com/HelloWorld", []byte("hello world"))
	want := []byte("DSSEv1 29 http://example.com/HelloWorld 11 hello world")
	if !bytes.Equal(got, want) {
		t.Fatalf("PAE = %q", got)
	}
}

func TestNewVerifierRejectsBadRoots(t *testing.T) {
	if _, err := NewVerifier(nil); err == nil {
		t.Fatal("пустой набор корней принят")
	}
	root := mk(t, spec{cn: "r", ca: true, pathLen: 2, nb: t0.Add(-day), na: t0.Add(day)}, nil)
	if _, err := NewVerifier([]*x509.Certificate{root.cert, root.cert}); err == nil {
		t.Fatal("повтор ключа корня принят")
	}
	rsaRoot := mk(t, spec{cn: "rsa", ca: true, pathLen: 2, rsaKey: true, nb: t0.Add(-day), na: t0.Add(day)}, nil)
	if _, err := NewVerifier([]*x509.Certificate{rsaRoot.cert}); err == nil {
		t.Fatal("RSA-корень принят")
	}
	leaf := mk(t, spec{cn: "leaf", pathLen: -1, nb: t0.Add(-day), na: t0.Add(day)}, &node{root.cert, root.key})
	if _, err := NewVerifier([]*x509.Certificate{leaf.cert}); err == nil {
		t.Fatal("не-CA как корень принят")
	}
}

// Векторы не содержат закрытых ключей: генератор их не сохраняет (spec §9, ограничение этапа 1).
func TestVectorsContainNoPrivateKeys(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join("testdata", "vectors", "*.json"))
	for _, f := range files {
		raw, _ := os.ReadFile(f)
		if bytes.Contains(raw, []byte("PRIVATE KEY")) {
			t.Fatalf("%s содержит закрытый ключ", f)
		}
		var vf vectorFile
		_ = json.Unmarshal(raw, &vf)
		if vf.TestOnly == "" {
			t.Fatalf("%s: нет пометки test_only", f)
		}
	}
}

// Каждый код отказа цепочки и каждый исход статуса встречается в векторах хотя бы раз: иначе
// Kotlin-реализация не получит эталона для этого случая.
func TestVectorsCoverEveryOutcome(t *testing.T) {
	want := map[string]bool{"ok": false}
	for _, c := range []string{CodeUntrusted, CodeValidity, CodeEKU, CodeAddr, CodeLeaf, CodeIntermediate,
		CodePolicy, CodeRevoked, CodeMinLeafNotBefore} {
		want[c] = false
	}
	for _, o := range []Outcome{Applied, Stale, Replay, Conflict, Rejected1, Rejected2, Rejected3, Rejected5} {
		want[string(o)] = false
	}
	files, _ := filepath.Glob(filepath.Join("testdata", "vectors", "*.json"))
	for _, f := range files {
		raw, _ := os.ReadFile(f)
		var vf vectorFile
		if err := json.Unmarshal(raw, &vf); err != nil {
			t.Fatal(err)
		}
		for _, v := range vf.Vectors {
			if v.Why == "" {
				t.Fatalf("%s/%s: нет why", f, v.Name)
			}
			for _, s := range v.Steps {
				if _, ok := want[s.Expect]; !ok {
					t.Fatalf("%s/%s: неизвестный исход %q", f, v.Name, s.Expect)
				}
				want[s.Expect] = true
			}
		}
	}
	for k, seen := range want {
		if !seen {
			t.Errorf("исход %q не покрыт векторами", k)
		}
	}
}

// Параллельное использование одного Verifier (вызывающий — VerifyConnection на нескольких
// соединениях); под -race.
func TestVerifierConcurrentUse(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "vectors", "sequences.json"))
	if err != nil {
		t.Fatal(err)
	}
	var vf vectorFile
	if err := json.Unmarshal(raw, &vf); err != nil {
		t.Fatal(err)
	}
	var roots []*x509.Certificate
	for _, r := range vf.Roots {
		roots = append(roots, mustPEM(t, r))
	}
	v, err := NewVerifier(roots)
	if err != nil {
		t.Fatal(err)
	}
	chain := []*x509.Certificate{mustPEM(t, vf.Certs["L_bridge"]), mustPEM(t, vf.Certs["I_bridge"])}
	ep := Endpoint{Name: "bridge", Policy: vf.Endpoints["bridge"]}
	clock := mustTime(t, "2026-11-01T00:00:00Z")
	done := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func() {
			var err error
			for j := 0; j < 50 && err == nil; j++ {
				_, _, err = v.VerifyChain(State{}, chain, ep, "203.0.113.10", clock)
				if err == nil {
					res, _ := v.ApplyStatus(State{}, []byte(vf.Envelopes["v7_fixed"]), clock, clock)
					if res.Outcome != Applied {
						err = res.Err
					}
				}
			}
			done <- err
		}()
	}
	for i := 0; i < 8; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
