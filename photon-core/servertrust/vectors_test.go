package servertrust

import (
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Формат общих векторов — docs/server-trust.md §9.

type vectorFile struct {
	Format    string            `json:"format"`
	TestOnly  string            `json:"test_only"`
	Roots     []string          `json:"roots"`
	Endpoints map[string]string `json:"endpoints"`
	Certs     map[string]string `json:"certs"`
	Envelopes map[string]string `json:"envelopes"`
	Vectors   []vector          `json:"vectors"`
}

type vector struct {
	Name       string  `json:"name"`
	Why        string  `json:"why"`
	State      vState  `json:"state"`
	Steps      []vStep `json:"steps"`
	FinalState vState  `json:"final_state"`
}

type vState struct {
	Version          uint64   `json:"version"`
	PayloadB64       string   `json:"payload_b64"`
	Revoked          []string `json:"revoked"`
	Distrusted       []string `json:"distrusted"`
	MinLeafNotBefore *string  `json:"min_leaf_not_before"`
	TFloor           *string  `json:"t_floor"`
}

type vStep struct {
	Op       string   `json:"op"`
	Chain    []string `json:"chain,omitempty"`
	Endpoint string   `json:"endpoint,omitempty"`
	Addr     string   `json:"addr,omitempty"`
	Envelope string   `json:"envelope,omitempty"`
	Clock    string   `json:"clock"`
	U        *string  `json:"u,omitempty"`
	Baseline bool     `json:"baseline,omitempty"`
	Expect   string   `json:"expect"`
}

func (v vState) toState(t *testing.T) State {
	t.Helper()
	p, err := base64.StdEncoding.DecodeString(v.PayloadB64)
	if err != nil {
		t.Fatalf("payload_b64: %v", err)
	}
	s := State{Version: v.Version, Revoked: map[string]bool{}, Distrusted: map[string]bool{}}
	if len(p) > 0 {
		s.Payload = p
	}
	for _, k := range v.Revoked {
		s.Revoked[k] = true
	}
	for _, k := range v.Distrusted {
		s.Distrusted[k] = true
	}
	if v.MinLeafNotBefore != nil {
		s.MinLeafNotBefore = mustTime(t, *v.MinLeafNotBefore)
	}
	if v.TFloor != nil {
		s.TFloor = mustTime(t, *v.TFloor)
	}
	return s
}

func fromState(s State) vState {
	v := vState{
		Version:    s.Version,
		PayloadB64: base64.StdEncoding.EncodeToString(s.Payload),
		Revoked:    Sorted(s.Revoked),
		Distrusted: Sorted(s.Distrusted),
	}
	if !s.MinLeafNotBefore.IsZero() {
		x := fmtTime(s.MinLeafNotBefore)
		v.MinLeafNotBefore = &x
	}
	if !s.TFloor.IsZero() {
		x := fmtTime(s.TFloor)
		v.TFloor = &x
	}
	return v
}

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	x, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("время %q: %v", s, err)
	}
	return x.UTC()
}

func mustPEM(t *testing.T, s string) *x509.Certificate {
	t.Helper()
	b, _ := pem.Decode([]byte(s))
	if b == nil {
		t.Fatal("PEM не разобран")
	}
	c, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestVectors прогоняет оба набора векторов (vectorSets, ADR-141): набор Photon и прежний набор, общий с
// Kotlin-реализацией; ожидания в них заданы генератором по сценарию, а не этим кодом. Прежний набор подписан
// прежним типом статуса и остаётся испытанием совместимости переходного этапа.
func TestVectors(t *testing.T) {
	for name, set := range vectorSets {
		t.Run(name, func(t *testing.T) { runVectorSet(t, set) })
	}
}

func runVectorSet(t *testing.T, set genSet) {
	files, _ := filepath.Glob(filepath.Join(set.dir, "*.json"))
	if len(files) == 0 {
		t.Fatal("нет векторов: go test -run 'TestGenerate(PC)?Vectors' -args -update -update-pc -vectors-set …")
	}
	total := 0
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var vf vectorFile
		if err := json.Unmarshal(raw, &vf); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		if vf.Format != set.format {
			t.Fatalf("%s: формат %q", f, vf.Format)
		}
		var roots []*x509.Certificate
		for _, r := range vf.Roots {
			roots = append(roots, mustPEM(t, r))
		}
		ver, err := NewVerifier(roots)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		for _, vec := range vf.Vectors {
			vec := vec
			total++
			t.Run(filepath.Base(f)+"/"+vec.Name, func(t *testing.T) {
				runVector(t, ver, &vf, vec)
			})
		}
	}
	t.Logf("векторов: %d в %d файлах", total, len(files))
}

func runVector(t *testing.T, ver *Verifier, vf *vectorFile, vec vector) {
	st := vec.State.toState(t)
	for i, s := range vec.Steps {
		clock := mustTime(t, s.Clock)
		before := st.Clone()
		var got string
		switch s.Op {
		case "chain":
			var chain []*x509.Certificate
			for _, n := range s.Chain {
				p, ok := vf.Certs[n]
				if !ok {
					t.Fatalf("шаг %d: нет сертификата %q", i, n)
				}
				chain = append(chain, mustPEM(t, p))
			}
			pol, ok := vf.Endpoints[s.Endpoint]
			if !ok {
				t.Fatalf("шаг %d: нет точки %q", i, s.Endpoint)
			}
			ns, _, err := ver.VerifyChain(st, chain, Endpoint{Name: s.Endpoint, Policy: pol}, s.Addr, clock)
			got = "ok"
			if err != nil {
				got = err.(*ChainError).Code
				if !ns.Equal(before) {
					t.Fatalf("шаг %d: отказ цепочки изменил состояние", i)
				}
			}
			if !st.Equal(before) {
				t.Fatalf("шаг %d: вызов изменил входное состояние", i)
			}
			st = ns
		case "status":
			env, ok := vf.Envelopes[s.Envelope]
			if !ok {
				t.Fatalf("шаг %d: нет конверта %q", i, s.Envelope)
			}
			var res Result
			var ns State
			if s.Baseline {
				res, ns = ver.ApplyBaseline(st, []byte(env), clock)
			} else {
				if s.U == nil {
					t.Fatalf("шаг %d: нет u", i)
				}
				res, ns = ver.ApplyStatus(st, []byte(env), clock, mustTime(t, *s.U))
			}
			got = string(res.Outcome)
			if res.Outcome != Applied && !ns.Equal(before) {
				t.Fatalf("шаг %d: исход %s изменил состояние", i, res.Outcome)
			}
			if got != s.Expect {
				t.Logf("шаг %d: причина: %v", i, res.Err)
			}
			if !st.Equal(before) {
				t.Fatalf("шаг %d: вызов изменил входное состояние", i)
			}
			st = ns
		default:
			t.Fatalf("шаг %d: op %q", i, s.Op)
		}
		if got != s.Expect {
			t.Fatalf("шаг %d (%s): получено %q, ожидалось %q", i, s.Op, got, s.Expect)
		}
	}
	want := vec.FinalState.toState(t)
	if !st.Equal(want) {
		g, _ := json.Marshal(fromState(st))
		w, _ := json.Marshal(fromState(want))
		t.Fatalf("итоговое состояние:\n получено %s\n ожидалось %s", g, w)
	}
}
