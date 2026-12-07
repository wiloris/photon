package dispatcher

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// ADR-137 п. 1 (R-5) и ADR-136 п. 7: что конфигурация не допускает.

func writeDeviceKey(t *testing.T, mode os.FileMode) string {
	t.Helper()
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	path := filepath.Join(t.TempDir(), "device.key")
	if err := os.WriteFile(path, []byte(base64.StdEncoding.EncodeToString(priv)+"\n"), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestConfigR5_TrustMandatory(t *testing.T) {
	p := newPKI(t)
	key := writeDeviceKey(t, 0o600)
	cases := map[string]string{
		"device без trust":    `{"bridge":{"endpoint":"127.0.0.1:4443","device":{"key_path":"` + key + `"}}}`,
		"addresses без trust": `{"bridge":{"endpoint":"x.example:4443","addresses":["127.0.0.1"],"session_token":"s"}}`,
		"tcp_port без trust":  `{"bridge":{"endpoint":"127.0.0.1:4443","tcp_port":4443,"session_token":"s"}}`,
		"device и токен":      `{"bridge":{"endpoint":"127.0.0.1:4443","session_token":"s","device":{"key_path":"` + key + `"},"tls":{"trust":` + p.trustJSON() + `}}}`,
		"ключ с правами 0644": `{"bridge":{"endpoint":"127.0.0.1:4443","device":{"key_path":"` + writeDeviceKey(t, 0o644) + `"},"tls":{"trust":` + p.trustJSON() + `}}}`,
		"ключ не абсолютный":  `{"bridge":{"endpoint":"127.0.0.1:4443","device":{"key_path":"device.key"},"tls":{"trust":` + p.trustJSON() + `}}}`,
		"неизвестная точка":   `{"bridge":{"endpoint":"127.0.0.1:4443","session_token":"s","tls":{"trust":` + strings.Replace(p.trustJSON(), `"policy_oid"`, `"point":"enstor","policy_oid"`, 1) + `}}}`,
	}
	for name, raw := range cases {
		if _, err := ParseConfig([]byte(raw)); err == nil {
			t.Errorf("%s: принято", name)
		}
	}
	ok := `{"bridge":{"endpoint":"127.0.0.1:4443","device":{"key_path":"` + key + `"},"tls":{"trust":` + strings.Replace(p.trustJSON(), `"policy_oid"`, `"point":"server","policy_oid"`, 1) + `}}}`
	cfg, err := ParseConfig([]byte(ok))
	if err != nil {
		t.Fatalf("рабочая конфигурация Photon Server: %v", err)
	}
	if cfg.Device == nil || cfg.TLS.Trust.Endpoint.Name != "server" {
		t.Fatalf("ключ устройства или точка не разобраны: %+v", cfg.TLS.Trust.Endpoint)
	}
}

// insecure_skip_verify — только в непроизводственной сборке. Здесь тестовый бинарник (разрешено); правило
// выпускной сборки проверяет TestConfigR5_InsecureRejectedOutsideTests через insecureAllowed.
func TestConfigR5_InsecureOnlyInTestBuilds(t *testing.T) {
	if !insecureAllowed() {
		t.Fatal("в тестовом бинарнике insecure_skip_verify должен приниматься")
	}
	if insecureBuild {
		t.Skip("сборка с тегом photon_insecure")
	}
}

// Выпускная сборка отвергает insecure_skip_verify; сборка с тегом photon_insecure — принимает.
func TestConfigR5_InsecureRejectedInReleaseBuild(t *testing.T) {
	if testing.Short() {
		t.Skip("собирает отдельный бинарник")
	}
	for _, c := range []struct {
		tags, want string
	}{{"", "rejected"}, {"photon_insecure", "accepted"}} {
		args := []string{"run"}
		if c.tags != "" {
			args = append(args, "-tags", c.tags)
		}
		out, err := exec.Command("go", append(args, "./testdata/insecurecheck")...).CombinedOutput()
		if err != nil {
			t.Fatalf("go run (tags %q): %v\n%s", c.tags, err, out)
		}
		if got := strings.TrimSpace(string(out)); got != c.want {
			t.Fatalf("tags %q: %s, want %s", c.tags, got, c.want)
		}
	}
}

// Config, собранный кодом (Go API), проверяется в New теми же правилами, что config_json.
func TestConfigR5_NewEnforcesForProgrammaticConfig(t *testing.T) {
	k, err := loadDeviceKey(writeDeviceKey(t, 0o600))
	if err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]Config{
		"device без trust": {Endpoint: "127.0.0.1:4443", Device: k},
		"tcp без trust":    {Endpoint: "127.0.0.1:4443", SessionToken: "s", TCPPort: "4443"},
		"device и токен":   {Endpoint: "127.0.0.1:4443", Device: k, SessionToken: "s", TLS: TLSOptions{Trust: newPKI(t).opts(t)}},
		"trust и insecure": {Endpoint: "127.0.0.1:4443", SessionToken: "s", TLS: TLSOptions{Trust: newPKI(t).opts(t), InsecureSkipVerify: true}},
	} {
		if d, err := New(cfg.withDefaults()); err == nil {
			d.Close()
			t.Errorf("%s: New принял", name)
		}
	}
}
