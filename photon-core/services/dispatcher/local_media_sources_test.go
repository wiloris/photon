package dispatcher

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/media"
)

func sourceDispatcher(t *testing.T, dir string) *Dispatcher {
	t.Helper()
	key := filepath.Join(dir, "key")
	if _, err := os.Stat(key); os.IsNotExist(err) {
		if err = os.WriteFile(key, []byte(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{4}, 32))), 0600); err != nil {
			t.Fatal(err)
		}
	}
	d, err := New(Config{StoragePath: filepath.Join(dir, "s.db")})
	if err != nil {
		t.Fatal(err)
	}
	// As in TestE2EEIdentityLazy: no network, real Storage and local composition;
	// the unrelated authenticated transport signer/MLS engine are test seams.
	d.cfg.Media = LocalMediaConfig{Enabled: true}
	d.cfg.Device = fakeSigner{}
	d.cfg.E2EE = E2EEConfig{KeyPath: key, NewEngine: func([]byte) (e2ee.Engine, error) { return nopEngine{}, nil }}
	if err = d.openE2EE(); err != nil {
		t.Fatal(err)
	}
	if d.e2ee == nil {
		if err = d.setupIdentity("100000001", "d1", false); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { d.Close() })
	return d
}
func sourceCall(t *testing.T, d *Dispatcher, a int32, payload string, out any) string {
	t.Helper()
	raw, err := d.SendAction(a, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	var env struct {
		OK    bool            `json:"ok"`
		Error string          `json:"error"`
		Data  json.RawMessage `json:"data"`
	}
	if json.Unmarshal(raw, &env) != nil {
		t.Fatal("invalid response")
	}
	if !env.OK {
		return env.Error
	}
	if out != nil && json.Unmarshal(env.Data, out) != nil {
		t.Fatal("invalid data")
	}
	if bytes.Contains(raw, []byte("descriptor")) || bytes.Contains(raw, []byte("cipher_hash")) {
		t.Fatal("private record exposed")
	}
	return ""
}
func TestMediaSourceActionsLifecycle(t *testing.T) {
	dir := t.TempDir()
	d := sourceDispatcher(t, dir)
	var g media.SourceGrant
	if code := sourceCall(t, d, 870, `{"version":1,"request_id":"one","name":"secret.txt","mime":"text/plain","size":3}`, &g); code != "" {
		t.Fatal(code)
	}
	if !filepath.IsAbs(g.Path) {
		t.Fatal("no staging path")
	}
	if err := os.WriteFile(g.Path, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	var s media.SourceSnapshot
	if code := sourceCall(t, d, 871, `{"version":1,"source_id":"one"}`, &s); code != "" || s.State != "sealed" {
		t.Fatal(code, s)
	}
	if _, err := os.Stat(g.Path); !os.IsNotExist(err) {
		t.Fatal("plaintext remains")
	}
	d.Close()
	reopened := sourceDispatcher(t, dir)
	if code := sourceCall(t, reopened, 872, `{"version":1,"source_id":"one"}`, &s); code != "" || s.State != "sealed" {
		t.Fatal(code, s)
	}
	if code := sourceCall(t, reopened, 871, `{"version":1,"source_id":"one"}`, &s); code != "" {
		t.Fatal(code)
	}
	if code := sourceCall(t, reopened, 873, `{"version":1,"source_id":"one"}`, nil); code != "media_source_closed" {
		t.Fatal(code)
	}
}
func TestMediaKeyLossAndIdentityReplacement(t *testing.T) {
	for _, kind := range []string{"key", "identity"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			d := sourceDispatcher(t, dir)
			var g media.SourceGrant
			if code := sourceCall(t, d, 870, `{"version":1,"request_id":"one","name":"secret","size":3}`, &g); code != "" {
				t.Fatal(code)
			}
			os.WriteFile(g.Path, []byte("abc"), 0600)
			if kind == "identity" {
				if err := d.setupIdentity("100000001", "d2", true); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := os.WriteFile(filepath.Join(dir, "key"), []byte(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))), 0600); err != nil {
					t.Fatal(err)
				}
				if err := d.openE2EE(); err == nil {
					t.Fatal("wrong key accepted")
				}
				if err := os.WriteFile(filepath.Join(dir, "key"), []byte(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{4}, 32))), 0600); err != nil {
					t.Fatal(err)
				}
				d.Close()
				d = sourceDispatcher(t, dir)
				if d.localMedia == nil {
					t.Fatal("original key no longer opens media")
				}
				return
			}
			if _, err := os.Stat(g.Path); !os.IsNotExist(err) {
				t.Fatal("plaintext survived invalidation")
			}
			if code := sourceCall(t, d, 872, `{"version":1,"source_id":"one"}`, nil); code != "media_local_state_unavailable" {
				t.Fatal(code)
			}
		})
	}
}
func TestMediaConfigAndDisabledActions(t *testing.T) {
	d, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if code := sourceCall(t, d, 870, `{"version":1}`, nil); code != "media_not_configured" {
		t.Fatal(code)
	}
	for _, raw := range []string{
		`{"media":{"enabled":true}}`,
		`{"storage":{"path":"/tmp/photon-test.db"},"e2ee":{"key_path":"/tmp/key"},"media":{"enabled":true,"max_sources":-1}}`,
	} {
		if _, err := ParseConfig([]byte(raw)); err == nil {
			t.Fatal("bad media config accepted")
		}
	}
}
