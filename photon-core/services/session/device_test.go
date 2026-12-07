package session

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
)

// Вход устройства (docs/device-auth.md §1–§2) на фальшивом соединении с exporter. Настоящие QUIC и TCP с
// проверкой на сервере — photon-server/integration (device_*_test.go).

type edSigner struct{ priv ed25519.PrivateKey }

func newEdSigner(t *testing.T) *edSigner {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &edSigner{priv}
}
func (s *edSigner) PublicKey() []byte { return s.priv.Public().(ed25519.PublicKey) }
func (s *edSigner) Sign(_ context.Context, m []byte) ([]byte, error) {
	return ed25519.Sign(s.priv, m), nil
}

// boundConn — fakeConn с exporter, зависящим от метки (как настоящий TLS).
type boundConn struct {
	*fakeConn
	secret []byte
}

func (c *boundConn) ExportKeyingMaterial(label string, _ []byte, n int) ([]byte, error) {
	out := make([]byte, n)
	for i := range out {
		out[i] = c.secret[i%len(c.secret)] ^ byte(len(label)+i)
	}
	return out, nil
}

type capture struct {
	mu   sync.Mutex
	auth map[string]any
}

func capturingHandshake(c *capture) streamHandler {
	return func(t *testing.T, idx int, srv io.ReadWriteCloser) {
		defer srv.Close()
		var auth, mode map[string]any
		if err := readFrames(t, srv, &auth, &mode); err != nil {
			return
		}
		c.mu.Lock()
		c.auth = auth
		c.mu.Unlock()
		writeJSON(t, srv, map[string]any{"ok": true})
	}
}

func TestDevice_ProofIsBoundToExporter(t *testing.T) {
	signer := newEdSigner(t)
	var cap capture
	conn := &boundConn{fakeConn: newFakeConn(t, capturingHandshake(&cap)), secret: []byte("tls-session-A")}
	s, err := New(Config{Transport: &fakeTransport{next: func() (ports.Connection, error) { return conn, nil }}, Endpoint: "e", Mode: ModeAction, Device: signer})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	cap.mu.Lock()
	auth := cap.auth
	cap.mu.Unlock()
	if _, has := auth["session_token"]; has {
		t.Fatal("вместе с доказательством устройства ушёл токен")
	}
	key, _ := base64.StdEncoding.DecodeString(auth["device_key"].(string))
	sig, _ := base64.StdEncoding.DecodeString(auth["device_sig"].(string))
	ekm, _ := conn.ExportKeyingMaterial(ExporterLabelAuth, nil, ExporterLen)
	if !ed25519.Verify(key, append([]byte(DeviceAuthDomain), ekm...), sig) {
		t.Fatal("подпись не над photon-device-auth: ‖ exporter этого соединения")
	}
	other := &boundConn{secret: []byte("tls-session-B")}
	ekmB, _ := other.ExportKeyingMaterial(ExporterLabelAuth, nil, ExporterLen)
	if ed25519.Verify(key, append([]byte(DeviceAuthDomain), ekmB...), sig) {
		t.Fatal("подпись годится для другого соединения")
	}
	ekmE, _ := conn.ExportKeyingMaterial(ExporterLabelEnroll, nil, ExporterLen)
	if ed25519.Verify(key, append([]byte(DeviceEnrollDomain), ekmE...), sig) {
		t.Fatal("подпись входа годится для регистрации")
	}
}

// Соединение без exporter — отказ до первого байта: ни одного стрима не открыто.
func TestDevice_NoBinderRefusesBeforeSending(t *testing.T) {
	conn := newFakeConn(t, okHandshake(nil))
	s, _ := New(Config{Transport: &fakeTransport{conn: conn}, Endpoint: "e", Mode: ModeAction, Device: newEdSigner(t)})
	defer s.Close()
	err := s.Connect(context.Background())
	if !errors.Is(err, ErrNoChannelBinding) {
		t.Fatalf("Connect: %v, want ErrNoChannelBinding", err)
	}
	conn.mu.Lock()
	opened := conn.openCalls
	conn.mu.Unlock()
	if opened != 0 {
		t.Fatalf("открыто стримов: %d", opened)
	}
}

func TestDevice_WithTokenRejected(t *testing.T) {
	if _, err := New(Config{Transport: &fakeTransport{}, Endpoint: "e", Mode: ModeAction, Device: newEdSigner(t), SessionToken: "t"}); err == nil {
		t.Fatal("Device вместе с SessionToken принят")
	}
}
