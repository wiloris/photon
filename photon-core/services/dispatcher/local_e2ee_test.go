package dispatcher

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	"github.com/wiloris/photon/photon-core/services/e2eeclient"
)

// Секция e2ee разбирается; без движка, хранилища или ключа устройства инстанс не создаётся — E2EE не
// включается «наполовину» (ADR-148 §3).
func TestE2EEConfig(t *testing.T) {
	dir := t.TempDir()
	key := filepath.Join(dir, "e2ee.key")
	if err := os.WriteFile(key, []byte(base64.StdEncoding.EncodeToString(make([]byte, 32))), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(map[string]any{"storage": map[string]any{"path": filepath.Join(dir, "s.db")},
		"e2ee": map[string]any{"key_path": key, "recovery_key_path": key, "photon_id": "100000001", "device_id": "d1",
			"kt_public_key": base64.StdEncoding.EncodeToString(make([]byte, 32))}})
	cfg, err := ParseConfig(raw)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.E2EE.KeyPath != key || cfg.E2EE.RecoveryKeyPath != key || len(cfg.E2EE.KTPublicKey) != 32 || cfg.E2EE.Account != "100000001" || cfg.E2EE.DeviceID != "d1" {
		t.Fatalf("секция e2ee: %+v", cfg.E2EE)
	}
	if _, err := New(cfg); !errors.Is(err, ErrE2EEUnavailable) {
		t.Fatalf("без движка: %v", err)
	}
	for _, bad := range []string{"AAAA", "не base64"} {
		raw, _ := json.Marshal(map[string]any{"e2ee": map[string]any{"key_path": key, "kt_public_key": bad}})
		if _, err := ParseConfig(raw); err == nil {
			t.Fatalf("ключ прозрачности %q принят", bad)
		}
	}
	cfg.E2EE.NewEngine = func([]byte) (e2ee.Engine, error) { return nil, nil }
	if _, err := New(cfg); !errors.Is(err, ErrE2EEUnavailable) {
		t.Fatalf("без ключа устройства: %v", err)
	}
	// Ключ, доступный группе, не принимается.
	if err := os.Chmod(key, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := loadE2EEKey(key); err == nil {
		t.Fatal("ключ с правами группы принят")
	}
	if _, err := loadRecoveryKey(key); err == nil {
		t.Fatal("ключ восстановления с правами группы принят")
	}
	// Ключ восстановления: тот же seed — тот же публичный ключ, подпись проверяется им.
	if err := os.Chmod(key, 0o600); err != nil {
		t.Fatal(err)
	}
	rk, err := loadRecoveryKey(key)
	if err != nil {
		t.Fatal(err)
	}
	sig, _ := rk.Sign(context.Background(), []byte("m"))
	if !ed25519.Verify(rk.PublicKey, []byte("m"), sig) || !bytes.Equal(rk.PublicKey, ed25519.NewKeyFromSeed(make([]byte, 32)).Public().(ed25519.PublicKey)) {
		t.Fatal("ключ восстановления разобран неверно")
	}
}

// Действия 840–850 без секции e2ee — отказ, а не пустой успех.
func TestE2EEActionsWithoutConfig(t *testing.T) {
	d, err := New(Config{StoragePath: filepath.Join(t.TempDir(), "s.db")})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for a := actionE2EEStatus; a <= actionE2EEMessages; a++ {
		payload := []byte(`{}`)
		if a == actionE2EESend {
			payload = []byte(`{"conversation_id":"c","client_msg_id":"m","text":"text"}`)
		}
		if _, err := d.SendAction(a, payload); !errors.Is(err, ErrE2EEUnavailable) {
			t.Fatalf("%d: %v", a, err)
		}
	}
}

// Отказы политики — коды ответа, которые показывает интерфейс.
func TestE2EECodes(t *testing.T) {
	for err, code := range map[error]string{
		e2ee.ErrDeliveryCapability: "delivery_capability_required", e2ee.ErrDeliveryUnverified: "delivery_unverified",
		e2ee.ErrAccountUnverified: "e2ee_unverified", e2ee.ErrIsolated: "e2ee_isolated", e2ee.ErrUnconfirmed: "e2ee_unconfirmed",
		e2ee.ErrMemberRevoked: "e2ee_member_revoked", e2ee.ErrDirectoryConflict: "e2ee_directory_conflict",
		e2eeclient.ErrPeerNotInGroup: "e2ee_peer_not_in_group", &e2eeclient.ServerError{Code: "rate_limited"}: "rate_limited",
	} {
		if got := e2eeCode(err); got != code {
			t.Fatalf("%v: %q", err, got)
		}
	}
	if e2eeCode(errors.New("сеть")) != "" {
		t.Fatal("сбой сети выдан за отказ политики")
	}
}

// nopEngine — движок, методы которого этот тест не вызывает.
type nopEngine struct{ e2ee.Engine }

type fakeSigner struct{}

func (fakeSigner) PublicKey() []byte                            { return make([]byte, 32) }
func (fakeSigner) Sign(context.Context, []byte) ([]byte, error) { return make([]byte, 64), nil }

type journalSigner struct{ key ed25519.PrivateKey }

func (s journalSigner) PublicKey() []byte { return s.key.Public().(ed25519.PublicKey) }
func (s journalSigner) Sign(_ context.Context, data []byte) ([]byte, error) {
	return ed25519.Sign(s.key, data), nil
}

func TestE2EELegacyArchiveBindingUsesOwnJournal(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "e2ee.key")
	if err := os.WriteFile(path, []byte(base64.StdEncoding.EncodeToString(make([]byte, 32))), 0o600); err != nil {
		t.Fatal(err)
	}
	d, err := New(Config{StoragePath: filepath.Join(dir, "core.db")})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	signer := journalSigner{key: ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, 32))}
	d.cfg.Device = signer
	d.cfg.E2EE = E2EEConfig{
		KeyPath: path, RecoveryKeyPath: path,
		NewEngine: func([]byte) (e2ee.Engine, error) { return nopEngine{}, nil },
	}
	if err := d.openE2EE(); err != nil {
		t.Fatal(err)
	}
	if err := d.setupIdentity("100000001", "device", false); err != nil {
		t.Fatal(err)
	}
	service := d.e2ee.Service()
	entry, err := service.NewJournal(d.ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.IngestJournal(d.ctx, []devlog.Entry{entry}); err != nil {
		t.Fatal(err)
	}
	pin := base64.StdEncoding.EncodeToString(d.e2eeRec.PublicKey)
	for _, check := range []struct{ payload, want string }{
		{`{"photon_id":"100000001","device_id":"device"}`, pin},
		{`{"photon_id":"100000002","device_id":"device"}`, "e2ee_other_identity"},
		{`{"photon_id":"100000001","device_id":"other-device"}`, "e2ee_other_identity"},
		{`{}`, "safety_code"},
	} {
		out, err := d.SendAction(actionE2EEStatus, []byte(check.payload))
		if err != nil || !bytes.Contains(out, []byte(check.want)) || (check.want != pin && bytes.Contains(out, []byte(pin))) {
			t.Fatalf("status %s: %s %v", check.payload, out, err)
		}
	}
}

// До регистрации устройства идентичности нет: действия отвечают e2ee_not_set_up, а не сбоем; E2EE_SETUP с
// photon_id и device_id её сохраняет, и после перезапуска инстанса она та же; другая — отказ.
func TestE2EEIdentityLazy(t *testing.T) {
	dir := t.TempDir()
	key := filepath.Join(dir, "e2ee.key")
	if err := os.WriteFile(key, []byte(base64.StdEncoding.EncodeToString(make([]byte, 32))), 0o600); err != nil {
		t.Fatal(err)
	}
	ec := E2EEConfig{KeyPath: key, NewEngine: func([]byte) (e2ee.Engine, error) { return nopEngine{}, nil }}
	// Вход устройства требует ServerTrust (ADR-137) — сеть здесь не нужна: секция e2ee открывается на инстансе с
	// хранилищем, ключ устройства подставлен.
	open := func() *Dispatcher {
		d, err := New(Config{StoragePath: filepath.Join(dir, "s.db")})
		if err != nil {
			t.Fatal(err)
		}
		d.cfg.Device, d.cfg.E2EE = fakeSigner{}, ec
		if err := d.openE2EE(); err != nil {
			t.Fatal(err)
		}
		return d
	}
	d := open()
	out, err := d.SendAction(actionE2EEStatus, []byte(`{}`))
	if err != nil || !strings.Contains(string(out), "e2ee_not_set_up") {
		t.Fatalf("до регистрации: %s %v", out, err)
	}
	if err := d.setupIdentity("100000001", "d1", false); err != nil {
		t.Fatal(err)
	}
	if err := d.setupIdentity("100000001", "d2", false); !errors.Is(err, ErrE2EEOtherIdentity) {
		t.Fatalf("другая идентичность без replace: %v", err)
	}
	d.Close()
	d2 := open()
	if d2.e2ee == nil || d2.e2eeAt != (e2eeID{"100000001", "d1"}) {
		t.Fatalf("идентичность после перезапуска: %+v", d2.e2eeAt)
	}
	// Состояние прежней идентичности (здесь — метка) стирается целиком при явной замене: ключ заново
	// зарегистрирован под новым device_id (регистрация после отзыва, восстановление аккаунта).
	if err := d2.st.Update(d2.ctx, func(tx ports.WriteTx) error { return tx.Put(e2ee.Namespace, []byte("m/old"), []byte("x")) }); err != nil {
		t.Fatal(err)
	}
	if err := d2.setupIdentity("100000001", "d2", true); err != nil {
		t.Fatalf("замена идентичности: %v", err)
	}
	_ = d2.st.View(d2.ctx, func(tx ports.ReadTx) error {
		if _, err := tx.Get(e2ee.Namespace, []byte("m/old")); !errors.Is(err, ports.ErrNotFound) {
			t.Fatalf("состояние прежней идентичности не стёрто: %v", err)
		}
		return nil
	})
	d2.Close()
	d3 := open()
	defer d3.Close()
	if d3.e2eeAt != (e2eeID{"100000001", "d2"}) {
		t.Fatalf("после замены и перезапуска: %+v", d3.e2eeAt)
	}
}
