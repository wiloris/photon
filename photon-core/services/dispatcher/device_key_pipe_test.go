package dispatcher

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Ключ устройства через канал (/proc/self/fd/N), как его передаёт приложение, хранящее ключ зашифрованным
// (ADR-086): принимается, читается один раз; права канала — только владельца. Каталог, файл с правами группы и
// повторное чтение исчерпанного канала — отказ.
func TestLoadDeviceKey_Pipe(t *testing.T) {
	if _, err := os.Stat("/proc/self/fd"); err != nil {
		t.Skip("нет /proc/self/fd")
	}
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := w.WriteString(base64.StdEncoding.EncodeToString(priv)); err != nil {
		t.Fatal(err)
	}
	w.Close()
	path := fmt.Sprintf("/proc/self/fd/%d", r.Fd())
	k, err := loadDeviceKey(path)
	if err != nil {
		t.Fatalf("ключ из канала: %v", err)
	}
	if string(k.pub) != string(priv.Public().(ed25519.PublicKey)) {
		t.Fatal("из канала прочитан не тот ключ")
	}
	if _, err := loadDeviceKey(path); err == nil {
		t.Fatal("исчерпанный канал принят повторно")
	}

	dir := t.TempDir()
	if _, err := loadDeviceKey(dir); err == nil || !strings.Contains(err.Error(), "не обычный файл и не канал") {
		t.Fatalf("каталог: %v", err)
	}
	f := filepath.Join(dir, "group.key")
	if err := os.WriteFile(f, []byte(base64.StdEncoding.EncodeToString(priv)), 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := loadDeviceKey(f); err == nil {
		t.Fatal("файл с правами группы принят")
	}
}
