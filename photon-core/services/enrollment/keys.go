// Package enrollment — клиентский жизненный цикл регистрации и восстановления устройства в Photon Server
// (ADR-136, ADR-138, ADR-139) поверх локальных действий Core 830–832 и действий 1200–1203.
//
// Разделение (требование задачи): протокол — здесь и в services/session; ключ устройства — CreateDeviceKey (явное
// создание, ADR-069) и bridge.device инстанса; OIDC — платформенный механизм за интерфейсом IDTokenSource:
// пакет не знает ни Google, ни Android, ни браузера. Своей системы идентичности устройств нет — ключ Ed25519
// ADR-021, реестр — сервера.
package enrollment

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	ed25519adapter "github.com/wiloris/photon/photon-core/adapters/ed25519"
	"github.com/wiloris/photon/photon-core/ports"
)

// ErrKeyExists — ключ уже есть: создание не заменяет идентичность устройства (ADR-069 §4.2).
var ErrKeyExists = errors.New("enrollment: ключ устройства уже существует — создание его не заменяет")

// CreateDeviceKey создаёт ключ устройства в path — base64 64-байтного закрытого ключа Ed25519, права 0600 (формат
// bridge.device.key_path). Существующий файл не трогается (ErrKeyExists): потеря ключа — не повод молча
// создать новый (ADR-069). Возвращает открытый ключ.
func CreateDeviceKey(ctx context.Context, path string) (ports.PublicKey, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("enrollment: %q не абсолютный путь", path)
	}
	id := ed25519adapter.New()
	pair, err := id.Generate(ctx)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return nil, ErrKeyExists
	}
	if err != nil {
		return nil, err
	}
	if _, err := f.Write([]byte(base64.StdEncoding.EncodeToString(pair.Private) + "\n")); err != nil {
		f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	return pair.Public, nil
}
