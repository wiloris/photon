package enrollment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Device — устройство аккаунта (1200).
type Device struct {
	DeviceID  string `json:"device_id"`
	Name      string `json:"name"`
	CreatedAt string `json:"created_at"`
	LastSeen  string `json:"last_seen"`
	Current   bool   `json:"current"`
}

// Pending — ожидающая регистрация (1200).
type Pending struct {
	PendingID string `json:"pending_id"`
	Name      string `json:"name"`
	Code      string `json:"code"`
	CreatedAt string `json:"created_at"`
	ExpiresAt string `json:"expires_at"`
}

// Devices — устройства и ожидающие регистрации аккаунта вошедшего устройства.
func (e *Enroller) Devices(ctx context.Context) ([]Device, []Pending, error) {
	data, err := e.call(ctx, ActionDeviceList, map[string]any{})
	if err != nil {
		return nil, nil, err
	}
	var out struct {
		Devices []Device  `json:"devices"`
		Pending []Pending `json:"pending"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, nil, err
	}
	return out.Devices, out.Pending, nil
}

// Approve — подтвердить ожидающую регистрацию; code сверяет пользователь с кодом на новом устройстве.
func (e *Enroller) Approve(ctx context.Context, pendingID, code string) (string, error) {
	data, err := e.call(ctx, ActionDeviceApprove, map[string]string{"pending_id": pendingID, "code": code})
	if err != nil {
		return "", err
	}
	var out struct {
		DeviceID string `json:"device_id"`
	}
	// Разбор — отдельной инструкцией: в «return out.DeviceID, json.Unmarshal(…)» порядок чтения поля относительно
	// вызова не задан спецификацией Go, и результат зависел бы от компилятора.
	if err := json.Unmarshal(data, &out); err != nil {
		return "", fmt.Errorf("enrollment: ответ 1201: %w", err)
	}
	if out.DeviceID == "" {
		return "", errors.New("enrollment: ответ 1201 без device_id")
	}
	return out.DeviceID, nil
}

// Reject — отклонить ожидающую регистрацию.
func (e *Enroller) Reject(ctx context.Context, pendingID string) error {
	_, err := e.call(ctx, ActionDeviceReject, map[string]string{"pending_id": pendingID})
	return err
}

// Revoke — отозвать устройство аккаунта (в том числе своё).
func (e *Enroller) Revoke(ctx context.Context, deviceID string) error {
	_, err := e.call(ctx, ActionDeviceRevoke, map[string]string{"device_id": deviceID})
	return err
}

// DevicesChanged — событие devices_changed из event_json Core (MESSAGE): отзыв устройства аккаунта.
type DevicesChanged struct {
	RevokedDeviceID string
}

// ParseDevicesChanged — event_json → DevicesChanged; ok=false — другое событие.
func ParseDevicesChanged(eventJSON []byte) (DevicesChanged, bool) {
	var ev struct {
		Type  string `json:"type"`
		Event string `json:"event"`
		Data  struct {
			RevokedDeviceID string `json:"revoked_device_id"`
		} `json:"data"`
	}
	if json.Unmarshal(eventJSON, &ev) != nil || ev.Type != "MESSAGE" || ev.Event != "devices_changed" {
		return DevicesChanged{}, false
	}
	return DevicesChanged{RevokedDeviceID: ev.Data.RevokedDeviceID}, true
}

// StateStore — где клиент хранит последнее известное состояние регистрации (для экрана «ожидает подтверждения»
// и разбора после перезапуска). Источник истины — сервер (Status); запись — кэш.
type StateStore interface {
	Load() (Status, error)
	Save(Status) error
}

// FileState — состояние регистрации в файле JSON (0600, атомарная замена).
type FileState struct{ Path string }

func (f FileState) Load() (Status, error) {
	var st Status
	b, err := os.ReadFile(f.Path)
	if err != nil {
		return st, err
	}
	return st, json.Unmarshal(b, &st)
}

func (f FileState) Save(st Status) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(f.Path), filepath.Base(f.Path)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp.Name(), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), f.Path)
}
