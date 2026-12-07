package dispatcher

// Ключ устройства для входа в Photon Server (docs/device-auth.md §7, ADR-136). Файл создаёт приложение-
// владелец; Core его только читает (ADR-069): отсутствие файла — ошибка конфигурации, не повод создать ключ.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	ed25519adapter "github.com/wiloris/photon/photon-core/adapters/ed25519"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	"github.com/wiloris/photon/photon-core/services/e2eeclient"
	"github.com/wiloris/photon/photon-core/services/session"
)

// deviceKey — session.DeviceSigner поверх ports.Identity: закрытый ключ не выходит за пределы инстанса.
type deviceKey struct {
	id   ports.Identity
	priv ports.PrivateKey
	pub  ports.PublicKey
}

var _ session.DeviceSigner = (*deviceKey)(nil)

func (k *deviceKey) PublicKey() []byte { return append([]byte(nil), k.pub...) }
func (k *deviceKey) Sign(ctx context.Context, msg []byte) ([]byte, error) {
	return k.id.Sign(ctx, k.priv, msg)
}

// loadDeviceKey читает файл ключа: base64 64-байтного закрытого ключа Ed25519 (формат device.key ADR-068),
// права без доступа группе и остальным. Источник — обычный файл или канал (pipe), в том числе
// `/proc/self/fd/N`: так ключ, хранимый приложением зашифрованным (ADR-086), передаётся ядру без записи на
// диск в открытом виде — то же правило, что у ключа секции p2p. Канал читается до EOF один раз.
func loadDeviceKey(path string) (*deviceKey, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.device.key_path: %q не абсолютный путь", path)
	}
	st, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.device.key_path: %w", err)
	}
	if !st.Mode().IsRegular() && st.Mode()&os.ModeNamedPipe == 0 {
		return nil, errors.New("dispatcher: config_json: bridge.device.key_path: не обычный файл и не канал")
	}
	if st.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.device.key_path: права %v — ключ доступен не только владельцу", st.Mode().Perm())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.device.key_path: %w", err)
	}
	b, err := base64.StdEncoding.Strict().DecodeString(strings.TrimSpace(string(raw)))
	if err != nil || len(b) != 64 {
		return nil, errors.New("dispatcher: config_json: bridge.device.key_path: ожидается base64 64-байтного ключа Ed25519")
	}
	id := ed25519adapter.New()
	pub, err := id.PublicKeyOf(context.Background(), ports.PrivateKey(b))
	if err != nil {
		return nil, fmt.Errorf("dispatcher: config_json: bridge.device.key_path: %w", err)
	}
	// Закрытый ключ Ed25519 несёт открытый в последних 32 байтах; расхождение — испорченный файл.
	if string(pub) != string(b[32:]) {
		return nil, errors.New("dispatcher: config_json: bridge.device.key_path: ключ повреждён")
	}
	return &deviceKey{id: id, priv: ports.PrivateKey(b), pub: pub}, nil
}

// deviceFor — ключ устройства для цели с токеном token: цель с токеном (Bridge, действие 814) входит токеном,
// цель без токена — ключом устройства инстанса (nil, если его нет).
func (d *Dispatcher) deviceFor(token string) session.DeviceSigner {
	if token != "" {
		return nil
	}
	return d.cfg.Device
}

const (
	actionLocalDeviceEnroll          = int32(830) // photonpb.Action_ACTION_LOCAL_DEVICE_ENROLL
	actionLocalDeviceEnrollChallenge = int32(831) // photonpb.Action_ACTION_LOCAL_DEVICE_ENROLL_CHALLENGE
	actionLocalDeviceEnrollStatus    = int32(832) // photonpb.Action_ACTION_LOCAL_DEVICE_ENROLL_STATUS
)

// deviceEnroll — локальное действие 830 (docs/device-auth.md §3–§4): соединение enroll по транспорту
// инстанса — лестница с ServerTrust и свежестью, как у любого соединения с точкой. data ответа сервера
// возвращается как есть; отказ сервера — ok:false с его кодом (вердикт операции, ADR-038).
func (d *Dispatcher) deviceEnroll(ctx context.Context, payload []byte) ([]byte, error) {
	if d.cfg.Device == nil {
		return nil, ErrNoDevice
	}
	d.mu.Lock()
	tr := d.tr
	d.mu.Unlock()
	if d.cfg.Endpoint == "" || tr == nil {
		return nil, ErrNoEndpoint
	}
	var req session.EnrollRequest
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return nil, fmt.Errorf("%w: %v", session.ErrInvalidPayload, err)
	}
	if req.IDToken == "" || req.Challenge == "" || len([]rune(req.Name)) > 64 {
		return nil, fmt.Errorf("%w: id_token и challenge (831) обязательны, name — не длиннее 64 символов", session.ErrInvalidPayload)
	}
	cctx, cancel := context.WithTimeout(ctx, d.cfg.ConnectTimeout+d.cfg.CallTimeout)
	defer cancel()
	if d.e2eeRec != nil && !req.LookupOnly {
		req.RecoveryPublic = d.e2eeRec.PublicKey
		if req.Recover {
			sig, err := d.e2eeRec.Sign(cctx, session.RecoveryProof(d.cfg.Device.PublicKey(), req.IDToken))
			if err != nil {
				return nil, err
			}
			req.RecoverySignature = sig
		}
	}
	return enrollResult(session.Enroll(cctx, tr, d.cfg.Endpoint, d.cfg.Device, req))
}

// deviceEnrollChallenge — локальное действие 831 (ADR-138): challenge OIDC для ключа устройства инстанса по
// транспорту инстанса (лестница, ServerTrust, свежесть). payload — {"recover":bool}.
func (d *Dispatcher) deviceEnrollChallenge(ctx context.Context, payload []byte) ([]byte, error) {
	if d.cfg.Device == nil {
		return nil, ErrNoDevice
	}
	d.mu.Lock()
	tr := d.tr
	d.mu.Unlock()
	if d.cfg.Endpoint == "" || tr == nil {
		return nil, ErrNoEndpoint
	}
	var req struct {
		Recover           bool `json:"recover"`
		ProtectedRecovery bool `json:"protected_recovery"`
		SignIn            bool `json:"sign_in"`
	}
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return nil, fmt.Errorf("%w: %v", session.ErrInvalidPayload, err)
	}
	cctx, cancel := context.WithTimeout(ctx, d.cfg.ConnectTimeout+d.cfg.CallTimeout)
	defer cancel()
	if req.ProtectedRecovery && req.Recover {
		return enrollResult(session.DeviceChallenge(cctx, tr, d.cfg.Endpoint, d.cfg.Device, "recover_with_key"))
	}
	if req.SignIn && !req.Recover {
		return enrollResult(session.DeviceChallenge(cctx, tr, d.cfg.Endpoint, d.cfg.Device, "sign_in"))
	}
	return enrollResult(session.EnrollChallenge(cctx, tr, d.cfg.Endpoint, d.cfg.Device, req.Recover))
}

// deviceEnrollStatus — локальное действие 832: состояние регистрации ключа инстанса (enroll_status).
func (d *Dispatcher) deviceEnrollStatus(ctx context.Context) ([]byte, error) {
	if d.cfg.Device == nil {
		return nil, ErrNoDevice
	}
	d.mu.Lock()
	tr := d.tr
	d.mu.Unlock()
	if d.cfg.Endpoint == "" || tr == nil {
		return nil, ErrNoEndpoint
	}
	cctx, cancel := context.WithTimeout(ctx, d.cfg.ConnectTimeout+d.cfg.CallTimeout)
	defer cancel()
	return enrollResult(session.EnrollStatus(cctx, tr, d.cfg.Endpoint, d.cfg.Device))
}

// completeDeviceRecovery runs after 830 approved the person and their recovery
// key. Until the server receives a complete MLS setup this key cannot log in.
func (d *Dispatcher) completeDeviceRecovery(ctx context.Context, client *e2eeclient.Client, id e2eeID) error {
	d.mu.Lock()
	tr := d.tr
	d.mu.Unlock()
	if d.cfg.Endpoint == "" || tr == nil || d.cfg.Device == nil {
		return ErrNoEndpoint
	}
	type recoveryStatus struct {
		Status      string              `json:"status"`
		PhotonID    string              `json:"photon_id"`
		DeviceID    string              `json:"device_id"`
		Plan        devlog.RecoveryPlan `json:"recovery_plan"`
		OperationID string              `json:"recovery_operation_id"`
		State       string              `json:"recovery_operation_state"`
	}
	op := session.RecoveryOperationID(d.cfg.Device.PublicKey())
	matches := func(status recoveryStatus) bool {
		return status.PhotonID == id.Account && status.DeviceID == id.Device && status.OperationID == op
	}
	readStatus := func() (recoveryStatus, error) {
		var status recoveryStatus
		data, err := session.EnrollStatus(ctx, tr, d.cfg.Endpoint, d.cfg.Device)
		if err == nil {
			err = json.Unmarshal(data, &status)
		}
		return status, err
	}
	status, err := readStatus()
	if err != nil {
		return err
	}
	if !matches(status) {
		return ErrE2EEOtherIdentity
	}
	if status.Status == "none" && status.State == "expired" {
		return fmt.Errorf("%w: recovery_expired", session.ErrEnrollRejected)
	}
	if status.Status == "enrolled" && status.State == "committed" {
		return nil
	}
	if status.Status == "recovering" && status.State == "reserved" {
		setup, err := client.Service().PrepareRecovery(ctx, status.Plan)
		if err != nil {
			return err
		}
		raw, err := session.Enroll(ctx, tr, d.cfg.Endpoint, d.cfg.Device, session.EnrollRequest{
			RecoveryOperationID: op, RecoverySetup: &setup,
		})
		if err == nil {
			var committed recoveryStatus
			if err := json.Unmarshal(raw, &committed); err != nil {
				return err
			}
			if matches(committed) && committed.Status == "enrolled" && committed.State == "committed" {
				return nil
			}
			return ErrE2EEOtherIdentity
		}
		if session.IsTransientExchange(err) {
			confirmed, checkErr := readStatus()
			if checkErr == nil && matches(confirmed) && confirmed.Status == "enrolled" && confirmed.State == "committed" {
				return nil
			}
		}
		return err
	}
	return ErrE2EEOtherIdentity
}

// enrollResult — ответ 830/831: отказ сервера — вердикт ok:false с его кодом (ADR-038), не ошибка вызова.
func enrollResult(data json.RawMessage, err error) ([]byte, error) {
	if errors.Is(err, session.ErrEnrollRejected) {
		code := strings.TrimSpace(strings.TrimPrefix(err.Error(), session.ErrEnrollRejected.Error()+":"))
		return envelope(session.Response{OK: false, Error: code})
	}
	if err != nil {
		return nil, err
	}
	return envelope(session.Response{OK: true, Data: data})
}
