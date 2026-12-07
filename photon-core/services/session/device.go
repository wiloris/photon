package session

// Вход устройства в Photon Server — docs/device-auth.md (ADR-136). Challenge — TLS exporter соединения: обе
// стороны вычисляют его сами, подпись уходит в первом кадре handshake, лишнего обмена нет. Подпись привязана
// к этому TLS-соединению: перенесённая в другое (повтор, ретрансляция, подмена) не проверяется.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/diag"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
)

const (
	// ExporterLabelAuth, DeviceAuthDomain — вход зарегистрированного устройства: подписывается
	// DeviceAuthDomain ‖ exporter — ровно device_auth_input ADR-037 (services/account.AuthenticateDevice).
	ExporterLabelAuth = "EXPORTER-photon-device-auth"
	DeviceAuthDomain  = "photon-device-auth:"
	// ExporterLabelEnroll, DeviceEnrollDomain — регистрация нового ключа (другой домен: подпись входа для
	// регистрации не годится и наоборот).
	ExporterLabelEnroll = "EXPORTER-photon-device-enroll"
	DeviceEnrollDomain  = "photon-device-enroll:"
	// ExporterLen — длина exporter.
	ExporterLen = 32

	// ModeEnroll — режим регистрации устройства (docs/device-auth.md §2–§3).
	ModeEnroll Mode = "enroll"
)

// ChannelBinder — необязательный интерфейс соединения адаптера: TLS exporter (ADR-136 п. 2). Реализуют
// adapters/quic и adapters/tcp; обёртки соединений обязаны его пробрасывать. Не часть ports (ADR-020).
type ChannelBinder interface {
	ExportKeyingMaterial(label string, context []byte, length int) ([]byte, error)
}

// DeviceSigner — ключ устройства (ADR-021): закрытый ключ не покидает реализацию.
type DeviceSigner interface {
	PublicKey() []byte
	Sign(ctx context.Context, msg []byte) ([]byte, error)
}

// DeviceProof — доказательство владения ключом для conn: domain ‖ exporter(label), подписанное signer.
func DeviceProof(ctx context.Context, conn ports.Connection, signer DeviceSigner, label, domain string) (pub, sig []byte, err error) {
	b, ok := conn.(ChannelBinder)
	if !ok {
		return nil, nil, ErrNoChannelBinding
	}
	ekm, err := b.ExportKeyingMaterial(label, nil, ExporterLen)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrNoChannelBinding, err)
	}
	msg := append([]byte(domain), ekm...)
	sig, err = signer.Sign(ctx, msg)
	if err != nil {
		return nil, nil, fmt.Errorf("session: подпись устройства: %w", err)
	}
	return signer.PublicKey(), sig, nil
}

// EnrollRequest — третий кадр режима enroll.
type EnrollRequest struct {
	RecoveryOperationID string                `json:"recovery_operation_id,omitempty"`
	RecoverySetup       *devlog.RecoverySetup `json:"recovery_setup,omitempty"`
	ProtectedRecovery   bool                  `json:"protected_recovery,omitempty"`
	SignIn              bool                  `json:"sign_in,omitempty"`
	RecoveryPublic      []byte                `json:"recovery_public,omitempty"`
	RecoverySignature   []byte                `json:"recovery_signature,omitempty"`
	LookupOnly          bool                  `json:"lookup_only,omitempty"`
	LookupRetry         bool                  `json:"lookup_retry,omitempty"`
	IDToken             string                `json:"id_token"`
	Name                string                `json:"name"`
	Recover             bool                  `json:"recover"`
	// Challenge — base64 challenge, полученный EnrollChallenge (ADR-138): nonce id_token выведен из него.
	Challenge string `json:"challenge"`
}

// RecoveryOperationID identifies one recovery for this persisted candidate
// key in the server's realm. It survives client process, challenge and route
// changes. It conveys no authority without the signed device handshake.
func RecoveryOperationID(pub []byte) string {
	h := sha256.New()
	h.Write([]byte("photon-recovery-operation-v1\x00"))
	h.Write(pub)
	return hex.EncodeToString(h.Sum(nil))
}

// RecoveryProof commits the account recovery signer to this device and this verified OIDC assertion.
func RecoveryProof(pub []byte, token string) []byte {
	h := sha256.New()
	h.Write([]byte("photon-account-recovery-v1\x00"))
	h.Write(pub)           // fixed-size Ed25519 public key
	h.Write([]byte(token)) // the signed nonce binds the challenge and operation
	return h.Sum(nil)
}

// EnrollChallenge запрашивает одноразовый challenge для ключа signer и операции (enroll | recover). Ответ —
// data сервера как есть: {"challenge","nonce","expires_at"}; nonce клиент передаёт IdP при входе.
func EnrollChallenge(ctx context.Context, tr ports.Transport, endpoint ports.Endpoint, signer DeviceSigner, recover bool) (json.RawMessage, error) {
	op := "enroll"
	if recover {
		op = "recover"
	}
	return DeviceChallenge(ctx, tr, endpoint, signer, op)
}

func DeviceChallenge(ctx context.Context, tr ports.Transport, endpoint ports.Endpoint, signer DeviceSigner, op string) (json.RawMessage, error) {
	return oneShot(ctx, tr, endpoint, true, func(conn ports.Connection) ([]byte, error) {
		var w bytes.Buffer
		enc := json.NewEncoder(&w)
		_ = enc.Encode(map[string]string{"device_key": base64.StdEncoding.EncodeToString(signer.PublicKey())})
		_ = enc.Encode(map[string]any{"mode": "enroll_challenge", "protocol_version": ProtocolVersion})
		_ = enc.Encode(map[string]string{"op": op})
		return w.Bytes(), nil
	})
}

// Enroll открывает соединение, регистрирует ключ signer и закрывает соединение. Возвращает data ответа
// сервера как есть ({"status":"enrolled"|"pending",…}). Соединение — по транспорту вызывающего (ServerTrust
// и свежесть проверяет он).
func Enroll(ctx context.Context, tr ports.Transport, endpoint ports.Endpoint, signer DeviceSigner, req EnrollRequest) (json.RawMessage, error) {
	if req.RecoveryOperationID == "" && (req.RecoverySetup != nil || req.Recover && req.ProtectedRecovery) {
		req.RecoveryOperationID = RecoveryOperationID(signer.PublicKey())
	}
	return oneShot(ctx, tr, endpoint, req.LookupOnly && req.LookupRetry, func(conn ports.Connection) ([]byte, error) {
		pub, sig, err := DeviceProof(ctx, conn, signer, ExporterLabelEnroll, DeviceEnrollDomain)
		if err != nil {
			return nil, err
		}
		var w bytes.Buffer
		enc := json.NewEncoder(&w)
		_ = enc.Encode(map[string]string{"device_key": base64.StdEncoding.EncodeToString(pub), "enroll_sig": base64.StdEncoding.EncodeToString(sig)})
		_ = enc.Encode(map[string]any{"mode": ModeEnroll, "protocol_version": ProtocolVersion})
		_ = enc.Encode(req)
		return w.Bytes(), nil
	})
}

// EnrollStatus — состояние регистрации ключа signer (enroll_status): {"status":"enrolled"|"pending"|"none",…}.
// Доказательство владения — подпись регистрации над exporter соединения; неудачей входа запрос не считается.
func EnrollStatus(ctx context.Context, tr ports.Transport, endpoint ports.Endpoint, signer DeviceSigner) (json.RawMessage, error) {
	return oneShot(ctx, tr, endpoint, true, func(conn ports.Connection) ([]byte, error) {
		pub, sig, err := DeviceProof(ctx, conn, signer, ExporterLabelEnroll, DeviceEnrollDomain)
		if err != nil {
			return nil, err
		}
		var w bytes.Buffer
		enc := json.NewEncoder(&w)
		_ = enc.Encode(map[string]string{"device_key": base64.StdEncoding.EncodeToString(pub), "enroll_sig": base64.StdEncoding.EncodeToString(sig)})
		_ = enc.Encode(map[string]any{"mode": "enroll_status", "protocol_version": ProtocolVersion})
		return w.Bytes(), nil
	})
}

// oneShot — соединение, один обмен handshake-стрима (кадры от frames), ответ, закрытие. Отказ сервера —
// ErrEnrollRejected с его кодом.
func oneShot(ctx context.Context, tr ports.Transport, endpoint ports.Endpoint, retryReply bool, frames func(ports.Connection) ([]byte, error)) (json.RawMessage, error) {
	return RetryExchange(ctx, func() (json.RawMessage, bool, error) {
		return enrollExchange(ctx, tr, endpoint, retryReply, frames)
	})
}

func enrollExchange(ctx context.Context, tr ports.Transport, endpoint ports.Endpoint, retryReply bool, frames func(ports.Connection) ([]byte, error)) (json.RawMessage, bool, error) {
	conn, err := tr.Connect(ctx, endpoint)
	if err != nil {
		return nil, IsTransientExchange(err), fmt.Errorf("session: enroll: connect: %w", err)
	}
	defer conn.Close()
	if retryReply {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
	}
	defer context.AfterFunc(ctx, func() { _ = conn.Close() })()
	failed := func(stage string, err error, mayRetry bool) (json.RawMessage, bool, error) {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		retry := mayRetry && IsTransientExchange(err)
		if retry && ctx.Err() != context.Canceled {
			markRouteBroken(tr, endpoint, conn)
		}
		return nil, retry, fmt.Errorf("session: enroll: %s: %w", stage, err)
	}
	body, err := frames(conn)
	if err != nil {
		return nil, false, err
	}
	st, err := conn.OpenStream(ctx)
	if err != nil {
		return failed("open stream", err, true)
	}
	defer st.Close()
	started := time.Now()
	_, err = st.Write(body)
	diag.NetworkStage(ctx, "request_write", time.Since(started), err)
	if err != nil {
		return failed("write", err, retryReply)
	}
	var ack struct {
		OK    bool            `json:"ok"`
		Error string          `json:"error"`
		Data  json.RawMessage `json:"data"`
	}
	started = time.Now()
	err = json.NewDecoder(io.LimitReader(st, MaxAckBytes)).Decode(&ack)
	diag.NetworkStage(ctx, "response_read", time.Since(started), err)
	if err != nil {
		return failed("read", err, retryReply)
	}
	if !ack.OK {
		return nil, false, fmt.Errorf("%w: %s", ErrEnrollRejected, ack.Error)
	}
	return ack.Data, false, nil
}
