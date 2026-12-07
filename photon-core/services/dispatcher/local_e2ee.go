package dispatcher

// E2EE PEACE (ADR-148): локальные действия 840–850 над services/e2eeclient. Хранилище — инстанса (namespace
// photon.e2ee), сервер — сессией инстанса, ключ устройства — тот же, которым инстанс входит в Photon Server.
// MLS-движок подставляет корень композиции (bindings, модуль e2ee-mlsgo): модуль photon-core его не импортирует.

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	"github.com/wiloris/photon/photon-core/ports"
	photonpb "github.com/wiloris/photon/photon-core/protobuf"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	"github.com/wiloris/photon/photon-core/services/e2eeclient"
	"github.com/wiloris/photon/photon-core/services/media"
	"github.com/wiloris/photon/photon-core/services/session"
)

const (
	actionE2EEStatus     = int32(photonpb.Action_ACTION_LOCAL_E2EE_STATUS)
	actionE2EESetup      = int32(photonpb.Action_ACTION_LOCAL_E2EE_SETUP)
	actionE2EEApprove    = int32(photonpb.Action_ACTION_LOCAL_E2EE_APPROVE_DEVICE)
	actionE2EERevoke     = int32(photonpb.Action_ACTION_LOCAL_E2EE_REVOKE_DEVICE)
	actionE2EERecover    = int32(photonpb.Action_ACTION_LOCAL_E2EE_RECOVER)
	actionE2EESafetyCode = int32(photonpb.Action_ACTION_LOCAL_E2EE_SAFETY_CODE)
	actionE2EEVerify     = int32(photonpb.Action_ACTION_LOCAL_E2EE_VERIFY)
	actionE2EEOpen       = int32(photonpb.Action_ACTION_LOCAL_E2EE_OPEN)
	actionE2EESend       = int32(photonpb.Action_ACTION_LOCAL_E2EE_SEND)
	actionE2EESync       = int32(photonpb.Action_ACTION_LOCAL_E2EE_SYNC)
	actionE2EEMessages   = int32(photonpb.Action_ACTION_LOCAL_E2EE_MESSAGES)
	actionE2EEAccept     = int32(photonpb.Action_ACTION_LOCAL_E2EE_ACCEPT_CHANGE)
)

func isE2EEAction(a int32) bool { return a >= actionE2EEStatus && a <= actionChannelVerify }

// ErrE2EEUnavailable — секция e2ee не настроена (или нет движка, хранилища, ключа устройства).
var ErrE2EEUnavailable = errors.New("dispatcher: e2ee is not configured")

// E2EEConfig — секция e2ee (ADR-148 §3).
type E2EEConfig struct {
	// KeyPath — ключ хранилища E2EE: base64 32 байт, обычный файл без доступа группе и остальным или канал (как
	// ключ устройства, ADR-086). Ядро ключ не создаёт.
	KeyPath string
	// RecoveryKeyPath — ключ восстановления аккаунта (ADR-149 §2): base64 32-байтного seed Ed25519, те же
	// требования к файлу. Общий для устройств аккаунта; приложение хранит его в своей резервной копии. Пусто —
	// новое поколение журнала при восстановлении не связывается с прежним, и собеседники примут его только
	// после решения пользователя.
	RecoveryKeyPath string
	// KTPublicKey — закреплённый ключ прозрачности сервера (ADR-149 §3), Ed25519. Задан — журналы устройств
	// годятся для отправки только доказанными журналом прозрачности. nil — прозрачности нет (только для стендов
	// без журнала прозрачности: сервер тогда может незаметно подменить журнал при первом знакомстве).
	KTPublicKey ed25519.PublicKey
	// Account, DeviceID — свои photon_id и device_id (ответ регистрации устройства).
	Account, DeviceID string
	// NewEngine — MLS-движок для идентичности устройства. Подставляет корень композиции (bindings).
	NewEngine func(identity []byte) (e2ee.Engine, error)
}

func (c E2EEConfig) enabled() bool { return c.KeyPath != "" }

func loadE2EEKey(path string) (ports.SymmetricKey, error) {
	b, err := readSecret32("e2ee.key_path", path)
	return ports.SymmetricKey(b), err
}

// loadRecoveryKey — ключ восстановления аккаунта из seed (ADR-149 §2). Приватная часть остаётся в процессе.
func loadRecoveryKey(path string) (*e2ee.RecoveryKey, error) {
	seed, err := readSecret32("e2ee.recovery_key_path", path)
	if err != nil {
		return nil, err
	}
	k := ed25519.NewKeyFromSeed(seed)
	return &e2ee.RecoveryKey{PublicKey: k.Public().(ed25519.PublicKey),
		Sign: func(_ context.Context, b []byte) ([]byte, error) { return ed25519.Sign(k, b), nil }}, nil
}

// readSecret32 — base64 32 байт из обычного файла без доступа группе и остальным или из канала.
func readSecret32(field, path string) ([]byte, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("dispatcher: config_json: %s: %q не абсолютный путь", field, path)
	}
	st, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("dispatcher: config_json: %s: %w", field, err)
	}
	if !st.Mode().IsRegular() && st.Mode()&os.ModeNamedPipe == 0 {
		return nil, fmt.Errorf("dispatcher: config_json: %s: не обычный файл и не канал", field)
	}
	if st.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("dispatcher: config_json: %s: права %v — ключ доступен не только владельцу", field, st.Mode().Perm())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("dispatcher: config_json: %s: %w", field, err)
	}
	b, err := base64.StdEncoding.Strict().DecodeString(strings.TrimSpace(string(raw)))
	if err != nil || len(b) != 32 {
		return nil, fmt.Errorf("dispatcher: config_json: %s: ожидается base64 32-байтного ключа", field)
	}
	return b, nil
}

// openE2EE — проверка секции e2ee и ключ хранилища E2EE; клиент — сразу, если идентичность устройства известна
// (секция или прежний E2EE_SETUP, сохранённый в хранилище), иначе — при E2EE_SETUP. Своих photon_id и device_id
// приложение до регистрации устройства не знает, а регистрация идёт через этот же инстанс (ADR-148 §3).
func (d *Dispatcher) openE2EE() error {
	c := d.cfg.E2EE
	if !c.enabled() {
		return nil
	}
	switch {
	case c.NewEngine == nil:
		return fmt.Errorf("%w: MLS engine is not linked", ErrE2EEUnavailable)
	case d.st == nil:
		return fmt.Errorf("%w: storage is required", ErrE2EEUnavailable)
	case d.cfg.Device == nil:
		return fmt.Errorf("%w: bridge.device is required", ErrE2EEUnavailable)
	}
	key, err := loadE2EEKey(c.KeyPath)
	if err != nil {
		return err
	}
	if c.RecoveryKeyPath != "" {
		if d.e2eeRec, err = loadRecoveryKey(c.RecoveryKeyPath); err != nil {
			return err
		}
	}
	d.e2eeKey = key
	id, found, err := d.e2eeIdentity()
	if err != nil {
		return err
	}
	if c.Account != "" && c.DeviceID != "" {
		if found && id != (e2eeID{c.Account, c.DeviceID}) {
			return ErrE2EEOtherIdentity
		}
		id, found = e2eeID{c.Account, c.DeviceID}, true
	}
	if !found {
		return nil
	}
	return d.startE2EE(id)
}

type e2eeID struct {
	Account string `json:"a"`
	Device  string `json:"d"`
}

const e2eeIDKey = "id" // идентичность устройства в namespace photon.e2ee (не секрет)

func (d *Dispatcher) e2eeIdentity() (e2eeID, bool, error) {
	var id e2eeID
	var found bool
	err := d.st.View(d.ctx, func(tx ports.ReadTx) error {
		b, err := tx.Get(e2ee.Namespace, []byte(e2eeIDKey))
		if errors.Is(err, ports.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		return json.Unmarshal(b, &id)
	})
	return id, found, err
}

// ErrE2EEOtherIdentity — в хранилище состояние E2EE другой идентичности устройства.
var ErrE2EEOtherIdentity = fmt.Errorf("%w: storage belongs to another device identity", ErrE2EEUnavailable)

// setupIdentity — E2EE_SETUP с photon_id/device_id: сохраняется и открывает клиент. Другая идентичность в том же
// хранилище — отказ, если не replace: состояние MLS и журнал принадлежат одному устройству. replace — приложение
// только что зарегистрировало этот ключ устройства под новой идентичностью (регистрация после отзыва,
// восстановление аккаунта): прежнее состояние принадлежит отозванному устройству и стирается целиком, одной
// транзакцией, вместе с ключом подписи MLS (его сертификат несёт прежнюю идентичность).
func (d *Dispatcher) setupIdentity(account, device string, replace bool) error {
	d.e2eeMu.Lock()
	defer d.e2eeMu.Unlock()
	id := e2eeID{account, device}
	stored, found, err := d.e2eeIdentity()
	if err != nil {
		return err
	}
	if d.e2ee != nil && d.e2eeAt == id {
		return nil
	}
	if found && stored != id && !replace {
		return ErrE2EEOtherIdentity
	}
	if found && stored != id {
		if err := d.closeLocalMedia(); err != nil {
			return err
		}
		d.closeHashtags()
	}
	b, _ := json.Marshal(id)
	err = d.st.Update(d.ctx, func(tx ports.WriteTx) error {
		if found && stored != id {
			if err := d.invalidateLocalMedia(tx, stored.Account); err != nil {
				return err
			}
			if err := invalidateHashtags(tx, stored.Account); err != nil {
				return err
			}
			var keys [][]byte
			if err := tx.ForEach(e2ee.Namespace, func(k, _ []byte) error {
				keys = append(keys, append([]byte(nil), k...))
				return nil
			}); err != nil {
				return err
			}
			for _, k := range keys {
				if err := tx.Delete(e2ee.Namespace, k); err != nil {
					return err
				}
			}
		}
		return tx.Put(e2ee.Namespace, []byte(e2eeIDKey), b)
	})
	if err != nil {
		return err
	}
	d.e2ee = nil
	return d.startE2EE(id)
}

func (d *Dispatcher) startE2EE(id e2eeID) error {
	c := d.cfg.E2EE
	key := d.e2eeKey
	eng, err := c.NewEngine(e2ee.Identity(id.Account, id.Device))
	if err != nil {
		return err
	}
	dev := d.cfg.Device
	channelDomain := ""
	if trust := d.cfg.TLS.Trust; trust != nil {
		channelDomain = trust.Verifier.DomainID(trust.Endpoint)
	}
	svc, err := e2ee.New(d.ctx, e2ee.Config{OnStateReset: func(tx ports.WriteTx) error {
		if err := invalidateHashtags(tx, id.Account); err != nil {
			return err
		}
		return d.invalidateLocalMedia(tx, id.Account)
	}, Storage: d.st, Crypto: aesgcm.New(), Key: key, Engine: eng,
		Device:   &e2ee.Device{Account: id.Account, ID: id.Device, PublicKey: dev.PublicKey(), Sign: dev.Sign},
		Recovery: d.e2eeRec, KTKey: d.cfg.E2EE.KTPublicKey, ChannelTrustDomain: channelDomain})
	if err != nil {
		return err
	}
	cl, err := e2eeclient.New(svc, e2eeCaller{d}, id.Account, id.Device)
	if err != nil {
		return err
	}
	d.e2ee, d.e2eeAt = cl, id
	d.openHashtags(id.Account)
	if d.cfg.Media.Enabled {
		d.openLocalMedia()
	}
	return nil
}

// e2eeCaller — вызов действия сервера сессией инстанса (то же соединение, что сетевые действия).
type e2eeCaller struct{ d *Dispatcher }

func (k e2eeCaller) Call(ctx context.Context, action int32, payload []byte) (bool, string, json.RawMessage, error) {
	d := k.d
	if d.sess == nil {
		return false, "", nil, ErrNoEndpoint
	}
	if err := d.ensureReady(ctx); err != nil {
		return false, "", nil, err
	}
	r, err := d.sess.Do(ctx, action, payload)
	if err != nil {
		return false, "", nil, err
	}
	return r.OK, r.Error, r.Data, nil
}

// e2eeCode — код отказа политики для ответа ok:false (ADR-148 §4). Прочие ошибки — сбой вызова.
func e2eeCode(err error) string {
	var se *e2eeclient.ServerError
	switch {
	case errors.Is(err, e2ee.ErrHistoryBackupEmpty):
		return "e2ee_history_empty"
	case errors.Is(err, e2ee.ErrHistoryBackupTooLarge):
		return "e2ee_history_too_large"
	case errors.Is(err, e2ee.ErrApplicationConflict):
		return "idempotency_conflict"
	case errors.Is(err, e2ee.ErrMLSIdentityMismatch), errors.Is(err, ErrE2EEOtherIdentity):
		return "e2ee_other_identity"
	case errors.Is(err, e2ee.ErrDeliveryCapability):
		return "delivery_capability_required"
	case errors.Is(err, e2ee.ErrDeliveryUnverified):
		return "delivery_unverified"
	case errors.As(err, &se):
		return se.Code
	case errors.Is(err, e2ee.ErrAccountUnverified):
		return "e2ee_unverified"
	case errors.Is(err, e2ee.ErrAccountChanged):
		return "e2ee_account_changed"
	case errors.Is(err, e2ee.ErrUnconfirmed):
		return "e2ee_unconfirmed"
	case errors.Is(err, e2ee.ErrIsolated):
		return "e2ee_isolated"
	case errors.Is(err, e2ee.ErrMemberRevoked):
		return "e2ee_member_revoked"
	case errors.Is(err, e2ee.ErrDirectoryBehind):
		return "e2ee_directory_behind"
	case errors.Is(err, e2ee.ErrDirectoryConflict):
		return "e2ee_directory_conflict"
	case errors.Is(err, e2ee.ErrPendingCommit):
		return "e2ee_pending_commit"
	case errors.Is(err, e2ee.ErrNoGroup):
		return "e2ee_no_group"
	case errors.Is(err, e2eeclient.ErrPeerNotInGroup):
		return "e2ee_peer_not_in_group"
	case errors.Is(err, e2eeclient.ErrCodeMismatch):
		return "e2ee_code_mismatch"
	case errors.Is(err, devlog.ErrDevice), errors.Is(err, devlog.ErrTooManyDevs), errors.Is(err, e2eeclient.ErrDeviceUsed):
		// Журнал не принимает устройство: его идентификатор или ключ уже были в этом поколении (отозванное
		// устройство не возвращается) или устройств слишком много. Повтор ничего не изменит.
		return "e2ee_device_rejected"
	}
	return ""
}

type e2eeReq struct {
	Conv     string   `json:"conversation_id"`
	Peers    []string `json:"peers"`
	PhotonID string   `json:"photon_id"`
	Code     string   `json:"code"`
	DeviceID string   `json:"device_id"`
	Key      []byte   `json:"public_key"`
	MsgKey   string   `json:"client_msg_id"`
	Text     string   `json:"text"`
	After    uint64   `json:"after_seq"`
	Pending  string   `json:"pending_id"`
	Replace  bool     `json:"replace"`
	Limit    int      `json:"limit"`
	Archive  bool     `json:"history_backup"`
}

// e2eeAction исполняет код 840–850.
func (d *Dispatcher) e2eeAction(ctx context.Context, action int32, payload []byte) ([]byte, error) {
	if action == actionChannelCreate || action == actionChannelVerify {
		return d.channelAttestationAction(ctx, action, payload)
	}
	var req e2eeReq
	var err error
	if action == actionE2EESend {
		req, err = decodeE2EESend(payload)
	} else {
		err = decodeRequest(payload, &req)
	}
	if err != nil {
		return nil, err
	}
	if d.e2eeKey == nil {
		return nil, ErrE2EEUnavailable
	}
	// Код своей регистрации — из своего ключа, а не со слов сервера (новое устройство, до подтверждения).
	if action == actionE2EEStatus && req.Pending != "" {
		key := d.cfg.Device.PublicKey()
		if req.Key != nil {
			if len(req.Key) != ed25519.PublicKeySize {
				return nil, session.ErrInvalidPayload
			}
			key = req.Key
		}
		return okEnvelope(map[string]any{"enrollment_code": e2eeclient.EnrollmentCode(req.Pending, key)})
	}
	if (action == actionE2EESetup || action == actionE2EERecover) && req.PhotonID != "" && req.DeviceID != "" {
		if err := d.setupIdentity(req.PhotonID, req.DeviceID, false); errors.Is(err, ErrE2EEOtherIdentity) {
			return envelope(session.Response{OK: false, Error: "e2ee_other_identity"})
		} else if err != nil {
			return nil, err
		}
	}
	d.e2eeMu.Lock()
	cl, identity := d.e2ee, d.e2eeAt
	d.e2eeMu.Unlock()
	if cl == nil {
		// Идентичность устройства ещё не задана: сначала E2EE_SETUP с photon_id и device_id.
		return envelope(session.Response{OK: false, Error: "e2ee_not_set_up"})
	}
	need := func(ok bool, what string) error {
		if !ok {
			return fmt.Errorf("%w: %s is required", session.ErrInvalidPayload, what)
		}
		return nil
	}
	var out any = map[string]any{}
	switch action {
	case actionE2EEStatus:
		if req.PhotonID != "" || req.DeviceID != "" {
			if req.PhotonID != identity.Account || req.DeviceID != identity.Device || req.Conv != "" {
				return envelope(session.Response{OK: false, Error: "e2ee_other_identity"})
			}
		}
		out, err = d.e2eeStatus(ctx, cl, identity, req.Conv, req.PhotonID != "")
	case actionE2EESetup:
		var st e2eeclient.SetupState
		st, err = cl.Setup(ctx)
		out = map[string]any{"state": st}
	case actionE2EEApprove:
		// Ключ вносится в журнал, только если из него выводится код, который пользователь сверил на обоих экранах.
		if err = need(req.DeviceID != "" && len(req.Key) == 32 && req.Pending != "" && req.Code != "",
			"device_id, public_key, pending_id and code"); err == nil {
			if e2eeclient.EnrollmentCode(req.Pending, req.Key) != req.Code {
				err = e2eeclient.ErrCodeMismatch
			} else {
				err = cl.Approve(ctx, req.DeviceID, req.Key)
			}
		}
	case actionE2EERevoke:
		if err = need(req.DeviceID != "", "device_id"); err == nil {
			err = cl.Revoke(ctx, req.DeviceID)
		}
	case actionE2EERecover:
		err = d.completeDeviceRecovery(ctx, cl, identity)
		if errors.Is(err, session.ErrEnrollRejected) {
			return enrollResult(nil, err)
		}
	case actionE2EESafetyCode:
		if err = need(req.PhotonID != "", "photon_id"); err == nil {
			var tr e2ee.AccountTrust
			tr, err = cl.Trust(ctx, req.PhotonID)
			out = map[string]any{"code": tr.Code, "generation": tr.Gen, "trusted": tr.Trusted, "verified": tr.Verified,
				"changed": tr.Changed, "blocked": tr.Blocked, "conflict": tr.Conflict, "pending": tr.Pending}
		}
	case actionE2EEVerify:
		if err = need(req.PhotonID != "" && req.Code != "", "photon_id and code"); err == nil {
			err = cl.Verify(ctx, req.PhotonID, req.Code)
		}
	case actionE2EEAccept:
		if err = need(req.PhotonID != "", "photon_id"); err == nil {
			err = cl.AcceptChange(ctx, req.PhotonID)
		}
	case actionE2EEOpen:
		if err = need(req.Conv != "", "conversation_id"); err == nil {
			var st e2eeclient.OpenState
			st, err = cl.Open(ctx, req.Conv, req.Peers)
			out = map[string]any{"state": st}
		}
	case actionE2EESend:
		if err = need(req.Conv != "" && req.MsgKey != "" && req.Text != "", "conversation_id, client_msg_id and text"); err == nil {
			var r e2eeclient.SendResult
			r, err = cl.Send(ctx, req.Conv, req.Peers, req.MsgKey, []byte(req.Text))
			out = r
		}
	case actionE2EESync:
		if err = need(req.Conv != "", "conversation_id"); err == nil {
			if err = cl.Sync(ctx, req.Conv, req.Peers); err == nil {
				out, err = d.e2eeStatus(ctx, cl, identity, req.Conv, false)
			}
		}
	case actionE2EEMessages:
		switch {
		case req.Archive:
			if req.PhotonID == "" || req.PhotonID != identity.Account || req.Conv != "" {
				return envelope(session.Response{OK: false, Error: "e2ee_other_identity"})
			}
			out, err = cl.ExportHistory(ctx)
		default:
			if err = need(req.Conv != "", "conversation_id"); err == nil {
				out, err = e2eeMessages(ctx, cl, req)
			}
		}
	default:
		return nil, fmt.Errorf("%w: %d", session.ErrUnknownAction, action)
	}
	if err != nil {
		if code := e2eeCode(err); code != "" {
			return envelope(session.Response{OK: false, Error: code})
		}
		return nil, err
	}
	return okEnvelope(out)
}

func (d *Dispatcher) e2eeStatus(ctx context.Context, cl *e2eeclient.Client, id e2eeID, conv string, recoveryBinding bool) (any, error) {
	svc := cl.Service()
	st, _, err := svc.Journal(ctx, id.Account)
	if err != nil {
		return nil, err
	}
	dev, active := st.Active(id.Device)
	out := map[string]any{"device": map[string]any{"in_journal": active, "mls_bound": active && len(dev.MLS) > 0,
		"generation": st.Gen, "safety_code": st.SafetyCode()}}
	// Угроза своему аккаунту по журналу прозрачности (ADR-149 §3): equivocation | impersonation | taken; пусто — нет.
	alarm, err := svc.KTAlarm(ctx)
	if err != nil {
		return nil, err
	}
	out["alarm"] = alarm
	// Older servers omit the pin in enrollment status (832). For an existing
	// session, the current device can use the pin in its verified local journal.
	if recoveryBinding && alarm == "" && st.Account == id.Account && active &&
		bytes.Equal(dev.Key, d.cfg.Device.PublicKey()) && len(st.Recovery) == ed25519.PublicKeySize {
		out["recovery_public"] = st.Recovery
	}
	if conv != "" {
		c, err := svc.State(ctx, conv)
		if errors.Is(err, e2ee.ErrNoGroup) {
			out["conversation"] = map[string]any{"group": false}
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		h, err := svc.Health(ctx, conv)
		if err != nil {
			return nil, err
		}
		ep, _ := svc.Epoch(ctx, conv)
		out["conversation"] = map[string]any{"group": true, "epoch": ep, "mls_seq": c.Seq, "confirmed": h.Confirmed,
			"isolated": h.Isolated, "divergent": h.Divergent, "join_seq": c.JoinSeq}
	}
	return out, nil
}

func e2eeMessages(ctx context.Context, cl *e2eeclient.Client, req e2eeReq) (any, error) {
	ms, err := cl.Messages(ctx, req.Conv, req.After, req.Limit)
	if err != nil {
		return nil, err
	}
	type msg struct {
		e2ee.ApplicationView
		Seq      uint64 `json:"mls_seq"`
		PhotonID string `json:"photon_id"`
		DeviceID string `json:"device_id"`
		Own      bool   `json:"own"`
		Key      string `json:"client_msg_id,omitempty"`
	}
	out := make([]msg, 0, len(ms))
	for _, m := range ms {
		a, dv, _ := e2ee.ParseIdentity([]byte(m.Sender))
		out = append(out, msg{Seq: m.Seq, PhotonID: a, DeviceID: dv, ApplicationView: m.View(), Own: m.Own, Key: m.Key})
	}
	return map[string]any{"messages": out}, nil
}

func (d *Dispatcher) invalidateLocalMedia(tx ports.WriteTx, account string) error {
	err := media.InvalidateLocal(tx, account)
	if errors.Is(err, ports.ErrNamespaceNotFound) && !d.cfg.Media.Enabled {
		return nil
	}
	return err
}

// decodeE2EESend rejects metadata that Send cannot preserve, before client or
// storage access. Token iteration also rejects duplicate (including escaped)
// keys, which encoding/json's struct decoder otherwise silently overwrites.
func decodeE2EESend(payload []byte) (e2eeReq, error) {
	var req e2eeReq
	bad := func() (e2eeReq, error) {
		return e2eeReq{}, fmt.Errorf("%w: invalid E2EE Send request", session.ErrInvalidPayload)
	}
	dec := json.NewDecoder(bytes.NewReader(payload))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return bad()
	}
	seen := map[string]bool{}
	for dec.More() {
		tok, err = dec.Token()
		if err != nil {
			return bad()
		}
		key, ok := tok.(string)
		if !ok || seen[key] {
			return bad()
		}
		seen[key] = true
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil || bytes.Equal(raw, []byte("null")) {
			return bad()
		}
		switch key {
		case "conversation_id":
			err = json.Unmarshal(raw, &req.Conv)
		case "client_msg_id":
			err = json.Unmarshal(raw, &req.MsgKey)
		case "text":
			err = json.Unmarshal(raw, &req.Text)
		case "peers":
			var peers []json.RawMessage
			err = json.Unmarshal(raw, &peers)
			if err == nil {
				for _, peer := range peers {
					var p string
					if bytes.Equal(peer, []byte("null")) || json.Unmarshal(peer, &p) != nil || p == "" {
						return bad()
					}
					req.Peers = append(req.Peers, p)
				}
			}
		default:
			return bad()
		}
		if err != nil {
			return bad()
		}
	}
	if tok, err = dec.Token(); err != nil || tok != json.Delim('}') {
		return bad()
	}
	if _, err = dec.Token(); err != io.EOF {
		return bad()
	}
	if req.Conv == "" || req.MsgKey == "" || req.Text == "" {
		return bad()
	}
	return req, nil
}
