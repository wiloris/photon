package enrollment

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Коды локальных действий Core и действий Photon Server (photon-core/protobuf/photon.proto).
const (
	actionEnroll          int32 = 830
	actionEnrollChallenge int32 = 831
	actionEnrollStatus    int32 = 832
	actionGetMe           int32 = 200
	ActionDeviceList      int32 = 1200
	ActionDeviceApprove   int32 = 1201
	ActionDeviceReject    int32 = 1202
	ActionDeviceRevoke    int32 = 1203
)

// Caller — инстанс Core: вызов действия с конвертом {ok,data,error}. Отмена ctx обязана прерывать вызов, в том
// числе сеть (dispatcher.Dispatcher.SendActionContext; обёртка C ABI — Photon_SendAction с отменой по
// Photon_Destroy). Ошибка — вызов не состоялся или исход неизвестен; ok:false — вердикт сервера.
type Caller interface {
	SendActionContext(ctx context.Context, action int32, payload []byte) ([]byte, error)
}

// IDTokenSource — платформенный вход у IdP (Credential Manager, браузер, системный аккаунт). Обязан запросить
// id_token ровно с этим nonce (ADR-138): токен без него сервер отвергнет.
type IDTokenSource interface {
	IDToken(ctx context.Context, nonce string) (string, error)
}

// Status — состояние регистрации ключа инстанса на сервере (enroll_status, ADR-139).
type Status struct {
	Status    string    `json:"status"` // enrolled | pending | none
	PhotonID  string    `json:"photon_id,omitempty"`
	DeviceID  string    `json:"device_id,omitempty"`
	PendingID string    `json:"pending_id,omitempty"`
	Code      string    `json:"code,omitempty"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
	// Revoked — сколько прежних устройств отозвало восстановление (только ответ 830 recover).
	Revoked int `json:"revoked,omitempty"`
}

const (
	StatusEnrolled   = "enrolled"
	StatusRecovering = "recovering"
	StatusPending    = "pending"
	StatusNone       = "none"
)

var (
	// ErrNonceMismatch — платформа вернула id_token не с тем nonce (или без exp в будущем): токен не отправляется.
	ErrNonceMismatch = errors.New("enrollment: id_token выпущен не для этой операции (nonce или срок)")
	// ErrNotCommitted — исход 830 был неизвестен, и сервер подтвердил: регистрация не зафиксирована. Повтор
	// безопасен, но требует нового challenge и нового входа у IdP — его решает вызывающий, не этот пакет.
	ErrNotCommitted = errors.New("enrollment: регистрация не зафиксирована сервером — повтор требует нового входа")
	// ErrOutcomeUnknown — исход 830 неизвестен, и проверить его не удалось (сеть). Ничего не повторять до
	// успешного Status: регистрация могла быть зафиксирована.
	ErrOutcomeUnknown = errors.New("enrollment: исход регистрации неизвестен — проверьте Status до повтора")
	// ErrStateNotSaved — локальный кэш состояния не записан; результат операции при этом действителен.
	ErrStateNotSaved = errors.New("enrollment: состояние регистрации не сохранено локально")
	// ErrPendingGone — ожидающая регистрация отклонена или истекла.
	ErrPendingGone = errors.New("enrollment: ожидающая регистрация отклонена или истекла")
)

// Rejected — отказ сервера (вердикт ok:false) с его кодом: challenge_invalid, token_used, invalid_id_token, …
type Rejected struct{ Code string }

func (r *Rejected) Error() string { return "enrollment: сервер отверг: " + r.Code }

// Enroller — жизненный цикл регистрации ключа одного инстанса. Операции одного Enroller сериализуются: два
// параллельных Recover одного клиента не выполняют двух восстановлений.
type Enroller struct {
	C     Caller
	IDP   IDTokenSource
	State StateStore // nil — состояние не сохраняется
	Name  string     // имя устройства для регистрации

	mu sync.Mutex
}

type envelope struct {
	OK    bool            `json:"ok"`
	Error string          `json:"error"`
	Data  json.RawMessage `json:"data"`
}

func (e *Enroller) call(ctx context.Context, action int32, payload any) (json.RawMessage, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	raw, err := e.C.SendActionContext(ctx, action, b)
	if err != nil {
		return nil, err
	}
	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("enrollment: ответ %d: %w", action, err)
	}
	if !env.OK {
		return nil, &Rejected{Code: env.Error}
	}
	return env.Data, nil
}

// Status — состояние регистрации на сервере (832); сохраняется в State.
//
// Кэш: источник истины — сервер, State — локальная копия для экрана и разбора после перезапуска. Если копию
// записать не удалось, возвращается и состояние сервера, и ошибка, удовлетворяющая errors.Is(err,
// ErrStateNotSaved): результат действителен, а приложение решает, сообщать ли о сбое диска. Операция при этом не
// повторяется и не откатывается — повтор регистрации ради кэша израсходовал бы вход у IdP.
func (e *Enroller) Status(ctx context.Context) (Status, error) {
	data, err := e.call(ctx, actionEnrollStatus, map[string]any{})
	if err != nil {
		return Status{}, err
	}
	st, err := parseStatus(data)
	if err != nil {
		return Status{}, err
	}
	return st, e.save(st)
}

// parseStatus — ответ 832/830 с проверкой: статус только из известных значений, у enrolled есть device_id, у
// pending — pending_id и code.
func parseStatus(data []byte) (Status, error) {
	var st Status
	if err := json.Unmarshal(data, &st); err != nil {
		return Status{}, fmt.Errorf("enrollment: состояние: %w", err)
	}
	switch {
	case st.Status == StatusEnrolled && st.DeviceID != "":
	case st.Status == StatusRecovering && st.DeviceID != "" && st.PhotonID != "":
	case st.Status == StatusPending && st.PendingID != "" && st.Code != "":
	case st.Status == StatusNone:
	default:
		return Status{}, fmt.Errorf("enrollment: неожиданное состояние сервера %q", st.Status)
	}
	return st, nil
}

func (e *Enroller) save(st Status) error {
	if e.State == nil {
		return nil
	}
	if err := e.State.Save(st); err != nil {
		return fmt.Errorf("%w: %v", ErrStateNotSaved, err)
	}
	return nil
}

// Enroll — регистрация ключа: уже зарегистрирован или ожидает — возвращается состояние без нового входа у IdP;
// иначе challenge (831) → вход у IdP с nonce → 830. Результат — enrolled (первое устройство аккаунта) или pending
// (подтверждается с существующего устройства, AwaitApproval).
func (e *Enroller) Enroll(ctx context.Context) (Status, error) {
	return e.run(ctx, false)
}

// Recover — восстановление при потере всех устройств: все прежние устройства аккаунта отзываются. Если ключ уже
// зарегистрирован — восстановление не выполняется (повтор после неопределённого исхода не отзывает устройства,
// добавленные с тех пор).
func (e *Enroller) Recover(ctx context.Context) (Status, error) {
	return e.run(ctx, true)
}

func (e *Enroller) run(ctx context.Context, recover bool) (Status, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	st, err := e.Status(ctx)
	saveErr := err
	if err != nil && !errors.Is(err, ErrStateNotSaved) {
		return Status{}, err
	}
	switch st.Status {
	case StatusEnrolled, StatusRecovering:
		return st, saveErr
	case StatusPending:
		if !recover {
			return st, saveErr
		}
	}
	var ch struct {
		Challenge        string `json:"challenge"`
		Nonce            string `json:"nonce"`
		RecoveryProof    string `json:"recovery_proof"`
		RecoveryFinalize string `json:"recovery_finalize"`
	}
	options := map[string]bool{"recover": recover}
	if recover {
		options["protected_recovery"] = true
	}
	data, err := e.call(ctx, actionEnrollChallenge, options)
	if err != nil {
		return Status{}, err
	}
	if err := json.Unmarshal(data, &ch); err != nil || ch.Challenge == "" || ch.Nonce == "" {
		return Status{}, fmt.Errorf("enrollment: ответ 831: %v", err)
	}
	if recover && ch.RecoveryFinalize != "1" {
		return Status{}, &Rejected{Code: "recovery_unavailable"}
	}
	if recover && ch.RecoveryProof != "1" {
		return Status{}, &Rejected{Code: "recovery_proof_required"}
	}
	tok, err := e.IDP.IDToken(ctx, ch.Nonce)
	if err != nil {
		return Status{}, fmt.Errorf("enrollment: вход у IdP: %w", err)
	}
	if err := checkToken(tok, ch.Nonce, time.Now()); err != nil {
		return Status{}, err
	}
	request := map[string]any{"id_token": tok, "name": e.Name, "recover": recover, "challenge": ch.Challenge}
	if recover {
		request["protected_recovery"] = true
	}
	data, err = e.call(ctx, actionEnroll, request)
	var rej *Rejected
	if errors.As(err, &rej) {
		return Status{}, err
	}
	if err != nil {
		// Исход неизвестен (обрыв после отправки, отмена): не повторять вслепую — спросить сервер. Проверка — под
		// отдельным коротким контекстом: отменённый ctx вызывающего не должен оставить исход неизвестным, если
		// сервер доступен.
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), statusCheckTimeout)
		defer cancel()
		st, serr := e.Status(sctx)
		if serr != nil && !errors.Is(serr, ErrStateNotSaved) {
			return Status{}, fmt.Errorf("%w: %v; проверка: %v", ErrOutcomeUnknown, err, serr)
		}
		if st.Status == StatusNone {
			return st, fmt.Errorf("%w: %v", ErrNotCommitted, err)
		}
		return st, serr
	}
	out, err := parseStatus(data)
	if err != nil {
		return Status{}, err
	}
	return out, e.save(out)
}

// statusCheckTimeout — предел проверки исхода после неизвестного результата 830.
const statusCheckTimeout = 15 * time.Second

// ErrBadInterval — интервал опроса не положителен.
var ErrBadInterval = errors.New("enrollment: интервал опроса должен быть положительным")

// AwaitApproval — ждать подтверждения ожидающей регистрации (опрос 832 раз в every) до enrolled или исчезновения.
func (e *Enroller) AwaitApproval(ctx context.Context, every time.Duration) (Status, error) {
	if every <= 0 {
		return Status{}, ErrBadInterval
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		st, err := e.Status(ctx)
		if err != nil && !errors.Is(err, ErrStateNotSaved) {
			return Status{}, err
		}
		switch st.Status {
		case StatusEnrolled:
			return st, err
		case StatusNone:
			return st, ErrPendingGone
		}
		select {
		case <-ctx.Done():
			return st, ctx.Err()
		case <-t.C:
		}
	}
}

// checkToken — до отправки: claim nonce токена равен nonce операции, exp — в будущем. Подпись не проверяется —
// это дело сервера (строгий адаптер, ADR-138); проверка здесь ловит платформу, вернувшую не тот токен, раньше,
// чем он израсходует challenge.
func checkToken(tok, nonce string, now time.Time) error {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return fmt.Errorf("%w: не JWT", ErrNonceMismatch)
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return fmt.Errorf("%w: payload", ErrNonceMismatch)
	}
	var c struct {
		Nonce string `json:"nonce"`
		Exp   int64  `json:"exp"`
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		return fmt.Errorf("%w: payload", ErrNonceMismatch)
	}
	if c.Nonce != nonce || c.Exp == 0 || !time.Unix(c.Exp, 0).After(now) {
		return ErrNonceMismatch
	}
	return nil
}
