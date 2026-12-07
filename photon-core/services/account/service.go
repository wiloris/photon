package account

import (
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// Storage namespaces — см. docs/account-storage-model.md для полного
// обоснования схемы (почему четыре namespace, не два "умных").
const (
	nsAccounts           = "photon.accounts"
	nsAccountsByExternal = "photon.accounts.by_external"
	nsDevices            = "photon.devices"
	nsDevicesByPubKey    = "photon.devices.by_pubkey"
)

// Ошибки services/account. Не ports/errors.go — это сервис, не порт,
// у него собственное пространство ошибок (см. ARCHITECTURE.md,
// раздел 3 — сервисы не являются частью замороженного ports/ контракта).
var (
	ErrAccountNotFound         = errors.New("account: account not found")
	ErrDeviceNotFound          = errors.New("account: device not found")
	ErrDeviceAlreadyRegistered = errors.New("account: device already registered")
	ErrInvalidSignature        = errors.New("account: invalid signature")
	ErrPhotonIDSpaceExhausted  = errors.New("account: photon id space exhausted")
)

const maxPhotonIDGenerationAttempts = 10

// Service — services/account. Не порт: использует существующие
// ports.Storage, ports.Identity, ports.IdentityProvider — новый порт
// под это не заводится (см. ADR-022, "AccountService — сервис ядра,
// не порт").
type Service struct {
	storage  ports.Storage
	identity ports.Identity
	idp      ports.IdentityProvider
}

// New создаёт Service поверх уже существующих Storage/Identity/IdentityProvider.
// Не создаёт namespace самостоятельно — они должны быть подготовлены
// миграцией на этапе конструирования Storage (см. docs/account-storage-model.md,
// ADR-010: "Migrate — единственное место, где namespace появляется").
func New(storage ports.Storage, identity ports.Identity, idp ports.IdentityProvider) *Service {
	return &Service{storage: storage, identity: identity, idp: idp}
}

// LoginOrRegister проверяет providerToken через IdentityProvider и
// возвращает существующий Account (если ExternalIdentity уже привязана)
// или создаёт новый (сценарий 1, docs/account-device-flow.md).
func (s *Service) LoginOrRegister(ctx context.Context, providerToken string) (Account, error) {
	ext, err := s.idp.VerifyIDToken(ctx, providerToken)
	if err != nil {
		return Account{}, fmt.Errorf("account: verify token: %w", err)
	}
	return s.LoginOrRegisterVerified(ctx, ext)
}

// ErrNonceMismatch — claim nonce токена не совпал с ожидаемым (ADR-138): токен выпущен не для этой операции.
var ErrNonceMismatch = errors.New("account: nonce токена не совпадает с операцией")

// VerifyWithNonce проверяет token у IdP и сверяет claim nonce с nonce операции (ADR-138). Пустой nonce —
// ошибка: проверка без привязки к операции здесь недопустима (для неё есть LoginOrRegister).
func (s *Service) VerifyWithNonce(ctx context.Context, providerToken, nonce string) (ports.ExternalIdentity, error) {
	if nonce == "" {
		return ports.ExternalIdentity{}, ErrNonceMismatch
	}
	ext, err := s.idp.VerifyIDToken(ctx, providerToken)
	if err != nil {
		return ports.ExternalIdentity{}, fmt.Errorf("account: verify token: %w", err)
	}
	if subtle.ConstantTimeCompare([]byte(ext.Nonce), []byte(nonce)) != 1 {
		return ports.ExternalIdentity{}, ErrNonceMismatch
	}
	return ext, nil
}

// LoginOrRegisterVerified — LoginOrRegister для личности, уже проверенной VerifyWithNonce.
func (s *Service) LoginOrRegisterVerified(ctx context.Context, ext ports.ExternalIdentity) (Account, error) {
	acc, _, err := s.LoginOrRegisterVerifiedWith(ctx, ext, nil)
	return acc, err
}

// LoginOrRegisterVerifiedWith initializes extra data in the registration
// transaction. initialize is called only on the new-account branch and must
// be safe to retry with the transaction.
func (s *Service) LoginOrRegisterVerifiedWith(ctx context.Context, ext ports.ExternalIdentity, initialize func(ports.WriteTx, Account) error) (Account, bool, error) {
	if ext.Provider == "" || ext.Subject == "" {
		return Account{}, false, fmt.Errorf("account: verify token: %w", ports.ErrTokenInvalid)
	}
	var result Account
	var created bool
	err := s.storage.Update(ctx, func(tx ports.WriteTx) error {
		created = false
		extKey := externalKey(ext.Provider, ext.Subject)

		// Уже привязан к существующему Account?
		if idBytes, getErr := tx.Get(nsAccountsByExternal, extKey); getErr == nil {
			acc, loadErr := GetAccountIn(tx, PhotonID(idBytes))
			if loadErr != nil {
				return loadErr
			}
			result = acc
			return nil
		} else if !errors.Is(getErr, ports.ErrNotFound) {
			return getErr
		}

		// Новый Account — генерируем PhotonID с проверкой на коллизию.
		var id PhotonID
		for attempt := 0; ; attempt++ {
			if attempt >= maxPhotonIDGenerationAttempts {
				return ErrPhotonIDSpaceExhausted
			}
			candidate, genErr := generatePhotonID()
			if genErr != nil {
				return genErr
			}
			_, getErr := tx.Get(nsAccounts, []byte(candidate))
			if errors.Is(getErr, ports.ErrNotFound) {
				id = candidate
				break
			}
			if getErr != nil {
				return getErr
			}
			// getErr == nil: candidate занят, пробуем снова.
		}

		acc := Account{AwaitingFirstDevice: true,
			PhotonID:  id,
			Provider:  ext.Provider,
			Subject:   ext.Subject,
			Email:     ext.Email,
			CreatedAt: time.Now().UTC(),
		}
		accBytes, marshalErr := json.Marshal(acc)
		if marshalErr != nil {
			return marshalErr
		}
		if putErr := tx.Put(nsAccounts, []byte(id), accBytes); putErr != nil {
			return putErr
		}
		if putErr := tx.Put(nsAccountsByExternal, extKey, []byte(id)); putErr != nil {
			return putErr
		}
		if initialize != nil {
			if err := initialize(tx, acc); err != nil {
				return err
			}
		}

		result = acc
		created = true
		return nil
	})
	if err != nil {
		return Account{}, false, err
	}
	return result, created, nil
}

// LookupExternal resolves a verified login method without creating or changing an account.
func (s *Service) LookupExternal(ctx context.Context, ext ports.ExternalIdentity) (PhotonID, error) {
	if ext.Provider == "" || ext.Subject == "" {
		return "", ports.ErrTokenInvalid
	}
	var id PhotonID
	err := s.storage.View(ctx, func(tx ports.ReadTx) error {
		raw, err := tx.Get(nsAccountsByExternal, externalKey(ext.Provider, ext.Subject))
		if errors.Is(err, ports.ErrNotFound) {
			return ErrAccountNotFound
		}
		if err == nil {
			id = PhotonID(raw)
		}
		return err
	})
	return id, err
}

// RequireExternal checks the canonical method index inside the caller's enrollment transaction.
func RequireExternal(tx ports.ReadTx, pid PhotonID, provider, subject string) error {
	owner, err := tx.Get(nsAccountsByExternal, externalKey(provider, subject))
	if errors.Is(err, ports.ErrNotFound) || (err == nil && PhotonID(owner) != pid) {
		return ErrMethodMismatch
	}
	return err
}

// GetAccount reads a canonical record without creating an identity.
func (s *Service) GetAccount(ctx context.Context, id PhotonID) (a Account, err error) {
	err = s.storage.View(ctx, func(tx ports.ReadTx) error {
		var err error
		a, err = GetAccountIn(tx, id)
		return err
	})
	return
}

// MatchesExternal checks whether a verified identity belongs to this account.
func (s *Service) MatchesExternal(ctx context.Context, id PhotonID, ext ports.ExternalIdentity) (bool, error) {
	owner, err := s.LookupExternal(ctx, ext)
	if errors.Is(err, ErrAccountNotFound) {
		return false, nil
	}
	return owner == id, err
}

// RegisterDevice привязывает новое устройство (publicKey) к аккаунту
// photonID (сценарии 1 и 3, docs/account-device-flow.md — одна и та же
// операция: "первое устройство" и "ещё одно устройство" не различаются
// на уровне Service, только на уровне вызывающего UI-потока).
func (s *Service) RegisterDevice(ctx context.Context, photonID PhotonID, publicKey ports.PublicKey, name string) (Device, error) {
	return s.registerWith(ctx, photonID, publicKey, name, false, nil)
}

// registerWith — регистрация; pre выполняется в той же транзакции до записи (условие или подготовка).
func (s *Service) registerWith(ctx context.Context, photonID PhotonID, publicKey ports.PublicKey, name string, recovered bool, pre func(ports.WriteTx) error) (Device, error) {
	deviceID, err := generateDeviceID()
	if err != nil {
		return Device{}, err
	}

	dev := Device{Recovered: recovered,
		DeviceID:  deviceID,
		PhotonID:  photonID,
		PublicKey: publicKey,
		Name:      name,
		CreatedAt: time.Now().UTC(),
		LastSeen:  time.Now().UTC(),
	}

	err = s.storage.Update(ctx, func(tx ports.WriteTx) error {
		if err := requireAccount(tx, dev.PhotonID); err != nil {
			return err
		}
		if pre != nil {
			if err := pre(tx); err != nil {
				return err
			}
		}
		return putDevice(tx, dev)
	})
	if err != nil {
		return Device{}, err
	}
	return dev, nil
}

func requireAccount(tx ports.ReadTx, pid PhotonID) error {
	if _, err := tx.Get(nsAccounts, []byte(pid)); err != nil {
		if errors.Is(err, ports.ErrNotFound) {
			return ErrAccountNotFound
		}
		return err
	}
	return nil
}

func putDevice(tx ports.WriteTx, dev Device) error {
	pubHex := hexKey(dev.PublicKey)
	if _, err := tx.Get(nsDevicesByPubKey, pubHex); err == nil {
		return ErrDeviceAlreadyRegistered
	} else if !errors.Is(err, ports.ErrNotFound) {
		return err
	}
	raw, err := json.Marshal(dev)
	if err != nil {
		return err
	}
	if err := tx.Put(nsDevices, deviceKey(dev.PhotonID, dev.PublicKey), raw); err != nil {
		return err
	}
	return tx.Put(nsDevicesByPubKey, pubHex, []byte(dev.PhotonID))
}

// CompleteRecoveryIn uses the caller's transaction, which must also publish
// the verified device journal and KeyPackage. archive preserves full records.
func CompleteRecoveryIn(tx ports.WriteTx, dev Device, archive func(Device) error) error {
	if err := requireAccount(tx, dev.PhotonID); err != nil {
		return err
	}
	if _, err := tx.Get(nsDevicesByPubKey, hexKey(dev.PublicKey)); err == nil {
		return ErrDeviceAlreadyRegistered
	} else if !errors.Is(err, ports.ErrNotFound) {
		return err
	}
	var old []Device
	if err := tx.ForEachPrefix(nsDevices, append([]byte(dev.PhotonID), '|'), func(_, raw []byte) error {
		var device Device
		if err := json.Unmarshal(raw, &device); err != nil {
			return err
		}
		old = append(old, device)
		return nil
	}); err != nil {
		return err
	}
	for _, previous := range old {
		if err := archive(previous); err != nil {
			return err
		}
		if err := tx.Delete(nsDevicesByPubKey, hexKey(previous.PublicKey)); err != nil {
			return err
		}
		if err := tx.Delete(nsDevices, deviceKey(dev.PhotonID, previous.PublicKey)); err != nil {
			return err
		}
	}
	return putDevice(tx, dev)
}

// ErrAccountHasDevices — у аккаунта уже есть устройства: новое регистрируется только подтверждением с
// существующего (ADR-136 п. 4).
var ErrAccountHasDevices = errors.New("account: у аккаунта есть устройства — нужно подтверждение")

// RegisterFirstDevice — RegisterDevice, только если у аккаунта нет ни одного устройства; проверка и запись — одна
// транзакция (ADR-136 п. 4): два одновременных «первых» входа не регистрируют оба ключа без подтверждения.
func (s *Service) RegisterFirstDevice(ctx context.Context, photonID PhotonID, publicKey ports.PublicKey, name string) (Device, error) {
	return s.RegisterFirstDeviceWith(ctx, photonID, publicKey, name, nil, nil)
}

// RegisterFirstDeviceWith pins the recovery public key once, with the first device.
// Accounts predating the marker retain their devices and require recovery if the registry is empty.
func (s *Service) RegisterFirstDeviceWith(ctx context.Context, photonID PhotonID, publicKey ports.PublicKey, name string, recoveryPublic []byte, guard func(ports.WriteTx) error) (Device, error) {
	return s.registerWith(ctx, photonID, publicKey, name, false, func(tx ports.WriteTx) error {
		has := false
		err := tx.ForEachPrefix(nsDevices, append([]byte(photonID), '|'), func(_, _ []byte) error {
			has = true
			return errStopIteration
		})
		if err != nil && !errors.Is(err, errStopIteration) {
			return err
		}
		if has {
			return ErrAccountHasDevices
		}
		acc, err := GetAccountIn(tx, photonID)
		if err != nil {
			return err
		}
		if !acc.AwaitingFirstDevice {
			return ErrAccountHasDevices
		}
		if guard != nil {
			if err := guard(tx); err != nil {
				return err
			}
		}
		acc.AwaitingFirstDevice = false
		acc.RecoveryPublic = recoveryPublic
		raw, err := json.Marshal(acc)
		if err != nil {
			return err
		}
		return tx.Put(nsAccounts, []byte(photonID), raw)
	})
}

// ReplaceDevices — восстановление при потере всех устройств (ADR-136 п. 5): все устройства аккаунта удаляются
// и регистрируется publicKey — одной транзакцией. Возвращает новое устройство и удалённые.
func (s *Service) ReplaceDevices(ctx context.Context, photonID PhotonID, publicKey ports.PublicKey, name string) (Device, []Device, error) {
	return s.ReplaceDevicesWith(ctx, photonID, publicKey, name, nil)
}

// ReplaceDevicesWith — ReplaceDevices, в той же транзакции после удаления — after (вызывающий пишет события
// отзыва удалённых и прочее, что обязано быть атомарным с заменой реестра; D-3). Ошибка after откатывает всё.
func (s *Service) ReplaceDevicesWith(ctx context.Context, photonID PhotonID, publicKey ports.PublicKey, name string,
	after func(tx ports.WriteTx, removed []Device) error) (Device, []Device, error) {
	var removed []Device
	dev, err := s.registerWith(ctx, photonID, publicKey, name, true, func(tx ports.WriteTx) error {
		removed = nil // fn повторяема (хранилище может повторить транзакцию)
		var keys [][]byte
		err := tx.ForEachPrefix(nsDevices, append([]byte(photonID), '|'), func(k, v []byte) error {
			var d Device
			if err := json.Unmarshal(v, &d); err != nil {
				return err
			}
			removed = append(removed, d)
			keys = append(keys, append([]byte(nil), k...))
			return nil
		})
		if err != nil {
			return err
		}
		for i, k := range keys {
			if err := tx.Delete(nsDevicesByPubKey, hexKey(removed[i].PublicKey)); err != nil {
				return err
			}
			if err := tx.Delete(nsDevices, k); err != nil {
				return err
			}
		}
		if after != nil {
			return after(tx, removed)
		}
		return nil
	})
	if err != nil {
		return Device{}, nil, err
	}
	return dev, removed, nil
}

var errStopIteration = errors.New("account: stop")

// ErrApproverNotRegistered — подтверждающее устройство не зарегистрировано за аккаунтом (отозвано, удалено
// восстановлением или чужое) в момент регистрации.
var ErrApproverNotRegistered = errors.New("account: подтверждающее устройство не зарегистрировано")

// RegisterDeviceApproved — регистрация, подтверждённая существующим устройством (ADR-136 п. 4). В той же
// транзакции: подтверждающее (approver, approverDeviceID) всё ещё зарегистрировано за photonID, и consume
// (поглощение ожидающей регистрации вызывающим) выполнено. Проверка вне транзакции оставляла окно, в котором
// отозванное или удалённое восстановлением устройство успевало зарегистрировать новое — и оно переживало отзыв.
func (s *Service) RegisterDeviceApproved(ctx context.Context, photonID PhotonID, publicKey ports.PublicKey, name string,
	approver ports.PublicKey, approverDeviceID string, consume func(tx ports.WriteTx) error) (Device, error) {
	return s.registerWith(ctx, photonID, publicKey, name, false, func(tx ports.WriteTx) error {
		idBytes, err := tx.Get(nsDevicesByPubKey, hexKey(approver))
		if errors.Is(err, ports.ErrNotFound) {
			return ErrApproverNotRegistered
		}
		if err != nil {
			return err
		}
		if PhotonID(idBytes) != photonID {
			return ErrApproverNotRegistered
		}
		raw, err := tx.Get(nsDevices, deviceKey(photonID, approver))
		if errors.Is(err, ports.ErrNotFound) {
			return ErrApproverNotRegistered
		}
		if err != nil {
			return err
		}
		var d Device
		if err := json.Unmarshal(raw, &d); err != nil {
			return err
		}
		if d.DeviceID != approverDeviceID {
			return ErrApproverNotRegistered
		}
		if consume != nil {
			return consume(tx)
		}
		return nil
	})
}

// RevokeDevice удаляет устройство из реестра (сценарий 4,
// docs/account-device-flow.md). Атомарно из обоих namespace — см.
// docs/account-storage-model.md, "Отзыв устройства", про риск
// рассинхрона при неатомарном удалении.
func (s *Service) RevokeDevice(ctx context.Context, publicKey ports.PublicKey) error {
	return s.RevokeDeviceWith(ctx, publicKey, nil)
}

// RevokeDeviceWith — RevokeDevice, в той же транзакции после удаления — after с удалённой записью (событие
// отзыва атомарно с отзывом; D-3). Ошибка after откатывает отзыв.
func (s *Service) RevokeDeviceWith(ctx context.Context, publicKey ports.PublicKey, after func(tx ports.WriteTx, d Device) error) error {
	return s.storage.Update(ctx, func(tx ports.WriteTx) error {
		pubHex := hexKey(publicKey)
		idBytes, getErr := tx.Get(nsDevicesByPubKey, pubHex)
		if errors.Is(getErr, ports.ErrNotFound) {
			return ErrDeviceNotFound
		}
		if getErr != nil {
			return getErr
		}
		photonID := PhotonID(idBytes)
		var dev Device
		if raw, gerr := tx.Get(nsDevices, deviceKey(photonID, publicKey)); gerr == nil {
			if uerr := json.Unmarshal(raw, &dev); uerr != nil {
				return uerr
			}
		} else if !errors.Is(gerr, ports.ErrNotFound) {
			return gerr
		}

		if delErr := tx.Delete(nsDevicesByPubKey, pubHex); delErr != nil {
			return delErr
		}
		if delErr := tx.Delete(nsDevices, deviceKey(photonID, publicKey)); delErr != nil {
			return delErr
		}
		if after != nil {
			if dev.PhotonID == "" {
				dev.PhotonID, dev.PublicKey = photonID, publicKey
			}
			return after(tx, dev)
		}
		return nil
	})
}

// LookupDevice — устройство с publicKey, если оно зарегистрировано и не отозвано (ADR-136 п. 8): перепроверка
// перед действием и на подписке без подписи и без записи (AuthenticateDevice пишет LastSeen). Только чтение.
func (s *Service) LookupDevice(ctx context.Context, publicKey ports.PublicKey) (Device, error) {
	var dev Device
	err := s.storage.View(ctx, func(tx ports.ReadTx) error {
		var err error
		dev, err = LookupDeviceIn(tx, publicKey)
		return err
	})
	if err != nil {
		return Device{}, err
	}
	return dev, nil
}

// LookupDeviceIn checks the registered binding in the caller's transaction.
func LookupDeviceIn(tx ports.ReadTx, publicKey ports.PublicKey) (Device, error) {
	id, err := tx.Get(nsDevicesByPubKey, hexKey(publicKey))
	if errors.Is(err, ports.ErrNotFound) {
		return Device{}, ErrDeviceNotFound
	}
	if err != nil {
		return Device{}, err
	}
	raw, err := tx.Get(nsDevices, deviceKey(PhotonID(id), publicKey))
	if errors.Is(err, ports.ErrNotFound) {
		return Device{}, ErrDeviceNotFound
	}
	if err != nil {
		return Device{}, err
	}
	var dev Device
	err = json.Unmarshal(raw, &dev)
	return dev, err
}

// AccountExists — существует ли аккаунт photonID (реестр Photon Server: 905 к неизвестному PhotonID).
func (s *Service) AccountExists(ctx context.Context, photonID PhotonID) (bool, error) {
	found := false
	err := s.storage.View(ctx, func(tx ports.ReadTx) error {
		_, err := tx.Get(nsAccounts, []byte(photonID))
		if errors.Is(err, ports.ErrNotFound) {
			return nil
		}
		found = err == nil
		return err
	})
	return found, err
}

// Namespaces — namespace сервиса: их создаёт миграция хранилища, которому сервис передаётся (ADR-010).
func Namespaces() []string {
	return []string{nsAccounts, nsAccountsByExternal, nsDevices, nsDevicesByPubKey}
}

// ForEachID lists account identifiers in the caller's storage transaction.
func ForEachID(tx ports.ReadTx, fn func(PhotonID) error) error {
	return tx.ForEach(nsAccounts, func(key, _ []byte) error { return fn(PhotonID(key)) })
}

// ListDevices возвращает все устройства аккаунта photonID (Device List
// API, ROADMAP.md Phase 3.5).
func (s *Service) ListDevices(ctx context.Context, photonID PhotonID) ([]Device, error) {
	var devices []Device
	err := s.storage.View(ctx, func(tx ports.ReadTx) error {
		var err error
		devices, err = ListDevicesIn(tx, photonID)
		return err
	})
	return devices, err
}

// ListDevicesIn reads active registry rows in the caller's transaction.
func ListDevicesIn(tx ports.ReadTx, photonID PhotonID) ([]Device, error) {
	var devices []Device
	prefix := append([]byte(photonID), '|')
	err := tx.ForEachPrefix(nsDevices, prefix, func(_, value []byte) error {
		var dev Device
		if err := json.Unmarshal(value, &dev); err != nil {
			return err
		}
		devices = append(devices, dev)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return devices, nil
}

// deviceAuthDomain — доменный литерал аутентификации устройства (ADR-037).
//
// Литерал САМ является границей версии схемы: менять правило кодирования —
// значит менять литерал (`photon-device-auth2:` и подобное). Отдельного поля
// версии нет намеренно, оно дублировало бы литерал.
const deviceAuthDomain = "photon-device-auth:"

// deviceAuthInput — то, что на самом деле подписывается при аутентификации
// устройства (ADR-037):
//
//	device_auth_input = "photon-device-auth:" ‖ challenge
//
// Без домена подпись, полученная плагином через `identity.sign` (право из
// каталога SDK), годилась бы как аутентификация устройства — достаточно, чтобы
// challenge совпал с подписанными данными. Вторая половина решения —
// `plugin-sign` в photon-plugin-runtime/coreops — уже реализована; домен
// только с одной стороны дыру не закрывает.
//
// Длина перед challenge не нужна ЗДЕСЬ и сейчас: за литералом одно поле
// переменной длины, последнему полю граница не требуется. Это свойство
// текущей формы, а не принцип: если в challenge появится структура из
// нескольких полей, границы придётся кодировать явно — иначе разбор молча
// станет неоднозначным (ADR-037).
//
// Не экспортируется: домен применяется внутри сервиса, вызывающих снаружи
// нет. Клиент (Phase 16) живёт в другом процессе и реализует формат по
// спецификации docs/account-device-flow.md, а не импортом Go-функции.
func deviceAuthInput(challenge []byte) []byte {
	input := make([]byte, 0, len(deviceAuthDomain)+len(challenge))
	input = append(input, deviceAuthDomain...)
	input = append(input, challenge...)
	return input
}

// AuthenticateDevice — Transport Authentication (сценарий 2,
// docs/account-device-flow.md): проверяет, что publicKey
// зарегистрирован и не отозван, и что signature — корректная подпись
// ДОМЕННОГО ПРЕДСТАВЛЕНИЯ challenge этим ключом (ADR-037; см. также
// ADR-021: challenge-response, не сертификаты). Обновляет LastSeen при
// успехе.
//
// Подпись под сырым challenge отвергается. Это ломающее изменение для
// устройств, зарегистрированных до ADR-037, и миграция не нужна: подписи не
// хранятся, а клиентов, подписывающих challenge, ещё не существует —
// обоснование в ADR-037.
func (s *Service) AuthenticateDevice(ctx context.Context, publicKey ports.PublicKey, challenge, signature []byte) (Device, error) {
	ok, err := s.identity.Verify(ctx, publicKey, deviceAuthInput(challenge), ports.Signature(signature))
	if err != nil {
		return Device{}, fmt.Errorf("account: verify signature: %w", err)
	}
	if !ok {
		return Device{}, ErrInvalidSignature
	}

	var dev Device
	err = s.storage.Update(ctx, func(tx ports.WriteTx) error {
		pubHex := hexKey(publicKey)
		idBytes, getErr := tx.Get(nsDevicesByPubKey, pubHex)
		if errors.Is(getErr, ports.ErrNotFound) {
			return ErrDeviceNotFound
		}
		if getErr != nil {
			return getErr
		}
		photonID := PhotonID(idBytes)

		key := deviceKey(photonID, publicKey)
		devBytes, getErr := tx.Get(nsDevices, key)
		if getErr != nil {
			return getErr
		}
		if unmarshalErr := json.Unmarshal(devBytes, &dev); unmarshalErr != nil {
			return unmarshalErr
		}

		dev.LastSeen = time.Now().UTC()
		updated, marshalErr := json.Marshal(dev)
		if marshalErr != nil {
			return marshalErr
		}
		return tx.Put(nsDevices, key, updated)
	})
	if err != nil {
		return Device{}, err
	}
	return dev, nil
}

// GetAccountIn reads the canonical account in the caller’s transaction.
func GetAccountIn(tx ports.ReadTx, id PhotonID) (Account, error) {
	b, err := tx.Get(nsAccounts, []byte(id))
	if err != nil {
		return Account{}, err
	}
	var acc Account
	if err := json.Unmarshal(b, &acc); err != nil {
		return Account{}, err
	}
	return acc, nil
}

func externalKey(provider, subject string) []byte {
	return []byte(provider + "|" + subject)
}

func deviceKey(id PhotonID, publicKey ports.PublicKey) []byte {
	return append([]byte(string(id)+"|"), hexKey(publicKey)...)
}

func hexKey(publicKey ports.PublicKey) []byte {
	return []byte(hex.EncodeToString(publicKey))
}
