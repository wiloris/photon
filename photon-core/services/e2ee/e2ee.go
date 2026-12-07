// Package e2ee — сквозное шифрование разговоров Photon поверх MLS (RFC 9420).
//
// Пакет не реализует MLS и не зависит от его библиотеки. MLS выполняет движок
// (Engine) — сейчас это модуль photon-core/e2ee-mlsgo на github.com/thomas-vilte/mls-go.
// Здесь — то, что MLS не решает за Photon:
//
//   - группа на разговор;
//   - строгий порядок применения по серверному seq разговора: сообщение seq N
//     применяется только после N-1, повтор (seq ≤ применённого) не применяется
//     второй раз, пропуск (seq > применённого+1) не применяется вовсе;
//   - атомарность: состояние MLS и применённый seq попадают в хранилище одной
//     транзакцией, иначе не попадает ни то, ни другое;
//   - свой Commit — отложенная операция до решения по потоку: применяется,
//     если пришёл на своё место первым применимым в эпохе, иначе снимается
//     (ADR-146 §4); победителя эпохи выбирает клиент, не сервер;
//   - шифрование состояния MLS в хранилище (ports.Crypto).
//
// Секреты MLS живут только внутри движка и в зашифрованных значениях
// хранилища. Типы пакета не печатают содержимое через fmt, ошибки — коды без
// данных.
package e2ee

import (
	"context"
	"errors"
)

// Namespace — namespace ports.Storage, в котором живёт E2EE. Создаётся миграцией
// вызывающего (как photon.localfeed): порт не создаёт namespace неявно.
const Namespace = "photon.e2ee"

// Ошибки. Тексты фиксированы и не содержат данных сообщений, ключей и состояния.
var (
	// ErrNotFound — ключа нет в Store движка.
	ErrNotFound = errors.New("e2ee: not found")
	// ErrNoGroup — у разговора нет группы.
	ErrNoGroup = errors.New("e2ee: conversation has no group")
	// ErrGroupExists — у разговора уже есть группа.
	ErrGroupExists = errors.New("e2ee: conversation already has a group")
	// ErrDuplicate — seq уже применён: повтор доставки, состояние не меняется.
	ErrDuplicate = errors.New("e2ee: sequence already applied")
	// ErrSequenceGap — между применённым seq и пришедшим есть пропуск: сначала
	// нужно получить пропущенное, состояние не меняется.
	ErrSequenceGap = errors.New("e2ee: sequence gap")
	// ErrPendingCommit — у разговора есть нерешённый свой Commit: решение
	// даёт поток (Receive) либо CommitAccepted/CommitRejected.
	ErrPendingCommit = errors.New("e2ee: commit pending server decision")
	// ErrNoPendingCommit — подтверждать или отменять нечего.
	ErrNoPendingCommit = errors.New("e2ee: no pending commit")
	// ErrRejected — сообщение на своём месте в порядке сервера, но MLS его
	// отверг (подпись, эпоха, расшифровка, формат, недопустимый Commit).
	// Seq отмечен применённым, состояние MLS не изменилось.
	ErrRejected = errors.New("e2ee: message rejected")
	// ErrInvalidMessage — движок отверг сообщение как недопустимое. Движок
	// обязан оборачивать в неё любые отказы по содержимому сообщения и только их:
	// прочие ошибки движка — локальные сбои, seq не сдвигается.
	ErrInvalidMessage = errors.New("e2ee: invalid message")
	// ErrWrongEpoch — частный случай ErrInvalidMessage: сообщение не той эпохи.
	ErrWrongEpoch = errors.New("e2ee: wrong epoch")
	// ErrUnauthorizedMember — частный случай ErrInvalidMessage: участник не
	// прошёл проверку справочника устройств.
	ErrUnauthorizedMember = errors.New("e2ee: member not authorized")
	// ErrFutureEpoch — частный случай ErrWrongEpoch: эпоха сообщения больше
	// нашей. При строгом порядке это значит, что отправитель принял Commit,
	// который мы отвергли (ConvState.Ahead).
	ErrFutureEpoch = errors.New("e2ee: message from a future epoch")
	// ErrMLSIdentityMismatch means the local key differs from the bound journal key.
	ErrMLSIdentityMismatch = errors.New("e2ee: local MLS key differs from the device journal")
)

// Store — ключ-значение, через которое движок читает и пишет своё состояние.
// Service даёт движку буфер одной операции: записи видны движку сразу, в
// хранилище попадают только вместе с seq разговора, одной транзакцией. Значения
// шифруются Service; движок видит открытые байты.
type Store interface {
	Get(key string) ([]byte, error) // ErrNotFound, если ключа нет
	Put(key string, value []byte) error
	Delete(key string) error
}

// IdentityProvisioner separates first enrollment from operations on an
// existing MLS identity. The caller must establish that enrollment is allowed.
type IdentityProvisioner interface {
	ProvisionIdentity(st Store) error
}

// Kind — что было во входящем сообщении.
type Kind int

const (
	KindApplication Kind = iota + 1 // прикладное сообщение: есть Plaintext
	KindCommit                      // Commit: эпоха продвинулась
)

// Processed — результат движка по входящему сообщению.
type Processed struct {
	Kind      Kind
	Plaintext []byte // только для KindApplication
	Sender    []byte // идентичность отправителя (как в справочнике устройств)
	Epoch     uint64 // эпоха после применения
}

// Engine — MLS. Все методы получают Store операции; движок не держит состояние
// группы между операциями.
type Engine interface {
	// NewKeyPackage — свежий KeyPackage; закрытая часть пишется в st.
	NewKeyPackage(ctx context.Context, st Store) ([]byte, error)
	// CreateGroup — группа из одного участника; идентификатор группы выбирает
	// движок (случайный).
	CreateGroup(ctx context.Context, st Store) (groupID []byte, err error)
	// CommitChange — Commit добавления участников по их KeyPackage и удаления участников по идентичности, и
	// Welcome для добавленных. Состояние ПОСЛЕ Commit движок пишет в st — а Service решает, куда его деть: в
	// отложенную операцию до решения по потоку (ADR-146 §4), не в действующее состояние. Отказ по содержимому
	// KeyPackage — ErrInvalidMessage.
	CommitChange(ctx context.Context, st Store, groupID []byte, add [][]byte, remove [][]byte) (commit, welcome []byte, err error)
	// Join — вступить по Welcome одним из своих KeyPackage.
	Join(ctx context.Context, st Store, welcome []byte) (groupID []byte, err error)
	// Encrypt — прикладное сообщение.
	Encrypt(ctx context.Context, st Store, groupID, plaintext []byte) ([]byte, error)
	// Process — входящее сообщение группы. Отказы по содержимому —
	// ErrInvalidMessage (errors.Is), и тогда записи в st не применяются.
	Process(ctx context.Context, st Store, groupID, message []byte) (Processed, error)
	// Epoch — текущая эпоха группы.
	Epoch(ctx context.Context, st Store, groupID []byte) (uint64, error)
	// Members — идентичности участников группы.
	Members(ctx context.Context, st Store, groupID []byte) ([][]byte, error)
	// MemberKeys — участники с ключами подписи (PKIX DER): справочник группы проверяет и то, и другое.
	MemberKeys(ctx context.Context, st Store, groupID []byte) ([]Member, error)
	// Authenticator — эпоха и SHA-256 от epoch_authenticator (RFC 9420 §8.7) с доменом Photon: значение для
	// контрольной точки (ADR-147 §4). Сам epoch_authenticator наружу не выходит.
	Authenticator(ctx context.Context, st Store, groupID []byte) (epoch uint64, digest []byte, err error)
	// SigningKey — свой ключ подписи MLS (PKIX DER): его привязывает запись журнала устройств `mls`.
	SigningKey(ctx context.Context, st Store) ([]byte, error)
	// Sign — подпись своим ключом MLS (ECDSA P-256, SHA-256). Домен задаёт вызывающий.
	Sign(ctx context.Context, st Store, data []byte) ([]byte, error)
}

// Member — участник группы: идентичность Photon и ключ подписи MLS.
type Member struct {
	Identity []byte
	Key      []byte
}
