package e2ee

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
)

// Ключи namespace:
//
//	c/<разговор>  — метаданные разговора (JSON, не секрет): группа и применённый seq;
//	m/<ключ>      — значение Store движка, зашифрованное ports.Crypto с привязкой к ключу;
//	p/<разговор>  — отложенная операция Commit (зашифрована): ждёт решения;
//	w/<разговор>  — Welcome своего победившего Commit (зашифрован): ждёт отправки серверу (1307).
const (
	convPrefix    = "c/"
	statePrefix   = "m/"
	pendingPrefix = "p/"
	welcomePrefix = "w/"
	keyDomain     = "photon.e2ee.state"
)

// DeliveryIdentity binds the v2 inbox to the configured registry and local store.
type DeliveryIdentity struct {
	Realm, DeviceIncarnation string
	Account, Device          string
}

// Config — зависимости Service.
type Config struct {
	// AllowStateReset authorizes destructive reinitialization by an explicit maintenance operation.
	AllowStateReset bool
	// OnStateReset invalidates dependent local state in the same transaction.
	// It must not perform IO outside Storage or call back into Service.
	OnStateReset func(ports.WriteTx) error
	Storage      ports.Storage // namespace Namespace создан вызывающим
	Crypto       ports.Crypto
	// Key — ключ хранилища E2EE. Его источник (Keystore устройства) — забота
	// корня композиции; Service выводит из него свой под-ключ.
	Key    ports.SymmetricKey
	Engine Engine
	// Device — своё устройство (ADR-147): подписывает записи журнала; его идентичность — Identity(Account, ID),
	// та же, что у движка. Без него Service только читает: справочники групп и точки проверяются, свои точки не
	// публикуются, записи журнала не подписываются.
	Device   *Device
	Delivery *DeliveryIdentity
	// Recovery — ключ восстановления аккаунта (ADR-149 §2): его открытая часть входит в genesis, закрытой
	// подписывается связь нового поколения с прежним при восстановлении. nil — на этом устройстве ключа нет
	// (новое поколение будет без связи).
	Recovery *RecoveryKey
	// KTKey — закреплённый ключ прозрачности сервера (ADR-149 §3). Задан — журнал устройств аккаунта годится для
	// отправки только доказанным журналом прозрачности (KTSync), головы ходят в контрольных точках. nil —
	// прозрачности нет (доверие — закрепление первого журнала).
	KTKey ed25519.PublicKey
	// ChannelTrustDomain is derived by the composition root from configured ServerTrust.
	// Empty disables channel attestations only; it does not change MLS behavior.
	ChannelTrustDomain string
}

// RecoveryKey — ключ восстановления аккаунта (Ed25519). Закрытая часть остаётся у вызывающего.
type RecoveryKey struct {
	PublicKey []byte
	Sign      func(ctx context.Context, data []byte) ([]byte, error)
}

// Service — E2EE разговоров. Все операции последовательны: состояние MLS одной
// группы не допускает параллельного изменения, а Engine не держит его в памяти.
type Service struct {
	onStateReset       func(ports.WriteTx) error
	st                 ports.Storage
	crypto             ports.Crypto
	key                ports.SymmetricKey
	engine             Engine
	dev                *Device
	delivery           DeliveryIdentity
	rec                *RecoveryKey
	ktKey              ed25519.PublicKey
	channelTrustDomain string

	mu sync.Mutex
}

// New проверяет зависимости и выводит ключ состояния.
func New(ctx context.Context, cfg Config) (*Service, error) {
	if cfg.Storage == nil || cfg.Crypto == nil || cfg.Engine == nil || len(cfg.Key) == 0 {
		return nil, errors.New("e2ee: storage, crypto, key and engine are required")
	}
	k, err := cfg.Crypto.DeriveKey(ctx, cfg.Key, keyDomain)
	if err != nil {
		return nil, errors.New("e2ee: deriving state key failed")
	}
	s := &Service{onStateReset: cfg.OnStateReset, st: cfg.Storage, crypto: cfg.Crypto, key: k, engine: cfg.Engine, dev: cfg.Device, rec: cfg.Recovery, ktKey: cfg.KTKey, channelTrustDomain: cfg.ChannelTrustDomain}
	if cfg.Delivery != nil {
		s.delivery = *cfg.Delivery
	}
	if err := s.checkStateKey(ctx, cfg.AllowStateReset); err != nil {
		return nil, err
	}
	if err := s.loadDeliveryIdentity(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// Ключ проверки состояния и секретные префиксы (состояние MLS, отложенный Commit, сообщения, отложенные отправки).
const keyCheckKey = "kc"

var secretPrefixes = []string{statePrefix, pendingPrefix, msgPrefix, sendPrefix}

// Keep — записи namespace, которые не сбрасываются вместе с непригодным состоянием: идентичность устройства,
// которую хранит вызывающий (диспетчер, ключ "id").
var Keep = map[string]bool{"id": true}

// ErrStateKeyUnavailable leaves all existing encrypted state intact on normal startup.
var ErrStateKeyUnavailable = errors.New("e2ee: stored state does not decrypt")

func (s *Service) checkStateKey(ctx context.Context, allowReset bool) error {
	lost := false
	have := false
	if err := s.st.View(ctx, func(tx ports.ReadTx) error {
		if _, err := tx.Get(Namespace, []byte(keyCheckKey)); err == nil {
			have = true
			_, derr := s.getSecret(ctx, tx, keyCheckKey)
			lost = derr != nil
			return nil
		} else if !errors.Is(err, ports.ErrNotFound) {
			return fmt.Errorf("e2ee: storage read: %w", err)
		}
		// Установка до контрольной записи: пробная расшифровка первой секретной записи.
		stop := errors.New("stop")
		for _, p := range secretPrefixes {
			err := tx.ForEachPrefix(Namespace, []byte(p), func(k, _ []byte) error {
				_, derr := s.getSecret(ctx, tx, string(k))
				lost = derr != nil
				return stop
			})
			if errors.Is(err, stop) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if lost && !allowReset {
		return ErrStateKeyUnavailable
	}
	if have && !lost {
		return nil
	}
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		if lost {
			if s.onStateReset != nil {
				if err := s.onStateReset(tx); err != nil {
					return err
				}
			}
			var keys [][]byte
			if err := tx.ForEachPrefix(Namespace, nil, func(k, _ []byte) error {
				if !Keep[string(k)] {
					keys = append(keys, append([]byte(nil), k...))
				}
				return nil
			}); err != nil {
				return err
			}
			for _, k := range keys {
				if err := tx.Delete(Namespace, k); err != nil {
					return fmt.Errorf("e2ee: storage delete: %w", err)
				}
			}
		}
		return s.putSecret(ctx, tx, keyCheckKey, []byte("photon-e2ee-state-key-v1"))
	})
}

// String не раскрывает ключ и состояние.
func (s *Service) String() string   { return "e2ee.Service" }
func (s *Service) GoString() string { return "e2ee.Service" }

// ConvState — что известно о разговоре. Не секрет.
type ConvState struct {
	GroupID []byte `json:"g"`
	Seq     uint64 `json:"s"` // последний применённый номер в порядке MLS-группы (mls_seq сервера)
	// Positions from ReceiptFrom require a receipt in this conversation state.
	// Zero denotes a stored state written before tracked receipts.
	ReceiptFrom uint64 `json:"receipt_from,omitempty"`
	Rejected    uint64 `json:"r"` // сколько сообщений отвергнуто на своём месте
	// Ahead — сколько сообщений пришло из эпохи, которой у нас нет, после применения всего предыдущего: их
	// отправитель на другой ветке группы (принял Commit, который мы отвергли) — расхождение, а не задержка.
	Ahead uint64 `json:"a,omitempty"`
	// Confirmed — состояние группы подтверждено (ADR-147 §4): у создателя сразу, у вступившего — точками других
	// устройств. JoinEpoch — эпоха вступления.
	Confirmed bool   `json:"ok,omitempty"`
	JoinEpoch uint64 `json:"je,omitempty"`
	JoinSeq   uint64 `json:"js,omitempty"` // место Welcome, по которому вступили
	// History — свои последние эпохи для сверки с точками; Peers — последний вердикт по точкам каждого устройства.
	History []EpochMark         `json:"h,omitempty"`
	Peers   map[string]PeerMark `json:"pe,omitempty"`
}

// Received — результат входящего сообщения.
type Received struct {
	Kind      Kind
	Plaintext []byte
	Sender    []byte
	Epoch     uint64
	Own       bool // свой Commit, узнанный в потоке: применена отложенная операция
}

// String/GoString не выводят открытый текст.
func (r Received) String() string {
	return fmt.Sprintf("e2ee.Received{Kind:%d Epoch:%d Own:%t Plaintext:%d bytes}", r.Kind, r.Epoch, r.Own, len(r.Plaintext))
}
func (r Received) GoString() string { return r.String() }

// Op — отложенная операция Commit: что отправить серверу. ID — op_id провода
// (ADR-146 §3): повтор с ним идемпотентен.
type Op struct {
	ID      string
	Epoch   uint64 // эпоха, для которой выпущен Commit
	Commit  []byte
	Welcome []byte // nil, если добавленных нет
}

// String/GoString не выводят Commit и Welcome (Welcome несёт секреты для добавленных).
func (o Op) String() string {
	return fmt.Sprintf("e2ee.Op{ID:%s Epoch:%d Commit:%d bytes Welcome:%d bytes}", o.ID, o.Epoch, len(o.Commit), len(o.Welcome))
}
func (o Op) GoString() string { return o.String() }

// pendingRec — отложенная операция в хранилище: Op и состояние движка после
// Commit (записи буфера), ещё не действующее.
type pendingRec struct {
	ID      string            `json:"id"`
	Epoch   uint64            `json:"e"`
	Commit  []byte            `json:"c"`
	Welcome []byte            `json:"w,omitempty"`
	To      []Recipient       `json:"to,omitempty"` // адресаты Welcome
	Writes  map[string][]byte `json:"x"`            // nil-значение — удаление
}

// Recipient — добавляемое устройство: кому сервер отдаст Welcome.
type Recipient struct {
	PhotonID string `json:"p"`
	DeviceID string `json:"d"`
}

// NewMember — добавляемое устройство и его KeyPackage (из выдачи 1301).
type NewMember struct {
	Recipient
	KeyPackage []byte
}

func (p pendingRec) op() Op {
	return Op{ID: p.ID, Epoch: p.Epoch, Commit: p.Commit, Welcome: p.Welcome}
}

// ── буфер операции ─────────────────────────────────────────────────────

// opStore — Store одной операции поверх транзакции: чтения сначала из буфера,
// записи только в буфер. flush переносит буфер в транзакцию, зашифровав.
type opStore struct {
	ctx    context.Context
	s      *Service
	tx     ports.ReadTx
	writes map[string][]byte // nil-значение — удаление
}

func (o *opStore) Get(key string) ([]byte, error) {
	if v, ok := o.writes[key]; ok {
		if v == nil {
			return nil, ErrNotFound
		}
		return append([]byte(nil), v...), nil
	}
	return o.s.getSecret(o.ctx, o.tx, statePrefix+key)
}

func (o *opStore) Put(key string, value []byte) error {
	o.writes[key] = append([]byte{}, value...)
	return nil
}

func (o *opStore) Delete(key string) error {
	o.writes[key] = nil
	return nil
}

func (o *opStore) flush(tx ports.WriteTx) error { return o.s.applyWrites(o.ctx, tx, o.writes) }

func (s *Service) applyWrites(ctx context.Context, tx ports.WriteTx, writes map[string][]byte) error {
	for key, v := range writes {
		if v == nil {
			if err := tx.Delete(Namespace, []byte(statePrefix+key)); err != nil {
				return fmt.Errorf("e2ee: storage delete: %w", err)
			}
			continue
		}
		if err := s.putSecret(ctx, tx, statePrefix+key, v); err != nil {
			return err
		}
	}
	return nil
}

// getSecret / putSecret — значение namespace, зашифрованное и привязанное к своему ключу.
func (s *Service) getSecret(ctx context.Context, tx ports.ReadTx, key string) ([]byte, error) {
	ct, err := tx.Get(Namespace, []byte(key))
	if errors.Is(err, ports.ErrNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("e2ee: storage read: %w", err)
	}
	pt, err := s.crypto.Decrypt(ctx, s.key, ct, binding(key))
	if err != nil {
		return nil, errors.New("e2ee: stored state does not decrypt")
	}
	return pt, nil
}

func (s *Service) putSecret(ctx context.Context, tx ports.WriteTx, key string, v []byte) error {
	ct, err := s.crypto.Encrypt(ctx, s.key, v, binding(key))
	if err != nil {
		return errors.New("e2ee: encrypting state failed")
	}
	if err := tx.Put(Namespace, []byte(key), ct); err != nil {
		return fmt.Errorf("e2ee: storage write: %w", err)
	}
	return nil
}

func binding(key string) []byte { return []byte(Namespace + "/" + key) }

// update — одна транзакция: fn работает с буфером движка и метаданными; если
// fn вернула nil, буфер и метаданные записываются вместе, иначе — ничего.
func (s *Service) update(ctx context.Context, fn func(op *opStore, tx ports.WriteTx) error) error {
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		op := &opStore{ctx: ctx, s: s, tx: tx, writes: map[string][]byte{}}
		if err := fn(op, tx); err != nil {
			return err
		}
		return op.flush(tx)
	})
}

func readConv(tx ports.ReadTx, conv string) (ConvState, error) {
	b, err := tx.Get(Namespace, []byte(convPrefix+conv))
	if errors.Is(err, ports.ErrNotFound) {
		return ConvState{}, ErrNoGroup
	}
	if err != nil {
		return ConvState{}, fmt.Errorf("e2ee: storage read: %w", err)
	}
	var c ConvState
	if err := json.Unmarshal(b, &c); err != nil {
		return ConvState{}, errors.New("e2ee: conversation record is corrupt")
	}
	if c.ReceiptFrom != 0 && c.ReceiptFrom-1 > c.Seq {
		return ConvState{}, ErrCorruptEventReceipt
	}
	return c, nil
}

func writeConv(tx ports.WriteTx, conv string, c ConvState) error {
	b, _ := json.Marshal(c)
	if err := tx.Put(Namespace, []byte(convPrefix+conv), b); err != nil {
		return fmt.Errorf("e2ee: storage write: %w", err)
	}
	return nil
}

func (s *Service) readPending(ctx context.Context, tx ports.ReadTx, conv string) (pendingRec, bool, error) {
	b, err := s.getSecret(ctx, tx, pendingPrefix+conv)
	if errors.Is(err, ErrNotFound) {
		return pendingRec{}, false, nil
	}
	if err != nil {
		return pendingRec{}, false, err
	}
	var p pendingRec
	if err := json.Unmarshal(b, &p); err != nil {
		return pendingRec{}, false, errors.New("e2ee: pending operation is corrupt")
	}
	return p, true, nil
}

func dropPending(tx ports.WriteTx, conv string) error {
	if err := tx.Delete(Namespace, []byte(pendingPrefix+conv)); err != nil {
		return fmt.Errorf("e2ee: storage delete: %w", err)
	}
	return nil
}

// applyPending делает отложенную операцию действующей: состояние после Commit,
// seq, снятие записи и Welcome в исходящую очередь — в транзакции вызывающего.
// Вызывается только когда свой Commit признан победителем эпохи: он первым в
// порядке сервера пришёл на своё место, а чужой Commit этой эпохи раньше не
// применялся (иначе операция уже снята).
//
// Применимость проверяется по справочнику группы НА ЭТОМ МЕСТЕ потока (ADR-147 §3): тем же правилом, что
// применяют к нему остальные. Неприменимый — операция снимается, место занято (applied=false).
func (s *Service) applyPending(ctx context.Context, tx ports.WriteTx, conv string, c ConvState, p pendingRec, seq uint64) (bool, error) {
	set, err := readConvDir(tx, conv)
	if err != nil {
		return false, err
	}
	after := &opStore{ctx: ctx, s: s, tx: tx, writes: p.Writes}
	ms, err := s.engine.MemberKeys(ctx, after, c.GroupID)
	if err != nil {
		return false, err
	}
	c.Seq = seq
	if !membersValid(set, ms) {
		c.Rejected++
		if err := writeConv(tx, conv, c); err != nil {
			return false, err
		}
		return false, dropPending(tx, conv)
	}
	if err := s.applyWrites(ctx, tx, p.Writes); err != nil {
		return false, err
	}
	if err := s.mark(ctx, after, tx, conv, &c, set, seq); err != nil {
		return false, err
	}
	if err := writeConv(tx, conv, c); err != nil {
		return false, err
	}
	if len(p.Welcome) > 0 {
		b, err := json.Marshal(WelcomeOut{OpID: p.ID, Seq: seq, Welcome: p.Welcome, To: p.To})
		if err != nil {
			return false, err
		}
		if err := s.putSecret(ctx, tx, welcomePrefix+conv, b); err != nil {
			return false, err
		}
	}
	return true, dropPending(tx, conv)
}

// WelcomeOut — Welcome своего победившего Commit: отправить серверу (1307) с op_id = OpID.
type WelcomeOut struct {
	OpID    string      `json:"id"`
	Seq     uint64      `json:"s"`
	Welcome []byte      `json:"w"`
	To      []Recipient `json:"to"` // кому: каждому — этот же Welcome
}

// String/GoString не выводят Welcome: он несёт секреты для добавленных.
func (w WelcomeOut) String() string {
	return fmt.Sprintf("e2ee.WelcomeOut{OpID:%s Seq:%d Welcome:%d bytes}", w.OpID, w.Seq, len(w.Welcome))
}
func (w WelcomeOut) GoString() string { return w.String() }

// PendingWelcome — Welcome, который ещё не отправлен серверу (после перезапуска тоже).
func (s *Service) PendingWelcome(ctx context.Context, conv string) (WelcomeOut, bool, error) {
	var out WelcomeOut
	var found bool
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		b, err := s.getSecret(ctx, tx, welcomePrefix+conv)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		return json.Unmarshal(b, &out)
	})
	return out, found, err
}

// WelcomeSent — сервер принял Welcome операции opID: запись снимается.
func (s *Service) WelcomeSent(ctx context.Context, conv, opID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		b, err := s.getSecret(ctx, tx, welcomePrefix+conv)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		var w WelcomeOut
		if err := json.Unmarshal(b, &w); err != nil || w.OpID != opID {
			return ErrNoPendingCommit
		}
		if err := tx.Delete(Namespace, []byte(welcomePrefix+conv)); err != nil {
			return fmt.Errorf("e2ee: storage delete: %w", err)
		}
		return nil
	})
}

func validConv(conv string) error {
	if conv == "" {
		return errors.New("e2ee: empty conversation id")
	}
	return nil
}

func newOpID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// ── операции ───────────────────────────────────────────────────────────

// KeyPackage — свежий KeyPackage для публикации на сервере. Закрытая часть
// сохраняется до возврата: опубликованный KeyPackage переживает перезапуск.
func (s *Service) KeyPackage(ctx context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var kp []byte
	err := s.update(ctx, func(op *opStore, _ ports.WriteTx) error {
		var err error
		kp, err = s.engine.NewKeyPackage(ctx, op)
		return err
	})
	if err != nil {
		return nil, err
	}
	return kp, nil
}

// CreateGroup создаёт группу разговора и возвращает её идентификатор.
// Разговор начинается с seq 0: первое сообщение группы на сервере — seq 1.
func (s *Service) CreateGroup(ctx context.Context, conv string) ([]byte, error) {
	if err := validConv(conv); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var gid []byte
	err := s.update(ctx, func(op *opStore, tx ports.WriteTx) error {
		if _, err := readConv(tx, conv); err == nil {
			return ErrGroupExists
		} else if !errors.Is(err, ErrNoGroup) {
			return err
		}
		var err error
		if gid, err = s.engine.CreateGroup(ctx, op); err != nil {
			return err
		}
		c := ConvState{GroupID: gid, Confirmed: true, ReceiptFrom: 1}
		if err := s.mark(ctx, op, tx, conv, &c, devlog.Set{}, 0); err != nil {
			return err
		}
		return writeConv(tx, conv, c)
	})
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), gid...), nil
}

// PrepareAdd выпускает Commit добавления участников и Welcome для них
// (ADR-146 §4). Состояние после Commit сохраняется как отложенная операция,
// действующее не меняется. Отправить Op серверу (Commit и Welcome вместе, с
// op_id = Op.ID) и по ответу вызвать CommitAccepted или CommitRejected; после
// перезапуска операция возвращается Pending и повторяется с тем же ID.
func (s *Service) PrepareAdd(ctx context.Context, conv string, keyPackages ...[]byte) (Op, error) {
	ms := make([]NewMember, len(keyPackages))
	for i, kp := range keyPackages {
		ms[i] = NewMember{KeyPackage: kp}
	}
	return s.PrepareAddMembers(ctx, conv, ms)
}

// PrepareAddMembers — PrepareAdd с адресатами Welcome: они сохраняются вместе
// с операцией и переходят в исходящую очередь Welcome, когда свой Commit
// победит, — после перезапуска тоже.
func (s *Service) PrepareAddMembers(ctx context.Context, conv string, members []NewMember) (Op, error) {
	if len(members) == 0 {
		return Op{}, errors.New("e2ee: no key packages")
	}
	return s.PrepareChange(ctx, conv, members, nil)
}

// PrepareRemove — Commit удаления устройств (идентичности Identity): отозванных, скомпрометированных,
// отколовшихся.
func (s *Service) PrepareRemove(ctx context.Context, conv string, remove ...[]byte) (Op, error) {
	if len(remove) == 0 {
		return Op{}, errors.New("e2ee: nothing to remove")
	}
	return s.PrepareChange(ctx, conv, nil, remove)
}

// PrepareChange — Commit добавления и удаления в одной операции (восстановление участника — Remove и Add его
// же устройства). Участники после Commit обязаны быть действующими по справочнику группы (ADR-147 §3): иначе
// ErrDirectoryBehind — сначала передать записи журнала в поток.
func (s *Service) PrepareChange(ctx context.Context, conv string, members []NewMember, remove [][]byte) (Op, error) {
	keyPackages := make([][]byte, len(members))
	var to []Recipient
	for i, m := range members {
		keyPackages[i] = m.KeyPackage
		if m.DeviceID != "" {
			to = append(to, m.Recipient)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out Op
	err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if _, found, err := s.readPending(ctx, tx, conv); err != nil {
			return err
		} else if found {
			return ErrPendingCommit
		}
		set, err := readConvDir(tx, conv)
		if err != nil {
			return err
		}
		dctx := withDirectory(ctx, set)
		before := &opStore{ctx: ctx, s: s, tx: tx, writes: map[string][]byte{}}
		op := &opStore{ctx: ctx, s: s, tx: tx, writes: map[string][]byte{}}
		epoch, err := s.engine.Epoch(ctx, op, c.GroupID)
		if err != nil {
			return err
		}
		commit, welcome, err := s.engine.CommitChange(dctx, op, c.GroupID, keyPackages, remove)
		if errors.Is(err, ErrUnauthorizedMember) {
			return fmt.Errorf("%w: %w", ErrDirectoryBehind, err) // добавляемого нет в справочнике группы
		}
		if err != nil {
			return err
		}
		after, err := s.engine.MemberKeys(ctx, op, c.GroupID)
		if err != nil {
			return err
		}
		if err := s.checkChange(ctx, before, tx, conv, c, after); err != nil {
			return err
		}
		p := pendingRec{ID: newOpID(), Epoch: epoch, Commit: commit, Welcome: welcome, To: to, Writes: op.writes}
		b, err := json.Marshal(p)
		if err != nil {
			return err
		}
		out = p.op()
		// Буфер движка не применяется: он целиком — в отложенной операции.
		return s.putSecret(ctx, tx, pendingPrefix+conv, b)
	})
	if err != nil {
		return Op{}, err
	}
	return out, nil
}

// Pending — отложенная операция разговора, если она есть (для повтора после
// перезапуска или обрыва).
func (s *Service) Pending(ctx context.Context, conv string) (Op, bool, error) {
	var p pendingRec
	var found bool
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		var err error
		p, found, err = s.readPending(ctx, tx, conv)
		return err
	})
	if err != nil || !found {
		return Op{}, false, err
	}
	return p.op(), true, nil
}

// CommitAccepted — сервер принял операция opID под номером seq. seq обязан быть
// следующим за применённым: всё, что сервер поставил раньше, должно быть
// применено раньше. Состояние после Commit, seq и снятие операции — одна
// транзакция.
func (s *Service) CommitAccepted(ctx context.Context, conv, opID string, seq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		p, found, err := s.readPending(ctx, tx, conv)
		if err != nil {
			return err
		}
		if !found || p.ID != opID {
			return ErrNoPendingCommit
		}
		if err := claimAppliedEvent(tx, conv, &c, seq, eventDigest("", p.Commit, BindingContext{})); err != nil {
			return err
		}
		applied, err := s.applyPending(ctx, tx, conv, c, p, seq)
		if err == nil && !applied {
			return ErrRejected
		}
		return err
	})
}

// CommitRejected — сервер отверг операцию opID (Commit не текущей эпохи и
// подобное). Действующее состояние не менялось; операция снимается. Вызывать
// только по ответу сервера, а не по сбою связи: при сбое — повторить операцию.
func (s *Service) CommitRejected(ctx context.Context, conv, opID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		p, found, err := s.readPending(ctx, tx, conv)
		if err != nil {
			return err
		}
		if !found || p.ID != opID {
			return ErrNoPendingCommit
		}
		return dropPending(tx, conv)
	})
}

// Join вступает в группу разговора по Welcome. seq — номер Commit, который
// добавил этого участника: всё до него участнику недоступно, следующее
// применимое сообщение — seq+1.
//
// dir — записи журнала, стоящие в потоке группы ДО seq, по порядку (mls_type "dir"): из них строится
// справочник группы на месте вступления, тем же правилом, что у остальных участников. Вступление не
// подтверждено (ADR-147 §5), пока точки других устройств не совпадут с эпохой вступления.
func (s *Service) Join(ctx context.Context, conv string, welcome []byte, seq uint64, dir [][]byte) error {
	if err := validConv(conv); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.update(ctx, func(op *opStore, tx ports.WriteTx) error {
		if _, err := readConv(tx, conv); err == nil {
			return ErrGroupExists
		} else if !errors.Is(err, ErrNoGroup) {
			return err
		}
		return s.join(ctx, op, tx, conv, ConvState{}, welcome, seq, dir)
	})
}

// Rejoin — повторное вступление по Welcome. Только при доказанной изоляции (ErrNotIsolated иначе): одного
// факта более позднего Welcome для этого мало. Новое состояние снова не подтверждено.
func (s *Service) Rejoin(ctx context.Context, conv string, welcome []byte, seq uint64, dir [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.update(ctx, func(op *opStore, tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		ms, err := s.engine.MemberKeys(ctx, op, c.GroupID)
		if err != nil {
			return err
		}
		if !isolated(c, ms, s.self()) {
			return ErrNotIsolated
		}
		if seq <= c.JoinSeq {
			return ErrDuplicate // Welcome того же или более раннего места, чем нынешнее вступление
		}
		if err := dropPending(tx, conv); err != nil {
			return err
		}
		return s.join(ctx, op, tx, conv, ConvState{Rejected: c.Rejected, Ahead: c.Ahead}, welcome, seq, dir)
	})
}

func (s *Service) join(ctx context.Context, op *opStore, tx ports.WriteTx, conv string, c ConvState, welcome []byte, seq uint64, dir [][]byte) error {
	set := devlog.Set{}
	for _, raw := range dir {
		e, err := devlog.Unmarshal(raw)
		if err != nil {
			continue
		}
		if n, _, err := set[e.Account].Apply(e); err == nil {
			set[e.Account] = n
			if err := ingest(tx, e); err != nil && !errors.Is(err, ErrDirectoryConflict) && !errors.Is(err, devlog.ErrNotNext) {
				return err
			}
		}
	}
	gid, err := s.engine.Join(withDirectory(ctx, set), op, welcome)
	if err != nil {
		return err
	}
	ms, err := s.engine.MemberKeys(ctx, op, gid)
	if err != nil {
		return err
	}
	if !membersValid(set, ms) {
		return fmt.Errorf("%w: %w", ErrInvalidMessage, ErrUnauthorizedMember)
	}
	ep, err := s.engine.Epoch(ctx, op, gid)
	if err != nil {
		return err
	}
	c.GroupID, c.Seq, c.JoinEpoch, c.JoinSeq = gid, seq, ep, seq
	c.ReceiptFrom = seq + 1
	if err := putJSON(tx, convDirPrefix+conv, set); err != nil {
		return err
	}
	if err := s.mark(ctx, op, tx, conv, &c, set, seq); err != nil {
		return err
	}
	ms2 := ms
	c.Confirmed = confirmed(c, ms2, s.self())
	return writeConv(tx, conv, c)
}

// Encrypt шифрует прикладное сообщение. Продвижение храповика отправителя
// сохраняется до возврата шифротекста: после перезапуска ключ того же
// поколения не используется повторно. Применённый seq не меняется — его
// сдвигает AckSent, когда сервер поставит сообщение в порядок. При отложенном
// Commit не шифрует: сообщение легло бы в эпоху, которую Commit сейчас меняет.
func (s *Service) Encrypt(ctx context.Context, conv string, plaintext []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ct []byte
	err := s.update(ctx, func(op *opStore, tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if _, found, err := s.readPending(ctx, tx, conv); err != nil {
			return err
		} else if found {
			return ErrPendingCommit
		}
		if err := s.sendable(ctx, op, tx, conv, c); err != nil {
			return err
		}
		ct, err = s.engine.Encrypt(ctx, op, c.GroupID, plaintext)
		return err
	})
	if err != nil {
		return nil, err
	}
	return ct, nil
}

// AckSent отмечает своё сообщение, поставленное сервером под номером seq.
// Своё прикладное сообщение отправитель MLS не расшифровывает, поэтому его
// место в порядке отмечается так, а не Receive.
func (s *Service) AckSent(ctx context.Context, conv string, seq uint64) error {
	return s.advance(ctx, conv, seq)
}

// Skip отмечает место, на котором сервер не отдаёт конверт: надгробие
// удалённого прикладного сообщения (ADR-146 §5). Tombstone сохраняется атомарно
// с продвижением seq; повтор для уже обработанного места идемпотентен.
// Состояние MLS не меняется и sequence никогда не откатывается.
func (s *Service) Skip(ctx context.Context, conv string, seq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seq == 0 {
		return ErrSequenceGap
	}
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if seq > c.Seq {
			if err := claimAppliedEvent(tx, conv, &c, seq, tombstoneReceipt); err != nil {
				return err
			}
			c.Seq = seq
			if err := writeConv(tx, conv, c); err != nil {
				return err
			}
		} else if err := verifyAppliedEvent(tx, conv, c, seq, nil); err != nil && !errors.Is(err, ErrLegacyEventReceipt) {
			return err
		}
		m := Message{Seq: seq}
		b, err := s.getSecret(ctx, tx, msgKey(conv, seq))
		if err == nil {
			defer clear(b)
			if json.Unmarshal(b, &m) != nil || m.Seq != seq {
				return errors.New("e2ee: stored message is corrupt")
			}
			if m.Deleted {
				return nil
			}
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		// Keep protected application/binding for idempotent cache cleanup and
		// pending acceptance reconciliation; View never exposes deleted content.
		m.Deleted = true
		return s.putMessage(ctx, tx, conv, m)
	})
}

func (s *Service) advance(ctx context.Context, conv string, seq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if err := claimAppliedEvent(tx, conv, &c, seq, ackOnlyReceipt); err != nil {
			return err
		}
		c.Seq = seq
		return writeConv(tx, conv, c)
	})
}

// Receive применяет входящее сообщение разговора с номером seq.
//
//   - seq ≤ применённого — ErrDuplicate, ничего не меняется;
//   - seq > применённого+1 — ErrSequenceGap, ничего не меняется;
//   - свой отложенный Commit (те же байты) — применяется отложенная операция:
//     так клиент, упавший после отправки, узнаёт решение сервера из потока;
//   - MLS отверг сообщение — ErrRejected: seq отмечен применённым (сообщение
//     заняло своё место в порядке сервера), состояние MLS не изменилось;
//   - иначе состояние MLS и seq записываются одной транзакцией; если это чужой
//     Commit, а у разговора есть отложенный свой, свой снимается — сервер его
//     уже не примет (эпоха ушла).
func (s *Service) Receive(ctx context.Context, conv string, seq uint64, msg []byte) (Received, error) {
	return s.ReceiveBound(ctx, conv, seq, msg, BindingContext{})
}

// ReceiveBound persists the supplied public context beside authenticated bytes
// in the same MLS transaction. Validation is a projection, not a ratchet error.
func (s *Service) ReceiveBound(ctx context.Context, conv string, seq uint64, msg []byte, binding BindingContext) (Received, error) {
	return s.receiveBound(ctx, conv, seq, msg, binding, nil)
}

func (s *Service) receiveBound(ctx context.Context, conv string, seq uint64, msg []byte, binding BindingContext, delivery *messageDelivery) (Received, error) {
	binding = boundedBinding(binding)
	s.mu.Lock()
	defer s.mu.Unlock()
	var out Received
	var rejected error
	err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if delivery != nil {
			replay, err := s.prepareDeliveredApply(ctx, tx, c, *delivery)
			if err != nil || replay {
				return err
			}
		}
		if err := claimAppliedEvent(tx, conv, &c, seq, eventDigest("", msg, binding)); err != nil {
			return err
		}
		p, hasPending, err := s.readPending(ctx, tx, conv)
		if err != nil {
			return err
		}
		if hasPending && bytes.Equal(msg, p.Commit) {
			if delivery != nil {
				return ErrDeliveryUnverified
			}
			applied, err := s.applyPending(ctx, tx, conv, c, p, seq)
			if err != nil {
				return err
			}
			if !applied {
				rejected = fmt.Errorf("%w: %w", ErrInvalidMessage, ErrUnauthorizedMember)
				return nil
			}
			out = Received{Kind: KindCommit, Epoch: p.Epoch + 1, Own: true}
			return nil
		}
		// Своё сообщение на своём месте — отметка отправки (ADR-148 §3): MLS своё не расшифровывает.
		if ps, own, err := s.ownSend(ctx, tx, conv, msg); err != nil {
			return err
		} else if own {
			out = Received{Kind: KindApplication, Plaintext: ps.Text, Sender: s.self(), Own: true}
			if err := s.applySent(ctx, tx, conv, c, ps, seq); err != nil {
				return err
			}
			return s.putReceivedMessage(ctx, tx, conv, Message{Seq: seq, Sender: string(s.self()), Text: ps.Text, Request: ps.Request, Own: true, Key: ps.Key, Binding: binding}, delivery)
		}
		set, err := readConvDir(tx, conv)
		if err != nil {
			return err
		}
		op := &opStore{ctx: ctx, s: s, tx: tx, writes: map[string][]byte{}}
		res, perr := s.engine.Process(withDirectory(ctx, set), op, c.GroupID, msg)
		if perr == nil {
			perr = s.checkProcessed(ctx, op, set, c.GroupID, res)
		}
		if delivery != nil && (perr != nil || res.Kind != KindApplication) {
			if perr != nil {
				return perr
			}
			return ErrDeliveryUnverified
		}
		if perr != nil {
			if !errors.Is(perr, ErrInvalidMessage) {
				return perr // локальный сбой: seq не сдвигается
			}
			// Отказ по содержимому: буфер движка отбрасывается, сдвигается только seq.
			rejected = perr
			c.Seq = seq
			c.Rejected++
			if errors.Is(perr, ErrFutureEpoch) {
				c.Ahead++
			}
			return writeConv(tx, conv, c)
		}
		out = Received{Kind: res.Kind, Plaintext: res.Plaintext, Sender: res.Sender, Epoch: res.Epoch}
		c.Seq = seq
		if res.Kind == KindCommit {
			if err := s.mark(ctx, op, tx, conv, &c, set, seq); err != nil {
				return err
			}
		}
		if res.Kind == KindApplication {
			// Текст — в той же транзакции, что храповик и seq: второй раз MLS его не расшифрует.
			if err := s.putReceivedMessage(ctx, tx, conv, Message{Seq: seq, Sender: string(res.Sender), Text: res.Plaintext, Binding: binding}, delivery); err != nil {
				return err
			}
		}
		if err := writeConv(tx, conv, c); err != nil {
			return err
		}
		if hasPending && res.Kind == KindCommit {
			if err := dropPending(tx, conv); err != nil {
				return err
			}
		}
		return op.flush(tx)
	})
	if err != nil {
		return Received{}, err
	}
	if rejected != nil {
		return Received{}, rejectedError{cause: rejected}
	}
	return out, nil
}

// checkProcessed — правило справочника группы сверх MLS (ADR-147 §3): после Commit все участники действующие,
// прикладное сообщение — от действующего устройства. Нарушение — отказ по содержимому.
func (s *Service) checkProcessed(ctx context.Context, op *opStore, set devlog.Set, gid []byte, res Processed) error {
	switch res.Kind {
	case KindCommit:
		ms, err := s.engine.MemberKeys(ctx, op, gid)
		if err != nil {
			return err
		}
		if !membersValid(set, ms) {
			return fmt.Errorf("%w: %w", ErrInvalidMessage, ErrUnauthorizedMember)
		}
	case KindApplication:
		acct, dev, ok := ParseIdentity(res.Sender)
		if _, active := set[acct].Active(dev); !ok || !active {
			return fmt.Errorf("%w: %w", ErrInvalidMessage, ErrUnauthorizedMember)
		}
	}
	return nil
}

// rejectedError — ErrRejected с причиной (ErrWrongEpoch, ErrUnauthorizedMember,
// ErrInvalidMessage) для errors.Is; текст — только коды.
type rejectedError struct{ cause error }

func (e rejectedError) Error() string { return ErrRejected.Error() + ": " + e.cause.Error() }
func (e rejectedError) Is(target error) bool {
	return target == ErrRejected
}
func (e rejectedError) Unwrap() error { return e.cause }

// State — применённый seq и группа разговора.
func (s *Service) State(ctx context.Context, conv string) (ConvState, error) {
	var c ConvState
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		var err error
		c, err = readConv(tx, conv)
		return err
	})
	return c, err
}

// Epoch — текущая (действующая) эпоха группы разговора.
func (s *Service) Epoch(ctx context.Context, conv string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var e uint64
	err := s.view(ctx, conv, func(op *opStore, gid []byte) error {
		var err error
		e, err = s.engine.Epoch(ctx, op, gid)
		return err
	})
	return e, err
}

// Members — идентичности участников группы разговора.
func (s *Service) Members(ctx context.Context, conv string) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var m [][]byte
	err := s.view(ctx, conv, func(op *opStore, gid []byte) error {
		var err error
		m, err = s.engine.Members(ctx, op, gid)
		return err
	})
	return m, err
}

// MemberKeys — участники группы разговора с ключами подписи их листьев.
func (s *Service) MemberKeys(ctx context.Context, conv string) ([]Member, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var m []Member
	err := s.view(ctx, conv, func(op *opStore, gid []byte) error {
		var err error
		m, err = s.engine.MemberKeys(ctx, op, gid)
		return err
	})
	return m, err
}

// view — чтение без записи: буфер движка не сохраняется.
func (s *Service) view(ctx context.Context, conv string, fn func(op *opStore, gid []byte) error) error {
	return s.st.View(ctx, func(tx ports.ReadTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		return fn(&opStore{ctx: ctx, s: s, tx: tx, writes: map[string][]byte{}}, c.GroupID)
	})
}

func checkNext(applied, seq uint64) error {
	switch {
	case seq <= applied:
		return ErrDuplicate
	case seq != applied+1:
		return ErrSequenceGap
	}
	return nil
}

// DropGroup — забыть группу разговора, которую клиент создал локально, а сервер не принял (у разговора уже
// есть группа другого участника, 1302 mls_group_exists). Только пока в группе нет ничего, кроме создания:
// иначе ErrGroupExists. Вступать затем — по Welcome.
func (s *Service) DropGroup(ctx context.Context, conv string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if c.Seq != 0 || c.JoinSeq != 0 {
			return ErrGroupExists
		}
		for _, k := range []string{convPrefix + conv, convDirPrefix + conv, cpOutPrefix + conv} {
			if err := tx.Delete(Namespace, []byte(k)); err != nil {
				return fmt.Errorf("e2ee: storage delete: %w", err)
			}
		}
		return nil
	})
}
