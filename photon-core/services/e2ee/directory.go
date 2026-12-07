package e2ee

// Справочник устройств и согласованность групп (ADR-147).
//
//   - Глобальный журнал аккаунтов (gj/<photon_id>): проверенные цепочки, полученные с сервера (1311) или из потоков
//     групп. Нужен для закрепления аккаунтов, обнаружения раздвоения и того, что передать в поток (RelayNeeded).
//     Решения о применимости сообщений по нему НЕ принимаются.
//   - Справочник группы (cd/<разговор>): свёртка записей журнала, пришедших в потоке группы по порядку mls_seq.
//     Только по нему движок проверяет участников (ContextDirectory), а Service — Commit, отправителей и Welcome.
//     У всех, кто видит один поток, он один и тот же.
//   - Контрольные точки: подписанное ключом MLS «моя эпоха E после Commit на месте k: H(epoch_authenticator), хеш
//     справочника». Сверка с ними даёт подтверждение вступления и подписанное доказательство расхождения.

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	"github.com/wiloris/photon/photon-core/services/e2ee/kt"
)

const (
	globalPrefix   = "gj/" // глобальный журнал аккаунта (JSON, не секрет)
	convDirPrefix  = "cd/" // справочник группы (JSON, не секрет)
	cpOutPrefix    = "k/"  // свои контрольные точки к отправке (JSON, не секрет)
	historyLimit   = 64    // своих эпох в истории для сверки
	checkpointVers = "photon-mls-checkpoint-v1\x00"
)

// Ошибки справочника и согласованности.
var (
	// ErrNoDevice — Service создан без своего устройства: записи журнала подписывать нечем.
	ErrNoDevice = errors.New("e2ee: no device signer configured")
	// ErrDirectoryBehind — в справочнике группы нет записей журнала, которые нужны операции или известны
	// локально (отзыв, новое устройство, сброс): сначала передать их в поток (RelayNeeded, 1308).
	ErrDirectoryBehind = errors.New("e2ee: group directory is behind the known journal")
	// ErrDirectoryConflict — журнал аккаунта раздвоен: на одном месте две подписанные записи, или справочник группы
	// ведёт другой цепочкой, чем закреплённая. Доказательство сохранено (Evidence).
	ErrDirectoryConflict = errors.New("e2ee: device journal conflict")
	// ErrAccountUnverified — код безопасности не совпал при VerifyAccount (или журнала аккаунта нет).
	ErrAccountUnverified = errors.New("e2ee: account is not verified by the user")
	// ErrAccountChanged — у аккаунта, личность которого пользователь проверял независимо, новое поколение журнала
	// (восстановление аккаунта): ключи назначены вне подписей прежних устройств. До AcceptChange (или повторной
	// проверки) отправка в группы с ним ждёт (ADR-148 §4).
	ErrAccountChanged = errors.New("e2ee: verified account has new keys")
	// ErrMemberRevoked — в группе устройство, не действующее по справочнику группы: сначала Commit удаления.
	ErrMemberRevoked = errors.New("e2ee: group has a revoked device")
	// ErrUnconfirmed — вступление ещё не подтверждено контрольными точками других устройств (ADR-147 §5).
	ErrUnconfirmed = errors.New("e2ee: group state is not confirmed by other members")
	// ErrIsolated — подписанные точки других устройств расходятся с нашей веткой, и подтвердить её некому.
	ErrIsolated = errors.New("e2ee: group state is isolated from other members")
	// ErrNotIsolated — повторное вступление без доказательства изоляции запрещено.
	ErrNotIsolated = errors.New("e2ee: rejoin requires proven isolation")
)

// Device — своё устройство: аккаунт, идентификатор и подпись ключом устройства (Ed25519, тот же ключ, которым
// устройство входит на сервер). Закрытый ключ остаётся у вызывающего.
type Device struct {
	Account   string
	ID        string
	PublicKey []byte
	Sign      func(ctx context.Context, data []byte) ([]byte, error)
}

// Identity — идентичность устройства в группах MLS: «photon_id/device_id».
func Identity(account, device string) []byte { return []byte(account + "/" + device) }

// ParseIdentity — обратное Identity.
func ParseIdentity(id []byte) (account, device string, ok bool) {
	a, d, found := strings.Cut(string(id), "/")
	return a, d, found && a != "" && d != ""
}

// ── справочник движка ──────────────────────────────────────────────────

type dirKey struct{}

func withDirectory(ctx context.Context, set devlog.Set) context.Context {
	return context.WithValue(ctx, dirKey{}, set)
}

// ContextDirectory — справочник для движка: решает по справочнику группы, который Service кладёт в ctx каждой
// операции. Без справочника в ctx — отказ: режима «пускать всех» нет.
type ContextDirectory struct{}

func (ContextDirectory) Authorize(ctx context.Context, identity, key []byte) error {
	set, _ := ctx.Value(dirKey{}).(devlog.Set)
	return authorize(set, identity, key)
}

func authorize(set devlog.Set, identity, key []byte) error {
	acct, dev, ok := ParseIdentity(identity)
	if !ok || set == nil {
		return ErrUnauthorizedMember
	}
	d, ok := set[acct].Active(dev)
	if !ok || len(d.MLS) == 0 || !bytes.Equal(d.MLS, key) {
		return ErrUnauthorizedMember
	}
	return nil
}

// ── хранилище ──────────────────────────────────────────────────────────

func getJSON(tx ports.ReadTx, key string, v any) (bool, error) {
	b, err := tx.Get(Namespace, []byte(key))
	if errors.Is(err, ports.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("e2ee: storage read: %w", err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		return false, errors.New("e2ee: stored record is corrupt")
	}
	return true, nil
}

func putJSON(tx ports.WriteTx, key string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if err := tx.Put(Namespace, []byte(key), b); err != nil {
		return fmt.Errorf("e2ee: storage write: %w", err)
	}
	return nil
}

// globalRec — проверенный журнал аккаунта: состояние, записи текущего поколения, закрепление и доказательства.
type globalRec struct {
	State   devlog.State   `json:"s"`
	Entries []devlog.Entry `json:"e"`
	// Pinned — закреплённый genesis (ADR-148 §4): первый увиденный (доверие при первом знакомстве), новое поколение
	// у непроверенного аккаунта (автоматически, с отметкой Changed) или принятое пользователем. Всё, что продолжает
	// закреплённую цепочку подписями её устройств, принимается без вопросов: это не решение сервера.
	Pinned    []byte `json:"p"`
	PinnedGen uint32 `json:"pg"`
	// Verified — пользователь независимо проверил личность (сверил код безопасности поколения PinnedGen). Только
	// отметка: условием переписки не является. Снимается сменой поколения.
	Verified bool `json:"v,omitempty"`
	// Changed — поколение сменилось после закрепления прежнего (восстановление аккаунта), уведомление не снято.
	Changed bool `json:"c,omitempty"`
	// Evidence — две подписанные записи на одном месте (раздвоение), если встречались.
	Evidence []devlog.Entry `json:"x,omitempty"`
}

func readGlobal(tx ports.ReadTx, acct string) (globalRec, bool, error) {
	var g globalRec
	found, err := getJSON(tx, globalPrefix+acct, &g)
	return g, found, err
}

func readConvDir(tx ports.ReadTx, conv string) (devlog.Set, error) {
	set := devlog.Set{}
	if _, err := getJSON(tx, convDirPrefix+conv, &set); err != nil {
		return nil, err
	}
	return set, nil
}

// ingest добавляет проверенную запись в глобальный журнал. Раздвоение сохраняется как доказательство.
func ingest(tx ports.WriteTx, e devlog.Entry) error {
	g, found, err := readGlobal(tx, e.Account)
	if err != nil {
		return err
	}
	oldGenesis := append([]byte(nil), g.State.Genesis...)
	n, res, err := g.State.Apply(e)
	switch {
	case errors.Is(err, devlog.ErrDuplicate), errors.Is(err, devlog.ErrStale):
		return nil
	case errors.Is(err, devlog.ErrConflict):
		if len(g.Evidence) == 0 {
			g.Evidence = []devlog.Entry{conflicting(g, e), e}
			if err := putJSON(tx, globalPrefix+e.Account, g); err != nil {
				return err
			}
		}
		return ErrDirectoryConflict
	case err != nil:
		return err
	}
	if res.Reset {
		g.Entries = nil
	}
	g.State = n
	g.Entries = append(g.Entries, e)
	switch {
	case !found:
		// Первое знакомство: закрепление без вопросов (TOFU). Личность не проверена — Verified не ставится.
		g.Pinned, g.PinnedGen = append([]byte(nil), n.Genesis...), n.Gen
	case res.Reset && res.Linked && bytes.Equal(g.Pinned, oldGenesis): // genesis содержит номер поколения
		// Новое поколение подписано ключом восстановления закреплённого поколения (ADR-149 §2): его выпустил
		// владелец этого ключа. Закрепляется автоматически, с уведомлением (Changed).
		g.Pinned, g.PinnedGen, g.Changed = append([]byte(nil), n.Genesis...), n.Gen, true
	case res.Reset:
		// Без связи с закреплённым поколением (ключ восстановления утрачен — или это подмена сервером и
		// провайдером входа): неотличимо, поэтому не принимается само. Отправка ждёт решения пользователя
		// (AcceptChange); откат на прежнее поколение devlog отвергает (ErrStale).
		g.Changed = true
	}
	return putJSON(tx, globalPrefix+e.Account, g)
}

// conflicting — запись цепочки g на месте e.
func conflicting(g globalRec, e devlog.Entry) devlog.Entry {
	for _, x := range g.Entries {
		if x.Gen == e.Gen && x.Seq == e.Seq {
			return x
		}
	}
	return devlog.Entry{}
}

// ── журнал: своё устройство ────────────────────────────────────────────

// IngestJournal проверяет и добавляет записи журналов (ответ 1311 или переданные иначе). Первый genesis аккаунта
// закрепляется. Раздвоение — ErrDirectoryConflict, доказательство сохраняется. Записи, не продолжающие
// известную цепочку, — ошибка devlog; уже применённые — без ошибки.
func (s *Service) IngestJournal(ctx context.Context, entries []devlog.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var conflict error
	err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		for _, e := range entries {
			if err := ingest(tx, e); errors.Is(err, ErrDirectoryConflict) {
				conflict = err
			} else if err != nil {
				return err
			}
		}
		return s.noteOwnGen(tx)
	})
	if err != nil {
		return err
	}
	return conflict
}

// Journal — проверенный журнал аккаунта (состояние и записи текущего поколения).
func (s *Service) Journal(ctx context.Context, acct string) (devlog.State, []devlog.Entry, error) {
	var g globalRec
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		var err error
		g, _, err = readGlobal(tx, acct)
		return err
	})
	return g.State, g.Entries, err
}

// SafetyCode — код безопасности аккаунта по проверенному журналу (сверить с собеседником вне сервера).
func (s *Service) SafetyCode(ctx context.Context, acct string) (string, error) {
	st, _, err := s.Journal(ctx, acct)
	return st.SafetyCode(), err
}

// VerifyAccount — пользователь сверил код безопасности: текущий genesis аккаунта закрепляется (в том числе после
// сброса).
func (s *Service) VerifyAccount(ctx context.Context, acct, code string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		g, found, err := readGlobal(tx, acct)
		if err != nil {
			return err
		}
		if !found || g.State.SafetyCode() != code || len(g.Evidence) > 0 {
			return ErrAccountUnverified
		}
		g.Pinned, g.PinnedGen, g.Verified, g.Changed = append([]byte(nil), g.State.Genesis...), g.State.Gen, true, false
		return putJSON(tx, globalPrefix+acct, g)
	})
}

// AcceptChange — пользователь принял новые ключи аккаунта (новое поколение журнала) без независимой проверки:
// поколение закрепляется, отметка «проверено» снимается, уведомление — тоже. Раздвоенный журнал принять нельзя.
func (s *Service) AcceptChange(ctx context.Context, acct string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		g, found, err := readGlobal(tx, acct)
		if err != nil {
			return err
		}
		if !found || len(g.Evidence) > 0 {
			return ErrDirectoryConflict
		}
		if g.State.Gen != g.PinnedGen || !bytes.Equal(g.Pinned, g.State.Genesis) {
			g.Pinned, g.PinnedGen, g.Verified = append([]byte(nil), g.State.Genesis...), g.State.Gen, false
		}
		g.Changed = false
		return putJSON(tx, globalPrefix+acct, g)
	})
}

func (s *Service) device() (Device, error) {
	if s.dev == nil {
		return Device{}, ErrNoDevice
	}
	return *s.dev, nil
}

// signEntry подписывает запись ключом своего устройства.
func (s *Service) signEntry(ctx context.Context, e devlog.Entry) (devlog.Entry, error) {
	d, err := s.device()
	if err != nil {
		return devlog.Entry{}, err
	}
	return devlog.Sign(e, func(b []byte) ([]byte, error) { return d.Sign(ctx, b) })
}

// ownNext — заготовка следующей записи своего журнала. Локально не применяется: запись становится частью журнала,
// когда её примет сервер (1310) и она вернётся через IngestJournal, — иначе локальная цепочка разошлась бы с
// серверной при одновременных записях двух устройств.
func (s *Service) ownNext(ctx context.Context, op, device string) (devlog.Entry, error) {
	d, err := s.device()
	if err != nil {
		return devlog.Entry{}, err
	}
	st, _, err := s.Journal(ctx, d.Account)
	if err != nil {
		return devlog.Entry{}, err
	}
	if st.Empty() {
		return devlog.Entry{}, ErrDirectoryBehind
	}
	return st.Next(op, device, d.ID), nil
}

// NewJournal — genesis своего аккаунта (первое устройство, или сброс после восстановления — поколение gen).
//
// С ключом восстановления (ADR-149 §2) genesis несёт его открытую часть, а новое поколение (gen > 1) связывается
// с предыдущим: ссылка на его genesis и подпись ключом восстановления, если это тот же ключ, что в предыдущем
// поколении. Без ключа — поколение без связи: собеседники его сами не примут.
func (s *Service) NewJournal(ctx context.Context, gen uint32) (devlog.Entry, error) {
	d, err := s.device()
	if err != nil {
		return devlog.Entry{}, err
	}
	if s.rec == nil {
		return s.signEntry(ctx, devlog.Genesis(d.Account, gen, d.ID, d.PublicKey))
	}
	var link []byte
	prev, _, err := s.Journal(ctx, d.Account)
	if err != nil {
		return devlog.Entry{}, err
	}
	if gen > 1 && !prev.Empty() && prev.Gen == gen-1 && bytes.Equal(prev.Recovery, s.rec.PublicKey) {
		link = prev.Genesis
	}
	e, err := s.signEntry(ctx, devlog.GenesisWithRecovery(d.Account, gen, d.ID, d.PublicKey, s.rec.PublicKey, link))
	if err != nil || link == nil {
		return e, err
	}
	if e.LinkSig, err = s.rec.Sign(ctx, e.LinkInput()); err != nil {
		return devlog.Entry{}, err
	}
	return e, nil
}

// ApproveDevice — запись add: своё устройство подтверждает новое с ключом key. Вызывающий обязан до этого
// сверить код подтверждения регистрации (ADR-140): он выводится из этого ключа.
func (s *Service) ApproveDevice(ctx context.Context, device string, key []byte) (devlog.Entry, error) {
	e, err := s.ownNext(ctx, devlog.OpAdd, device)
	if err != nil {
		return devlog.Entry{}, err
	}
	e.Key = append([]byte(nil), key...)
	return s.signEntry(ctx, e)
}

// RevokeDevice — запись revoke.
func (s *Service) RevokeDevice(ctx context.Context, device string) (devlog.Entry, error) {
	e, err := s.ownNext(ctx, devlog.OpRevoke, device)
	if err != nil {
		return devlog.Entry{}, err
	}
	return s.signEntry(ctx, e)
}

// BindMLSKey — запись mls: своё устройство привязывает свой ключ подписи MLS.
func (s *Service) BindMLSKey(ctx context.Context) (devlog.Entry, error) {
	d, err := s.device()
	if err != nil {
		return devlog.Entry{}, err
	}
	var e devlog.Entry
	s.mu.Lock()
	err = s.update(ctx, func(op *opStore, tx ports.WriteTx) error {
		g, found, err := readGlobal(tx, d.Account)
		if err != nil {
			return err
		}
		current, active := g.State.Active(d.ID)
		if !found || !active {
			return ErrDirectoryBehind
		}
		if len(current.MLS) == 0 {
			if init, ok := s.engine.(IdentityProvisioner); ok {
				if err := init.ProvisionIdentity(op); err != nil {
					return err
				}
			}
		}
		e = g.State.Next(devlog.OpMLS, d.ID, d.ID)
		e.MLS, err = s.engine.SigningKey(ctx, op)
		if err != nil {
			return err
		}
		if len(current.MLS) != 0 && !bytes.Equal(current.MLS, e.MLS) {
			return ErrMLSIdentityMismatch
		}
		return nil
	})
	s.mu.Unlock()
	if err != nil {
		return devlog.Entry{}, err
	}
	return s.signEntry(ctx, e)
}

// MLSKey reads the existing MLS signing key without creating an identity.
func (s *Service) MLSKey(ctx context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var k []byte
	err := s.update(ctx, func(op *opStore, _ ports.WriteTx) error {
		var err error
		k, err = s.engine.SigningKey(ctx, op)
		return err
	})
	return k, err
}

// ── справочник группы ──────────────────────────────────────────────────

// RelayNeeded — записи глобального журнала, которых нет в справочнике группы: для аккаунтов участников и
// дополнительно названных (тех, кого добавляют). Передать в поток по порядку (1308).
func (s *Service) RelayNeeded(ctx context.Context, conv string, accounts ...string) ([]devlog.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []devlog.Entry
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		set, err := readConvDir(tx, conv)
		if err != nil {
			return err
		}
		accts := map[string]bool{}
		for _, a := range accounts {
			accts[a] = true
		}
		if d, err := s.device(); err == nil {
			accts[d.Account] = true
		}
		ms, err := s.engine.MemberKeys(ctx, &opStore{ctx: ctx, s: s, tx: tx, writes: map[string][]byte{}}, c.GroupID)
		if err != nil {
			return err
		}
		for _, m := range ms {
			if a, _, ok := ParseIdentity(m.Identity); ok {
				accts[a] = true
			}
		}
		names := make([]string, 0, len(accts))
		for a := range accts {
			names = append(names, a)
		}
		sort.Strings(names)
		for _, a := range names {
			g, _, err := readGlobal(tx, a)
			if err != nil {
				return err
			}
			have := set[a]
			for _, e := range g.Entries {
				if have.Empty() || e.Gen > have.Gen || (e.Gen == have.Gen && e.Seq > have.Seq) {
					out = append(out, e)
				}
			}
		}
		return nil
	})
	return out, err
}

// ReceiveDir — запись журнала на месте seq потока группы. Сворачивается в справочник группы, если продолжает
// его; иначе занимает место без изменений (ErrRejected). Проверенная запись попадает и в глобальный журнал.
func (s *Service) ReceiveDir(ctx context.Context, conv string, seq uint64, raw []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var rejected error
	err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if err := claimAppliedEvent(tx, conv, &c, seq, eventDigest("dir", raw, BindingContext{})); err != nil {
			return err
		}
		c.Seq = seq
		set, err := readConvDir(tx, conv)
		if err != nil {
			return err
		}
		e, err := devlog.Unmarshal(raw)
		var n devlog.State
		if err == nil {
			n, _, err = set[e.Account].Apply(e)
		}
		if err != nil {
			rejected = fmt.Errorf("%w: %w", ErrInvalidMessage, err)
			c.Rejected++
			return writeConv(tx, conv, c)
		}
		set[e.Account] = n
		if err := putJSON(tx, convDirPrefix+conv, set); err != nil {
			return err
		}
		if err := ingest(tx, e); err != nil && !errors.Is(err, ErrDirectoryConflict) && !errors.Is(err, devlog.ErrNotNext) {
			return err
		}
		return writeConv(tx, conv, c)
	})
	if err != nil {
		return err
	}
	if rejected != nil {
		return rejectedError{cause: rejected}
	}
	return nil
}

// Directory — справочник группы разговора.
func (s *Service) Directory(ctx context.Context, conv string) (devlog.Set, error) {
	var set devlog.Set
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		var err error
		set, err = readConvDir(tx, conv)
		return err
	})
	return set, err
}

// membersValid — все участники — действующие устройства справочника группы с ключом из записи mls.
func membersValid(set devlog.Set, ms []Member) bool {
	for _, m := range ms {
		if authorize(set, m.Identity, m.Key) != nil {
			return false
		}
	}
	return true
}

// accountPolicy — локальные основания не отправлять: раздвоение, аккаунт не подтверждён пользователем (в том числе
// после сброса), справочник группы позади известного журнала. На применимость входящих сообщений не влияет.
func (s *Service) accountPolicy(tx ports.ReadTx, set devlog.Set, accounts []string) error {
	for _, a := range accounts {
		g, found, err := readGlobal(tx, a)
		if err != nil {
			return err
		}
		have := set[a]
		if !found {
			if s.dev != nil && a != s.dev.Account {
				return ErrDirectoryBehind // журнала аккаунта ещё не видели: сначала получить его (Fetch)
			}
			continue
		}
		if len(g.Evidence) > 0 {
			return ErrDirectoryConflict // раньше «не подтверждён»: раздвоение — доказательство, а не недостаток
		}
		if err := s.ktProven(tx, a, g); err != nil {
			return err
		}
		if !s.trusted(a, g) {
			if s.dev != nil && a == s.dev.Account {
				return ErrMemberRevoked // своё устройство не действует в своём журнале
			}
			return ErrAccountChanged
		}
		if s.dev != nil && a == s.dev.Account {
			// Свой аккаунт: доверие — действующее в текущем поколении своё устройство (trusted), закрепление
			// поколений к нему не относится. Новое поколение после восстановления создаёт само это устройство, и
			// прежнее, закреплённое до восстановления, — не основание для отказа (найдено проверкой на устройстве).
			if have.Gen == g.State.Gen && !have.Empty() && !bytes.Equal(have.Genesis, g.State.Genesis) {
				return ErrDirectoryConflict
			}
		} else {
			if have.Gen == g.PinnedGen && !have.Empty() && !bytes.Equal(have.Genesis, g.Pinned) {
				return ErrDirectoryConflict
			}
			if have.Gen > g.PinnedGen || g.State.Gen > g.PinnedGen {
				return ErrAccountChanged
			}
		}
		if have.Gen < g.State.Gen || (have.Gen == g.State.Gen && have.Seq < g.State.Seq) {
			return ErrDirectoryBehind
		}
		if have.Gen == g.State.Gen && have.Seq < uint64(len(g.State.Log)) && !bytes.Equal(have.Head, g.State.Log[have.Seq]) {
			return ErrDirectoryConflict
		}
	}
	return nil
}

// trusted — с аккаунтом можно переписываться: чужой — текущее поколение закреплено (первое знакомство, принятая
// смена или независимая проверка) и журнал не раздвоен; свой — в нём действует это устройство со своим ключом
// (genesis или подтверждение кодом ADR-140). Независимая проверка личности (Verified) сюда не входит.
func (s *Service) trusted(acct string, g globalRec) bool {
	if s.dev != nil && acct == s.dev.Account {
		d, ok := g.State.Active(s.dev.ID)
		return ok && bytes.Equal(d.Key, s.dev.PublicKey)
	}
	return len(g.Evidence) == 0 && g.PinnedGen == g.State.Gen && bytes.Equal(g.Pinned, g.State.Genesis)
}

// AccountTrust — состояние доверия к аккаунту для интерфейса (ADR-148 §4). Два разных свойства:
// Trusted — сквозное шифрование с аккаунтом установлено (ключи из подписанного закреплённого журнала);
// Verified — личность независимо проверена пользователем (сверка кода).
type AccountTrust struct {
	Code     string // код безопасности текущего поколения
	Gen      uint32
	Trusted  bool // можно переписываться
	Verified bool // личность проверена независимо (свой аккаунт — по своему устройству)
	Changed  bool // ключи сменились (восстановление аккаунта), уведомление не снято
	Blocked  bool // смена ключей у проверенного аккаунта: отправка ждёт AcceptChange
	Conflict bool // журнал раздвоен: переписка остановлена
	Pending  bool // журнал ещё не доказан журналом прозрачности (ADR-149 §3): отправка ждёт, Trusted — нет
}

// Trust — состояние доверия к аккаунту по проверенному журналу.
func (s *Service) Trust(ctx context.Context, acct string) (AccountTrust, error) {
	var t AccountTrust
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		g, found, err := readGlobal(tx, acct)
		if err != nil || !found {
			return err
		}
		own := s.dev != nil && acct == s.dev.Account
		tr := s.trusted(acct, g)
		t = AccountTrust{Code: g.State.SafetyCode(), Gen: g.State.Gen, Trusted: tr,
			Verified: tr && (own || g.Verified), Changed: g.Changed && !own,
			Blocked: !own && len(g.Evidence) == 0 && !tr, Conflict: len(g.Evidence) > 0}
		switch err := s.ktProven(tx, acct, g); {
		case errors.Is(err, ErrTransparency):
			t.Conflict = true
		case errors.Is(err, ErrNotTransparent):
			t.Pending = true
			t.Trusted, t.Verified = false, false
		case err != nil:
			return err
		}
		if t.Conflict {
			t.Trusted, t.Verified, t.Blocked, t.Pending = false, false, false, false
		}
		return nil
	})
	if err != nil {
		return AccountTrust{}, err
	}
	return t, nil
}

func accountsOf(ms []Member) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range ms {
		if a, _, ok := ParseIdentity(m.Identity); ok && !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	sort.Strings(out)
	return out
}

// ── контрольные точки ──────────────────────────────────────────────────

// Checkpoint — подписанное утверждение устройства о своей эпохе группы (ADR-147 §4).
type Checkpoint struct {
	GroupID  []byte `json:"g"`
	Epoch    uint64 `json:"e"`
	Seq      uint64 `json:"s"` // mls_seq Commit, начавшего эпоху (или Welcome)
	Auth     []byte `json:"a"` // H(epoch_authenticator)
	Dir      []byte `json:"d"` // хеш справочника группы на этом месте
	Identity []byte `json:"i"`
	// KT — голова журнала прозрачности, которую видит отправитель; KTX — найденное им противоречие голов
	// (ADR-149 §3). Подписаны сервером; подпись точки связывает их с отправителем.
	KT  *kt.Head  `json:"t,omitempty"`
	KTX []kt.Head `json:"tx,omitempty"`
	Sig []byte    `json:"x"`
}

func (c Checkpoint) tbs() []byte {
	var b bytes.Buffer
	b.WriteString(checkpointVers)
	for _, v := range [][]byte{c.GroupID, c.Auth, c.Dir, c.Identity} {
		_ = binary.Write(&b, binary.BigEndian, uint32(len(v)))
		b.Write(v)
	}
	_ = binary.Write(&b, binary.BigEndian, c.Epoch)
	_ = binary.Write(&b, binary.BigEndian, c.Seq)
	if c.KT != nil || len(c.KTX) > 0 {
		heads, _ := json.Marshal(struct {
			KT  *kt.Head  `json:"t"`
			KTX []kt.Head `json:"tx"`
		}{c.KT, c.KTX})
		_ = binary.Write(&b, binary.BigEndian, uint32(len(heads)))
		b.Write(heads)
	}
	return b.Bytes()
}

func (c Checkpoint) verify(set devlog.Set) bool {
	acct, dev, ok := ParseIdentity(c.Identity)
	if !ok {
		return false
	}
	d, ok := set[acct].Active(dev)
	if !ok || len(d.MLS) == 0 {
		return false
	}
	k, err := x509.ParsePKIXPublicKey(d.MLS)
	if err != nil {
		return false
	}
	pk, ok := k.(*ecdsa.PublicKey)
	if !ok {
		return false
	}
	h := sha256.Sum256(c.tbs())
	return ecdsa.VerifyASN1(pk, h[:], c.Sig)
}

// EpochMark — своя эпоха в истории.
type EpochMark struct {
	Epoch uint64 `json:"e"`
	Seq   uint64 `json:"s"`
	Auth  []byte `json:"a"`
	Dir   []byte `json:"d"`
}

// PeerMark — последний вердикт по точкам другого устройства.
type PeerMark struct {
	Epoch uint64 `json:"e"`
	Agree bool   `json:"ok"`
}

// mark — своя эпоха после применения на месте seq: в историю и в исходящие точки.
func (s *Service) mark(ctx context.Context, op *opStore, tx ports.WriteTx, conv string, c *ConvState, set devlog.Set, seq uint64) error {
	ep, auth, err := s.engine.Authenticator(ctx, op, c.GroupID)
	if err != nil {
		return err
	}
	m := EpochMark{Epoch: ep, Seq: seq, Auth: auth, Dir: set.Digest()}
	c.History = append(c.History, m)
	if len(c.History) > historyLimit {
		c.History = c.History[len(c.History)-historyLimit:]
	}
	if s.dev == nil {
		return nil
	}
	cp := Checkpoint{GroupID: c.GroupID, Epoch: ep, Seq: seq, Auth: auth, Dir: m.Dir, Identity: Identity(s.dev.Account, s.dev.ID)}
	if s.ktKey != nil {
		var h kt.Head
		if found, err := getJSON(tx, ktHeadKey, &h); err != nil {
			return err
		} else if found {
			cp.KT = &h
		}
		var ev KTEvidence
		if found, err := getJSON(tx, ktEvidKey, &ev); err != nil {
			return err
		} else if found {
			cp.KTX = []kt.Head{ev.A, ev.B}
		}
	}
	if cp.Sig, err = s.engine.Sign(ctx, op, cp.tbs()); err != nil {
		return err
	}
	var out []Checkpoint
	if _, err := getJSON(tx, cpOutPrefix+conv, &out); err != nil {
		return err
	}
	return putJSON(tx, cpOutPrefix+conv, append(out, cp))
}

// PendingCheckpoints — свои точки, не отправленные серверу (1309), по порядку.
func (s *Service) PendingCheckpoints(ctx context.Context, conv string) ([][]byte, error) {
	var out []Checkpoint
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		_, err := getJSON(tx, cpOutPrefix+conv, &out)
		return err
	})
	var raw [][]byte
	for _, c := range out {
		b, _ := json.Marshal(c)
		raw = append(raw, b)
	}
	return raw, err
}

// CheckpointsSent — сервер принял первые n точек.
func (s *Service) CheckpointsSent(ctx context.Context, conv string, n int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		var out []Checkpoint
		if _, err := getJSON(tx, cpOutPrefix+conv, &out); err != nil {
			return err
		}
		if n > len(out) {
			n = len(out)
		}
		return putJSON(tx, cpOutPrefix+conv, out[n:])
	})
}

// ReceiveCheckpoint — точка другого устройства на месте seq. Проверяется подпись по справочнику группы и
// сравнивается со своей историей; вердикт сохраняется. Неподписанное или чужой группы — место без изменений.
func (s *Service) ReceiveCheckpoint(ctx context.Context, conv string, seq uint64, raw []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var rejected error
	err := s.update(ctx, func(op *opStore, tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if err := claimAppliedEvent(tx, conv, &c, seq, eventDigest("cp", raw, BindingContext{})); err != nil {
			return err
		}
		c.Seq = seq
		set, err := readConvDir(tx, conv)
		if err != nil {
			return err
		}
		var cp Checkpoint
		if json.Unmarshal(raw, &cp) != nil || !bytes.Equal(cp.GroupID, c.GroupID) || !cp.verify(set) {
			rejected = fmt.Errorf("%w: checkpoint", ErrInvalidMessage)
			c.Rejected++
			return writeConv(tx, conv, c)
		}
		if s.dev != nil && bytes.Equal(cp.Identity, Identity(s.dev.Account, s.dev.ID)) {
			return writeConv(tx, conv, c)
		}
		heads := cp.KTX
		if cp.KT != nil {
			heads = append(heads, *cp.KT)
		}
		if err := s.ktGossip(tx, heads...); err != nil {
			return err
		}
		if len(cp.KTX) == 2 && s.ktKey != nil && kt.Equivocation(s.ktKey, cp.KTX[0], cp.KTX[1]) {
			// Самодостаточное доказательство (одна подпись сервера, один размер, разные корни) — принимается сразу.
			if v, err := tx.Get(Namespace, []byte(ktEvidKey)); err != nil || len(v) == 0 {
				if err := putJSON(tx, ktEvidKey, KTEvidence{A: cp.KTX[0], B: cp.KTX[1]}); err != nil {
					return err
				}
			}
		}
		cur, err := s.engine.Epoch(ctx, op, c.GroupID)
		if err != nil {
			return err
		}
		verdict, known := judge(c.History, cur, cp)
		if known {
			if c.Peers == nil {
				c.Peers = map[string]PeerMark{}
			}
			if p, ok := c.Peers[string(cp.Identity)]; !ok || cp.Epoch >= p.Epoch {
				c.Peers[string(cp.Identity)] = PeerMark{Epoch: cp.Epoch, Agree: verdict}
			}
		}
		if !c.Confirmed {
			ms, err := s.engine.MemberKeys(ctx, op, c.GroupID)
			if err != nil {
				return err
			}
			c.Confirmed = confirmed(c, ms, s.self())
		}
		return writeConv(tx, conv, c)
	})
	if err != nil {
		return err
	}
	if rejected != nil {
		return rejectedError{cause: rejected}
	}
	return nil
}

// judge — согласие точки с историей. Эпоха больше нашей при строгом порядке — подписанное расхождение;
// эпоха старше истории — без вердикта.
func judge(hist []EpochMark, cur uint64, cp Checkpoint) (agree, known bool) {
	if cp.Epoch > cur {
		return false, true
	}
	for _, m := range hist {
		if m.Epoch == cp.Epoch {
			return m.Seq == cp.Seq && bytes.Equal(m.Auth, cp.Auth) && bytes.Equal(m.Dir, cp.Dir), true
		}
	}
	return false, false
}

func (s *Service) self() []byte {
	if s.dev == nil {
		return nil
	}
	return Identity(s.dev.Account, s.dev.ID)
}

// confirmed — правило ADR-147 §4: от каждого аккаунта группы (от своего — если в группе есть другие его
// устройства) согласие хотя бы одного устройства не раньше эпохи вступления, и ни одного расхождения.
func confirmed(c ConvState, ms []Member, self []byte) bool {
	byAcct := map[string]bool{}
	agreed := map[string]bool{}
	for _, m := range ms {
		if bytes.Equal(m.Identity, self) {
			continue
		}
		a, _, _ := ParseIdentity(m.Identity)
		byAcct[a] = true
		if p, ok := c.Peers[string(m.Identity)]; ok && p.Agree && p.Epoch >= c.JoinEpoch {
			agreed[a] = true
		}
	}
	for _, m := range ms {
		if p, ok := c.Peers[string(m.Identity)]; ok && !p.Agree {
			return false // вердикты только текущих участников: удалённое устройство ничего не решает
		}
	}
	for a := range byAcct {
		if !agreed[a] {
			return false
		}
	}
	return true
}

// isolated — есть расхождения и нет согласия ни одного устройства другого аккаунта (если других аккаунтов в
// группе нет — других своих устройств).
func isolated(c ConvState, ms []Member, self []byte) bool {
	disagree := false
	for _, m := range ms {
		if p, ok := c.Peers[string(m.Identity)]; ok && !p.Agree {
			disagree = true
		}
	}
	if !disagree {
		return false
	}
	own, _, _ := ParseIdentity(self)
	others := false
	for _, m := range ms {
		if a, _, _ := ParseIdentity(m.Identity); a != own {
			others = true
		}
	}
	for _, m := range ms {
		if bytes.Equal(m.Identity, self) {
			continue
		}
		a, _, _ := ParseIdentity(m.Identity)
		if others && a == own {
			continue
		}
		if p, ok := c.Peers[string(m.Identity)]; ok && p.Agree {
			return false
		}
	}
	return true
}

// Health — состояние согласованности группы для приложения.
type Health struct {
	Confirmed bool
	Isolated  bool
	// Divergent — устройства, чьи последние точки расходятся с нашей веткой (подписанное доказательство).
	Divergent []string
}

// Health — подтверждена ли группа, изолирована ли, с кем расхождение.
func (s *Service) Health(ctx context.Context, conv string) (Health, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var h Health
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		ms, err := s.engine.MemberKeys(ctx, &opStore{ctx: ctx, s: s, tx: tx, writes: map[string][]byte{}}, c.GroupID)
		if err != nil {
			return err
		}
		h.Confirmed, h.Isolated = c.Confirmed, isolated(c, ms, s.self())
		for _, m := range ms {
			if p, ok := c.Peers[string(m.Identity)]; ok && !p.Agree {
				h.Divergent = append(h.Divergent, string(m.Identity))
			}
		}
		sort.Strings(h.Divergent)
		return nil
	})
	return h, err
}

// sendable — может ли клиент сейчас писать в группу. Commit проверяется отдельно (checkChange): удаление
// отозванного устройства должно оставаться возможным.
func (s *Service) sendable(ctx context.Context, op *opStore, tx ports.ReadTx, conv string, c ConvState) error {
	if !c.Confirmed {
		return ErrUnconfirmed
	}
	ms, err := s.engine.MemberKeys(ctx, op, c.GroupID)
	if err != nil {
		return err
	}
	if isolated(c, ms, s.self()) {
		return ErrIsolated
	}
	set, err := readConvDir(tx, conv)
	if err != nil {
		return err
	}
	if err := s.accountPolicy(tx, set, accountsOf(ms)); err != nil {
		return err
	}
	if !membersValid(set, ms) {
		return ErrMemberRevoked
	}
	return nil
}

// checkChange — Commit можно выпускать: группа подтверждена и не изолирована, справочник группы не позади
// известного журнала, а участники ПОСЛЕ Commit (ms) все действующие по справочнику группы.
func (s *Service) checkChange(ctx context.Context, op *opStore, tx ports.ReadTx, conv string, c ConvState, after []Member) error {
	if !c.Confirmed {
		return ErrUnconfirmed
	}
	before, err := s.engine.MemberKeys(ctx, op, c.GroupID)
	if err != nil {
		return err
	}
	if isolated(c, before, s.self()) {
		return ErrIsolated
	}
	set, err := readConvDir(tx, conv)
	if err != nil {
		return err
	}
	if err := s.accountPolicy(tx, set, accountsOf(after)); err != nil {
		return err
	}
	if !membersValid(set, after) {
		return ErrDirectoryBehind
	}
	return nil
}
