package e2ee

// Прозрачность ключей: клиент — полный аудитор журнала прозрачности (ADR-149 §3).
//
// Клиент проходит все листья журнала прозрачности после своего размера, сам пересчитывает корень и сверяет его с
// подписанной головой. Отсюда:
//   - согласованность — новая голова продолжает прежнюю (листья дописываются к своему дереву; откат — голова
//     меньше своей с другим корнем на её размере — доказательство);
//   - полнота — любой лист, который сервер внёс, клиент видел; скрыть запись от одних и показать другим в одной
//     истории нельзя;
//   - включение — запись журнала устройств, по которой клиент шифрует, обязана стоять листом на своём месте
//     (без этого отправка ждёт); две разные записи на одном месте журнала одного аккаунта — доказательство подмены
//     (так видна, в том числе, подмена первоначального журнала: настоящий genesis тоже стоит в журнале);
//   - журнал аккаунта позади журнала прозрачности (скрытый отзыв устройства, скрытое новое поколение) — отправка
//     ждёт, пока клиент не получит недостающее.
//
// Подписанные головы ходят в контрольных точках групп (подписаны ключами MLS участников): голова другого
// участника сверяется со своим деревом. Найденное противоречие — две подписанные головы — хранится и уходит в
// контрольных точках всех групп устройства; получатель перепроверяет его своим деревом.
//
// Предел: если сервер держит две группы клиентов в разных представлениях постоянно и у них нет ни одного общего
// разговора, противоречие не встретится (нужны внешние свидетели). Стоимость: O(рост журнала) на клиента.
//
// Ключи (не секрет):
//
//	kt/head                       — последняя проверенная голова
//	kt/range                      — своё компактное дерево
//	kt/l/<idx>                    — хеш листа (для корня на прежнем размере)
//	kt/p/<tag>/<gen>/<seq>        — хеш записи на месте
//	kt/top/<tag>                  — последнее место аккаунта
//	kt/dup/<tag>                  — две записи на одном месте (доказательство)
//	kt/x                          — противоречие голов (доказательство)
//	kt/g                          — головы из контрольных точек, ждущие сверки

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/kt"
	"github.com/wiloris/photon/photon-core/services/internal/ktstorage"
)

var (
	// ErrTransparency — журнал прозрачности доказывает подмену: сервер показал разные журналы (две несовместимые
	// подписанные головы) или две записи на одном месте журнала аккаунта. Отправка остановлена.
	ErrTransparency = fmt.Errorf("%w: transparency log", ErrDirectoryConflict)
	// ErrNotTransparent — запись журнала устройств ещё не видна в журнале прозрачности или журнал аккаунта позади
	// него: сначала синхронизировать журнал прозрачности и получить журнал аккаунта (KTUnproven).
	ErrNotTransparent = fmt.Errorf("%w: not in transparency log", ErrDirectoryBehind)
)

const (
	ktHeadKey   = "kt/head"
	ktRangeKey  = "kt/range"
	ktEvidKey   = "kt/x"
	ktGossipKey = "kt/g"
	ktGossipMax = 16
	ktOwnGenKey = "kt/own" // поколение своего журнала, в котором это устройство последний раз действовало
)

func ktLeafKey(i uint64) string { return fmt.Sprintf("kt/l/%020d", i) }
func ktPosKey(t kt.Tag, gen uint32, seq uint64) string {
	return fmt.Sprintf("kt/p/%s/%010d/%020d", hex.EncodeToString(t[:]), gen, seq)
}
func ktTopKey(t kt.Tag) string { return "kt/top/" + hex.EncodeToString(t[:]) }
func ktDupKey(t kt.Tag) string { return "kt/dup/" + hex.EncodeToString(t[:]) }

func ktMarkerPresent(tx ports.ReadTx, key string) (bool, error) {
	b, err := tx.Get(Namespace, []byte(key))
	if errors.Is(err, ports.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, ktstorage.ReadError(err)
	}
	return len(b) > 0, nil
}

// KTEvidence — противоречие подписанных голов: A — своя, B — несовместимая с ней (или с своим деревом).
type KTEvidence struct {
	A kt.Head `json:"a"`
	B kt.Head `json:"b"`
}

type ktTop struct {
	Gen uint32 `json:"g"`
	Seq uint64 `json:"s"`
}

type ktDup struct {
	Gen  uint32 `json:"g"`
	Seq  uint64 `json:"s"`
	A, B []byte
}

// KTEnabled — ключ прозрачности закреплён: записи журналов без доказательства не принимаются для отправки.
func (s *Service) KTEnabled() bool { return s.ktKey != nil }

// KTHead — последняя проверенная голова.
func (s *Service) KTHead(ctx context.Context) (kt.Head, error) {
	var h kt.Head
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		_, err := getJSON(tx, ktHeadKey, &h)
		return err
	})
	return h, err
}

// KTFetch — листья журнала прозрачности с номера from (сеть — у вызывающего).
type KTFetch func(ctx context.Context, from uint64, limit int) ([][]byte, error)

// KTSync сверяет подписанную голову h со своим деревом и дописывает листья до её размера. Голова меньше своей —
// сверка корня на её размере (старая голова — не ошибка); больше — листья дописываются, корень пересчитывается.
// Несовместимость — ErrTransparency, доказательство сохраняется.
func (s *Service) KTSync(ctx context.Context, h kt.Head, fetch KTFetch) error {
	if s.ktKey == nil {
		return nil
	}
	if err := h.Verify(s.ktKey); err != nil {
		return err
	}
	var mine kt.Head
	var r kt.Range
	var evid bool
	if err := s.st.View(ctx, func(tx ports.ReadTx) error {
		if _, err := getJSON(tx, ktHeadKey, &mine); err != nil {
			return err
		}
		if _, err := getJSON(tx, ktRangeKey, &r); err != nil {
			return err
		}
		var err error
		evid, err = ktMarkerPresent(tx, ktEvidKey)
		return err
	}); err != nil {
		return ktstorage.ReadError(err)
	}
	if evid {
		return ErrTransparency
	}
	if h.Size <= r.Size {
		root, err := s.ktRootAt(ctx, h.Size, r)
		if err != nil {
			return err
		}
		if !bytes.Equal(root, h.Root) {
			return s.ktContradiction(ctx, mine, h)
		}
		return nil
	}
	// Листья [r.Size, h.Size): в памяти до сверки корня, затем одной транзакцией.
	var leaves [][]byte
	next := r.Clone()
	for next.Size < h.Size {
		n := h.Size - next.Size
		if n > kt.MaxLeaves {
			n = kt.MaxLeaves
		}
		got, err := fetch(ctx, next.Size, int(n))
		if err != nil {
			return err
		}
		if len(got) == 0 || uint64(len(got)) > n {
			return fmt.Errorf("e2ee: transparency log: %d leaves at %d", len(got), next.Size)
		}
		for _, l := range got {
			if _, err := kt.ParseLeaf(l); err != nil {
				return s.ktContradiction(ctx, mine, h)
			}
			next.Append(kt.LeafHash(l))
			leaves = append(leaves, l)
		}
	}
	if !bytes.Equal(next.Root(), h.Root) {
		return s.ktContradiction(ctx, mine, h)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		var cur kt.Range
		if _, err := getJSON(tx, ktRangeKey, &cur); err != nil {
			return ktstorage.ReadError(err)
		}
		if cur.Size != r.Size {
			return nil // параллельная синхронизация уже дописала: следующая сверит заново
		}
		for i, raw := range leaves {
			l, _ := kt.ParseLeaf(raw)
			idx := r.Size + uint64(i)
			if err := tx.Put(Namespace, []byte(ktLeafKey(idx)), kt.LeafHash(raw)); err != nil {
				return fmt.Errorf("e2ee: storage write: %w", err)
			}
			if err := ktIndex(tx, l); err != nil {
				return err
			}
		}
		if err := putJSON(tx, ktRangeKey, next); err != nil {
			return err
		}
		return putJSON(tx, ktHeadKey, h)
	})
}

// ktIndex — место листа: хеш записи, последнее место аккаунта; другая запись на занятом месте — доказательство.
func ktIndex(tx ports.WriteTx, l kt.Leaf) error {
	pk := []byte(ktPosKey(l.Account, l.Gen, l.Seq))
	prev, err := tx.Get(Namespace, pk)
	switch {
	case err == nil && !bytes.Equal(prev, l.Entry[:]):
		if found, err := ktMarkerPresent(tx, ktDupKey(l.Account)); err != nil || found {
			return err // первое доказательство сохраняется
		}
		return putJSON(tx, ktDupKey(l.Account), ktDup{Gen: l.Gen, Seq: l.Seq, A: prev, B: l.Entry[:]})
	case err == nil:
		return nil
	case !errors.Is(err, ports.ErrNotFound):
		return ktstorage.ReadError(err)
	}
	if err := tx.Put(Namespace, pk, l.Entry[:]); err != nil {
		return fmt.Errorf("e2ee: storage write: %w", err)
	}
	var top ktTop
	found, err := getJSON(tx, ktTopKey(l.Account), &top)
	if err != nil {
		return ktstorage.ReadError(err)
	}
	if !found || l.Gen > top.Gen || (l.Gen == top.Gen && l.Seq > top.Seq) {
		return putJSON(tx, ktTopKey(l.Account), ktTop{Gen: l.Gen, Seq: l.Seq})
	}
	return nil
}

// ktRootAt — корень своего дерева на размере n ≤ r.Size.
func (s *Service) ktRootAt(ctx context.Context, n uint64, r kt.Range) ([]byte, error) {
	if n == r.Size {
		return r.Root(), nil
	}
	var acc kt.Range
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		for i := uint64(0); i < n; i++ {
			h, err := tx.Get(Namespace, []byte(ktLeafKey(i)))
			if err != nil {
				return fmt.Errorf("e2ee: transparency leaf %d: %w", i, err)
			}
			acc.Append(h)
		}
		return nil
	})
	return acc.Root(), ktstorage.ReadError(err)
}

// ktContradiction — голова b несовместима со своим деревом (своя голова a): доказательство сохраняется.
func (s *Service) ktContradiction(ctx context.Context, a, b kt.Head) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		if found, err := ktMarkerPresent(tx, ktEvidKey); err != nil || found {
			return err
		}
		return putJSON(tx, ktEvidKey, KTEvidence{A: a, B: b})
	}); err != nil {
		return err
	}
	return ErrTransparency
}

// KTContradiction — сохранённое противоречие голов (для контрольных точек); false — его нет.
func (s *Service) KTContradiction(ctx context.Context) (KTEvidence, bool, error) {
	var e KTEvidence
	var found bool
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		var err error
		found, err = getJSON(tx, ktEvidKey, &e)
		return err
	})
	return e, found, err
}

// ktGossip — головы из контрольной точки в очередь сверки. Только подписанные ключом прозрачности.
func (s *Service) ktGossip(tx ports.WriteTx, hs ...kt.Head) error {
	if s.ktKey == nil {
		return nil
	}
	var q []kt.Head
	if _, err := getJSON(tx, ktGossipKey, &q); err != nil {
		return err
	}
	for _, h := range hs {
		if h.Verify(s.ktKey) != nil {
			continue
		}
		dup := false
		for _, x := range q {
			dup = dup || (x.Size == h.Size && bytes.Equal(x.Root, h.Root))
		}
		if !dup && len(q) < ktGossipMax {
			q = append(q, h)
		}
	}
	return putJSON(tx, ktGossipKey, q)
}

// KTPendingHeads — головы других участников, ждущие сверки (KTSync каждой, затем KTHeadsChecked).
func (s *Service) KTPendingHeads(ctx context.Context) ([]kt.Head, error) {
	var q []kt.Head
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		_, err := getJSON(tx, ktGossipKey, &q)
		return err
	})
	return q, ktstorage.ReadError(err)
}

// KTHeadsChecked — первые n голов очереди сверены.
func (s *Service) KTHeadsChecked(ctx context.Context, n int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		var q []kt.Head
		if _, err := getJSON(tx, ktGossipKey, &q); err != nil {
			return ktstorage.ReadError(err)
		}
		if n > len(q) {
			n = len(q)
		}
		return putJSON(tx, ktGossipKey, q[n:])
	})
}

// ktProven — журнал аккаунта (текущее поколение) доказан журналом прозрачности: каждая запись на своём месте,
// за последней — ничего, противоречий нет.
func (s *Service) ktProven(tx ports.ReadTx, acct string, g globalRec) error {
	if s.ktKey == nil {
		return nil
	}
	if found, err := ktMarkerPresent(tx, ktEvidKey); err != nil {
		return err
	} else if found {
		return ErrTransparency
	}
	tag := kt.AccountTag(acct)
	if found, err := ktMarkerPresent(tx, ktDupKey(tag)); err != nil {
		return err
	} else if found {
		return ErrTransparency
	}
	for _, e := range g.Entries {
		h, err := tx.Get(Namespace, []byte(ktPosKey(tag, e.Gen, e.Seq)))
		switch {
		case errors.Is(err, ports.ErrNotFound):
			return ErrNotTransparent
		case err != nil:
			return ktstorage.ReadError(err)
		case !bytes.Equal(h, e.Hash()):
			return ErrTransparency // на месте записи в журнале прозрачности другая
		}
	}
	var top ktTop
	found, err := getJSON(tx, ktTopKey(tag), &top)
	if err != nil {
		return ktstorage.ReadError(err)
	}
	var last ktTop
	if n := len(g.Entries); n > 0 {
		last = ktTop{Gen: g.Entries[n-1].Gen, Seq: g.Entries[n-1].Seq}
	}
	if found && (top.Gen > last.Gen || (top.Gen == last.Gen && top.Seq > last.Seq)) {
		return ErrNotTransparent // журнал аккаунта позади журнала прозрачности
	}
	return nil
}

// KTUnproven — аккаунты из accts, чей журнал ещё не доказан журналом прозрачности (запись не видна или журнал
// позади): их журналы получить заново и синхронизировать журнал прозрачности.
func (s *Service) KTUnproven(ctx context.Context, accts []string) ([]string, error) {
	if s.ktKey == nil {
		return nil, nil
	}
	var out []string
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		for _, a := range accts {
			g, found, err := readGlobal(tx, a)
			if err != nil {
				return err
			}
			if !found {
				out = append(out, a)
				continue
			}
			switch err := s.ktProven(tx, a, g); {
			case errors.Is(err, ErrNotTransparent):
				out = append(out, a)
			case err == nil, errors.Is(err, ErrTransparency):
				// A known contradiction is not resolved by fetching another journal.
			default:
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, ktstorage.ReadError(err)
	}
	return out, nil
}

// noteOwnGen — поколение своего журнала, в котором действует это устройство.
func (s *Service) noteOwnGen(tx ports.WriteTx) error {
	if s.dev == nil {
		return nil
	}
	g, found, err := readGlobal(tx, s.dev.Account)
	if err != nil || !found {
		return err
	}
	if d, ok := g.State.Active(s.dev.ID); ok && bytes.Equal(d.Key, s.dev.PublicKey) {
		return putJSON(tx, ktOwnGenKey, g.State.Gen)
	}
	return nil
}

// Тревоги своего аккаунта (KTAlarm).
const (
	// AlarmEquivocation — сервер показывает разным участникам разные журналы.
	AlarmEquivocation = "equivocation"
	// AlarmImpersonation — на месте своего журнала стоит чужая запись: собеседникам показан подменённый журнал.
	AlarmImpersonation = "impersonation"
	// AlarmTaken — у аккаунта новое поколение журнала, созданное не этим устройством (восстановление доступа на
	// другом устройстве — или его подмена сервером вместе с провайдером входа).
	AlarmTaken = "taken"
)

// KTAlarm — угроза своему аккаунту по журналу прозрачности; "" — нет.
func (s *Service) KTAlarm(ctx context.Context) (string, error) {
	if s.ktKey == nil || s.dev == nil {
		return "", nil
	}
	var out string
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		if found, err := ktMarkerPresent(tx, ktEvidKey); err != nil {
			return err
		} else if found {
			out = AlarmEquivocation
			return nil
		}
		tag := kt.AccountTag(s.dev.Account)
		if found, err := ktMarkerPresent(tx, ktDupKey(tag)); err != nil {
			return err
		} else if found {
			out = AlarmImpersonation
			return nil
		}
		var own uint32
		if found, err := getJSON(tx, ktOwnGenKey, &own); err != nil || !found {
			return err
		}
		var top ktTop
		if _, err := getJSON(tx, ktTopKey(tag), &top); err != nil {
			return err
		}
		g, _, err := readGlobal(tx, s.dev.Account)
		if err != nil {
			return err
		}
		if top.Gen > own || g.State.Gen > own {
			out = AlarmTaken
		}
		return nil
	})
	return out, err
}
