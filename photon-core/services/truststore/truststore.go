// Package truststore — хранение состояния доверия к серверу клиента Core (ADR «Доверие к серверу»
// §4.7). Формат записи и правила — те же, что у ENGRAM Android (TrustStore.kt): атомарная и только
// монотонная запись, строгое чтение с проверкой консистентности, сброс к базовому статусу сборки при
// повреждении с признаком reset_pending.
//
// Хранилище — namespace ports.Storage (инстанс с storage) или файл (desktop без хранилища), §4.7.
package truststore

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/wiloris/photon/photon-core/servertrust"
)

// Format — формат записи состояния (ADR-133 §4.7) в пространстве имён Photon (ADR-141); пишется только он.
const Format = "photon-server-trust-state/1"

// LegacyFormat — прежнее имя того же формата (ADR-141, переходный этап): запись, сделанная до перехода,
// читается; следующее сохранение пишет её уже как Format. Поля и правила те же.
const LegacyFormat = "engram-server-trust-state/1"

// Backend — где лежат запись состояния и маркер «хранилище создано».
type Backend interface {
	// Load — запись (nil, если нет) и наличие маркера.
	Load() (state []byte, marker bool, err error)
	// Save атомарно заменяет запись.
	Save(state []byte) error
	// SaveMarker записывает маркер (идемпотентно).
	SaveMarker() error
	// Quarantine сохраняет повреждённую запись для разбирательства (не удаляет).
	Quarantine(state []byte) error
}

// Loaded — результат открытия.
type Loaded struct {
	State        servertrust.State
	ResetPending bool
	ResetReason  string // не пусто — состояние сброшено при этом открытии
}

// Store — открытое хранилище. Безопасен для параллельного использования.
type Store struct {
	b        Backend
	mu       sync.Mutex
	cur      servertrust.State
	pending  bool
	verifier *servertrust.Verifier
}

// ErrNotMonotone — попытка записать состояние, уменьшающее накопленное.
var ErrNotMonotone = errors.New("truststore: немонотонное состояние")

// Open читает состояние (или создаёт начальное) и применяет базовый статус сборки, если он новее.
func Open(b Backend, v *servertrust.Verifier, baseline []byte, clock time.Time) (*Store, Loaded, error) {
	s := &Store{b: b, verifier: v}
	raw, marker, err := b.Load()
	if err != nil {
		return nil, Loaded{}, fmt.Errorf("truststore: чтение: %w", err)
	}
	withBaseline := func(st servertrust.State) servertrust.State {
		if baseline == nil {
			return st
		}
		res, ns := v.ApplyBaseline(st, baseline, clock)
		if res.Outcome == servertrust.Applied {
			return ns
		}
		return st
	}
	reset := func(reason string) (*Store, Loaded, error) {
		if raw != nil {
			if err := b.Quarantine(raw); err != nil {
				return nil, Loaded{}, fmt.Errorf("truststore: сохранить повреждённую запись: %w", err)
			}
		}
		st := withBaseline(servertrust.State{})
		if err := s.write(st, true); err != nil {
			return nil, Loaded{}, err
		}
		if err := b.SaveMarker(); err != nil {
			return nil, Loaded{}, fmt.Errorf("truststore: маркер: %w", err)
		}
		s.cur, s.pending = st, true
		return s, Loaded{State: st.Clone(), ResetPending: true, ResetReason: reason}, nil
	}
	if raw == nil {
		if marker {
			return reset("запись состояния пропала при наличии маркера")
		}
		st := withBaseline(servertrust.State{})
		if err := s.write(st, false); err != nil {
			return nil, Loaded{}, err
		}
		if err := b.SaveMarker(); err != nil {
			return nil, Loaded{}, fmt.Errorf("truststore: маркер: %w", err)
		}
		s.cur = st
		return s, Loaded{State: st.Clone()}, nil
	}
	st, rp, err := Decode(raw)
	if err != nil {
		return reset("повреждено: " + err.Error())
	}
	if !marker {
		if err := b.SaveMarker(); err != nil {
			return nil, Loaded{}, fmt.Errorf("truststore: маркер: %w", err)
		}
	}
	// Базовый статус новой сборки — только если новее (обновление приложения, §4.7).
	upd := withBaseline(st)
	if !upd.Equal(st) {
		if err := s.write(upd, rp); err != nil {
			return nil, Loaded{}, err
		}
	}
	s.cur, s.pending = upd, rp
	return s, Loaded{State: upd.Clone(), ResetPending: rp}, nil
}

// Commit записывает новое состояние. statusSeen — по проверенному соединению получен статус с исходом
// applied, replay или stale: снимает reset_pending. Немонотонное состояние — ErrNotMonotone.
func (s *Store) Commit(st servertrust.State, statusSeen bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !IsMonotone(s.cur, st) {
		return ErrNotMonotone
	}
	rp := s.pending && !statusSeen
	if st.Equal(s.cur) && rp == s.pending {
		return nil
	}
	if err := s.write(st, rp); err != nil {
		return err
	}
	s.cur, s.pending = st.Clone(), rp
	return nil
}

// ResetPending — состояние сброшено и статус с тех пор не получен.
func (s *Store) ResetPending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pending
}

func (s *Store) write(st servertrust.State, rp bool) error {
	if err := s.b.Save(Encode(st, rp)); err != nil {
		return fmt.Errorf("truststore: запись: %w", err)
	}
	return nil
}

// IsMonotone — b не уменьшает накопленное в a (как TrustStore.isMonotone на Android).
func IsMonotone(a, b servertrust.State) bool {
	if b.Version < a.Version {
		return false
	}
	for k := range a.Revoked {
		if !b.Revoked[k] {
			return false
		}
	}
	for k := range a.Distrusted {
		if !b.Distrusted[k] {
			return false
		}
	}
	if b.TFloor.Before(a.TFloor) || (!a.TFloor.IsZero() && b.TFloor.IsZero()) {
		return false
	}
	if b.MinLeafNotBefore.Before(a.MinLeafNotBefore) || (!a.MinLeafNotBefore.IsZero() && b.MinLeafNotBefore.IsZero()) {
		return false
	}
	return b.Version != a.Version || bytes.Equal(a.Payload, b.Payload)
}

// ── кодек (тот же вид, что Android TrustStore.encode/decode) ────────────

func q(s string) string { return strconv.Quote(s) }

func tm(t time.Time) string {
	if t.IsZero() {
		return "null"
	}
	return q(t.UTC().Truncate(time.Second).Format(time.RFC3339))
}

func list(set map[string]bool) string {
	ids := servertrust.Sorted(set)
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = q(id)
	}
	return "[" + joinComma(parts) + "]"
}

func joinComma(p []string) string {
	var b bytes.Buffer
	for i, s := range p {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(s)
	}
	return b.String()
}

// Encode — запись состояния.
func Encode(st servertrust.State, resetPending bool) []byte {
	return []byte(fmt.Sprintf(`{"format":%s,"version":%d,"payload_b64":%s,"revoked":%s,"distrusted":%s,"min_leaf_not_before":%s,"t_floor":%s,"reset_pending":%t}`+"\n",
		q(Format), st.Version, q(base64.StdEncoding.EncodeToString(st.Payload)), list(st.Revoked), list(st.Distrusted),
		tm(st.MinLeafNotBefore), tm(st.TFloor), resetPending))
}

var (
	reVersion = regexp.MustCompile(`^(0|[1-9][0-9]*)$`)
	reKeyID   = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)
	reTime    = regexp.MustCompile(`^"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"$`)
)

// Decode — строгое чтение и проверка консистентности; любое нарушение — ошибка (= повреждение).
func Decode(raw []byte) (servertrust.State, bool, error) {
	var st servertrust.State
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return st, false, fmt.Errorf("не JSON-объект: %v", err)
	}
	want := []string{"format", "version", "payload_b64", "revoked", "distrusted", "min_leaf_not_before", "t_floor", "reset_pending"}
	if len(obj) != len(want) {
		return st, false, fmt.Errorf("набор полей: %d вместо %d", len(obj), len(want))
	}
	for _, k := range want {
		if _, ok := obj[k]; !ok {
			return st, false, fmt.Errorf("нет поля %s", k)
		}
	}
	var format string
	if json.Unmarshal(obj["format"], &format) != nil || (format != Format && format != LegacyFormat) {
		return st, false, errors.New("формат")
	}
	vs := string(obj["version"])
	if !reVersion.MatchString(vs) {
		return st, false, fmt.Errorf("version %q", vs)
	}
	v, err := strconv.ParseUint(vs, 10, 64)
	if err != nil || v > servertrust.MaxVersion {
		return st, false, fmt.Errorf("version %q", vs)
	}
	st.Version = v
	var pb64 string
	if json.Unmarshal(obj["payload_b64"], &pb64) != nil {
		return st, false, errors.New("payload_b64")
	}
	payload, err := base64.StdEncoding.DecodeString(pb64)
	if err != nil || base64.StdEncoding.EncodeToString(payload) != pb64 {
		return st, false, errors.New("payload_b64 не каноничен")
	}
	if len(payload) > 0 {
		st.Payload = payload
	}
	set := func(name string) (map[string]bool, error) {
		var ids []string
		if json.Unmarshal(obj[name], &ids) != nil || ids == nil {
			return nil, fmt.Errorf("%s", name)
		}
		out := map[string]bool{}
		for _, id := range ids {
			if !reKeyID.MatchString(id) || out[id] {
				return nil, fmt.Errorf("%s: %q", name, id)
			}
			out[id] = true
		}
		if !sort.StringsAreSorted(ids) {
			return nil, fmt.Errorf("%s не упорядочен", name)
		}
		return out, nil
	}
	if st.Revoked, err = set("revoked"); err != nil {
		return st, false, err
	}
	if st.Distrusted, err = set("distrusted"); err != nil {
		return st, false, err
	}
	tval := func(name string) (time.Time, error) {
		r := obj[name]
		if string(r) == "null" {
			return time.Time{}, nil
		}
		if !reTime.Match(r) {
			return time.Time{}, fmt.Errorf("%s", name)
		}
		return time.Parse(time.RFC3339, string(r[1:len(r)-1]))
	}
	if st.MinLeafNotBefore, err = tval("min_leaf_not_before"); err != nil {
		return st, false, err
	}
	if st.TFloor, err = tval("t_floor"); err != nil {
		return st, false, err
	}
	var rp bool
	if json.Unmarshal(obj["reset_pending"], &rp) != nil || (string(obj["reset_pending"]) != "true" && string(obj["reset_pending"]) != "false") {
		return st, false, errors.New("reset_pending")
	}
	// Консистентность: payload есть ⇔ version > 0; payload разбирается, его версия совпадает, его отзывы
	// и min_leaf_not_before — накоплены. Иначе запись не могла получиться применением статусов.
	if (st.Version == 0) != (len(payload) == 0) {
		return st, false, errors.New("version/payload")
	}
	if st.Version > 0 {
		p, err := servertrust.ParsePayload(payload)
		if err != nil {
			return st, false, fmt.Errorf("payload: %v", err)
		}
		if p.Version != st.Version {
			return st, false, fmt.Errorf("версия payload %d ≠ %d", p.Version, st.Version)
		}
		for _, id := range p.RevokedIntermediates {
			if !st.Revoked[id] {
				return st, false, errors.New("отзывы payload не накоплены")
			}
		}
		for _, id := range p.DistrustedRoots {
			if !st.Distrusted[id] {
				return st, false, errors.New("недоверие payload не накоплено")
			}
		}
		if !p.MinLeafNotBefore.IsZero() && st.MinLeafNotBefore.Before(p.MinLeafNotBefore) {
			return st, false, errors.New("min_leaf_not_before")
		}
	}
	return st, rp, nil
}
