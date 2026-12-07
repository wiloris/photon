// Package hashtags — приватный индекс тегов на устройстве (PHOTON_HASHTAGS_ARCHITECTURE.md §6, ADR-151).
//
// Индекс — одноразовая проекция авторитетного источника (расшифрованных сообщений E2EE): удаление проекции
// разрешает полную перестройку. Источник подставляет вызывающий (Source) и исполняет его в той же транзакции,
// что проекцию и чекпоинт. Пакет не знает ни E2EE, ни Feed, ни сети.
//
// На диске нет ни тегов, ни id разговоров: значения — AEAD ключом, выведенным из ключа состояния аккаунта;
// идентификаторы в ключах — HMAC-SHA-256 отдельным выведенным ключом. Файл bbolt сам не зашифрован.
package hashtags

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"

	rule "github.com/wiloris/photon/photon-core/hashtags"
	"github.com/wiloris/photon/photon-core/ports"
)

// Namespace — namespace проекции в хранилище инстанса (миграция v6 диспетчера).
const Namespace = "photon.hashtags"

const (
	// StepMessages — сообщений источника за шаг индексации; StepCleanup — строк очистки за шаг.
	StepMessages = 100
	StepCleanup  = 100
	// MaxSearchLimit, MaxSuggestLimit — пределы выдачи.
	MaxSearchLimit  = 100
	MaxSuggestLimit = 50
	// SuggestScanCap — предел перебора словаря подсказкой (ScannedCapped).
	SuggestScanCap = 20000
	// RelatedSample — вхождений тега, по которым считаются связанные теги; RelatedLimit — сколько выдать.
	RelatedSample = 200
	RelatedLimit  = 10
	maxRecord     = 16 << 10
	maxConvID     = 512
)

var (
	// ErrInvalid — неверный аргумент (пустой разговор, неверный предел, запрос — не тег).
	ErrInvalid = errors.New("hashtags: invalid argument")
	// ErrCursor — курсор не этого запроса, повреждён или устарел (перестроено поколение).
	ErrCursor = errors.New("hashtags: invalid cursor")
	// ErrCorrupt — запись проекции не расшифровывается или не совпадает со своим ключом.
	ErrCorrupt = errors.New("hashtags: corrupt projection record")
	// ErrClosed — Store закрыт.
	ErrClosed = errors.New("hashtags: closed")
)

// Message — сообщение источника: место и текст. Пустой текст (удалённое, непроверенное) тегов не даёт, но место
// учитывается.
type Message struct {
	Seq  uint64
	Text string
}

// Batch — ответ источника. Revision меняется при любом изменении сообщений разговора, Generation — когда
// изменилось уже проиндексированное (замена, вставка ниже известного) и проекцию нужно перестроить.
type Batch struct {
	Revision, Generation, After uint64
	More                        bool
	Messages                    []Message
}

// Source читает сообщения разговора строго после after, не больше limit, в транзакции проекции. limit=0 —
// только Revision/Generation.
type Source func(ctx context.Context, tx ports.ReadTx, after uint64, limit int) (Batch, error)

// Store — проекция одного аккаунта.
type Store struct {
	mu     sync.Mutex
	st     ports.Storage
	crypto ports.Crypto
	enc    ports.SymmetricKey
	mac    []byte
	scope  string
	closed bool
}

func scopeOf(account string) string {
	s := sha256.Sum256([]byte(account))
	return hex.EncodeToString(s[:])
}

// InvalidateLocal — в транзакции вызывающего снять контрольную запись проекции аккаунта: следующий New сотрёт
// её строки. Для сброса состояния E2EE и замены аккаунта (OnStateReset): источник обнуляет ревизии, и прежний
// чекпоинт иначе совпал бы с новым.
func InvalidateLocal(tx ports.WriteTx, account string) error {
	return tx.Delete(Namespace, []byte(scopeOf(account)+"/k"))
}

// New открывает проекцию аккаунта. Если контрольная запись отсутствует или не расшифровывается текущим ключом,
// прежние строки аккаунта стираются: проекция восполнима, данные источника не трогаются.
func New(ctx context.Context, st ports.Storage, crypto ports.Crypto, stateKey ports.SymmetricKey, account string) (*Store, error) {
	if st == nil || crypto == nil || len(stateKey) != 32 || account == "" || len(account) > 512 {
		return nil, ErrInvalid
	}
	scope := scopeOf(account)
	enc, err := crypto.DeriveKey(ctx, stateKey, "photon/hashtags/v1/enc/"+scope)
	if err != nil || len(enc) != 32 {
		return nil, fmt.Errorf("hashtags: derive key: %w", err)
	}
	mac, err := crypto.DeriveKey(ctx, stateKey, "photon/hashtags/v1/mac/"+scope)
	if err != nil || len(mac) != 32 {
		clear(enc)
		return nil, fmt.Errorf("hashtags: derive key: %w", err)
	}
	s := &Store{st: st, crypto: crypto, enc: enc, mac: mac, scope: scope}
	if err := s.checkKey(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// Close стирает ключи из памяти. Повторный вызов безопасен.
func (s *Store) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		clear(s.enc)
		clear(s.mac)
		s.closed = true
	}
}

// ruleVersion — версия правила, которой строится проекция. Переменная только ради испытания смены версии; в работе
// всегда rule.RuleVersion.
var ruleVersion = rule.RuleVersion

// keyMarker — значение контрольной записи: ключ и версия правила. Несовпадение любого — проекция аккаунта
// стирается целиком (порциями, с продолжением после перезапуска) и строится заново: строки двух версий правила в
// словаре аккаунта не смешиваются никогда.
func keyMarker() string { return fmt.Sprintf("photon-hashtags-key-v1/rule-%d", ruleVersion) }

func (s *Store) checkKey(ctx context.Context) error {
	marker := s.scope + "/k"
	ok := false
	if err := s.st.View(ctx, func(tx ports.ReadTx) error {
		b, err := tx.Get(Namespace, []byte(marker))
		if errors.Is(err, ports.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		var v string
		ok = s.open(ctx, marker, b, &v) == nil && v == keyMarker()
		return nil
	}); err != nil {
		return err
	}
	if ok {
		return nil
	}
	// Стирание порциями: проекция большого аккаунта не ложится одной транзакцией. Контрольная запись пишется
	// последней — прерванное стирание продолжится при следующем открытии.
	prefix := []byte(s.scope + "/")
	for {
		n := 0
		if err := s.st.Update(ctx, func(tx ports.WriteTx) error {
			keys, err := collect(tx, prefix, nil, 1000)
			if err != nil {
				return err
			}
			for _, k := range keys {
				if err := tx.Delete(Namespace, k); err != nil {
					return err
				}
			}
			n = len(keys)
			if n < 1000 {
				return s.put(ctx, tx, marker, keyMarker())
			}
			return nil
		}); err != nil {
			return err
		}
		if n < 1000 {
			return nil
		}
	}
}

var errStop = errors.New("stop")

// collect — до limit ключей с префиксом строго после start.
func collect(tx ports.ReadTx, prefix, start []byte, limit int) ([][]byte, error) {
	var out [][]byte
	err := tx.ForEachPrefixFrom(Namespace, prefix, start, func(k, _ []byte) error {
		if len(out) == limit {
			return errStop
		}
		out = append(out, bytes.Clone(k))
		return nil
	})
	if errors.Is(err, errStop) {
		err = nil
	}
	return out, err
}

func (s *Store) id(kind, v string) string {
	m := hmac.New(sha256.New, s.mac)
	m.Write([]byte(kind + "\x00" + v))
	return hex.EncodeToString(m.Sum(nil)[:16])
}

func (s *Store) seal(ctx context.Context, key string, v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	defer clear(b)
	return s.crypto.Encrypt(ctx, s.enc, b, []byte(Namespace+"/v1/"+key))
}

func (s *Store) open(ctx context.Context, key string, b []byte, v any) error {
	if len(b) > maxRecord {
		return ErrCorrupt
	}
	raw, err := s.crypto.Decrypt(ctx, s.enc, b, []byte(Namespace+"/v1/"+key))
	if err != nil {
		return ErrCorrupt
	}
	defer clear(raw)
	if json.Unmarshal(raw, v) != nil {
		return ErrCorrupt
	}
	return nil
}

func (s *Store) put(ctx context.Context, tx ports.WriteTx, key string, v any) error {
	b, err := s.seal(ctx, key, v)
	if err != nil {
		return err
	}
	return tx.Put(Namespace, []byte(key), b)
}

// get — false, если записи нет.
func (s *Store) get(ctx context.Context, tx ports.ReadTx, key string, v any) (bool, error) {
	b, err := tx.Get(Namespace, []byte(key))
	if errors.Is(err, ports.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, s.open(ctx, key, b, v)
}

// ── записи ──────────────────────────────────────────────────────────────

type checkpoint struct {
	Rule       int    `json:"rule"`
	Generation uint64 `json:"gen"`
	Revision   uint64 `json:"rev"`
	After      uint64 `json:"after"`
	Cleaning   bool   `json:"cleaning"`
}

type msgRec struct {
	Seq  uint64     `json:"s"`
	Tags []rule.Tag `json:"t"`
}

type posting struct {
	Seq uint64 `json:"s"`
}

type vocab struct {
	Key     string `json:"k"`
	Display string `json:"d"`
	Count   int    `json:"n"`
	Last    uint64 `json:"last,omitempty"`  // словарь разговора: последнее место
	Convs   int    `json:"convs,omitempty"` // словарь аккаунта: разговоров с тегом
}

type registry struct {
	Conv string `json:"conv"`
}

type layout struct{ root, cp, m, p, v string }

func (s *Store) conv(conv string) layout {
	r := s.scope + "/c/" + s.id("c", conv) + "/"
	return layout{root: r, cp: r + "cp", m: r + "m/", p: r + "p/", v: r + "v/"}
}

func seqKey(seq uint64) string { return fmt.Sprintf("%020d", seq) }
func invKey(seq uint64) string { return fmt.Sprintf("%020d", math.MaxUint64-seq) }

func validConv(conv string) bool {
	return conv != "" && len(conv) <= maxConvID && !strings.ContainsRune(conv, 0)
}

func (s *Store) active() error {
	if s.closed {
		return ErrClosed
	}
	return nil
}

// ── индексация ──────────────────────────────────────────────────────────

// state — чекпоинт, сверенный с источником: устаревшее поколение, правило или откат ревизии включают очистку.
func (s *Store) state(ctx context.Context, tx ports.ReadTx, l layout, src Source) (checkpoint, Batch, bool, error) {
	head, err := src(ctx, tx, 0, 0)
	if err != nil {
		return checkpoint{}, head, false, err
	}
	var cp checkpoint
	found, err := s.get(ctx, tx, l.cp, &cp)
	if err != nil {
		return cp, head, false, err
	}
	if !found || cp.Rule != ruleVersion || cp.Generation != head.Generation || head.Revision < cp.Revision {
		// Без чекпоинта строки разговора могли остаться от прерванной прежней жизни: сначала очистка.
		cp = checkpoint{Rule: ruleVersion, Generation: head.Generation, Cleaning: true}
		found = false
	}
	return cp, head, found, nil
}

// current — проекция разговора совпадает с источником, шаг не нужен.
func current(cp checkpoint, head Batch, found bool) bool {
	return found && !cp.Cleaning && cp.Revision == head.Revision
}

// step — один ограниченный шаг в транзакции вызывающего. Возвращает чекпоинт после шага и indexing.
func (s *Store) step(ctx context.Context, tx ports.WriteTx, conv string, src Source) (checkpoint, bool, error) {
	l := s.conv(conv)
	cp, head, found, err := s.state(ctx, tx, l, src)
	if err != nil {
		return cp, false, err
	}
	if current(cp, head, found) {
		return cp, false, nil
	}
	reg := s.scope + "/r/" + s.id("c", conv)
	if err := s.put(ctx, tx, reg, registry{Conv: conv}); err != nil {
		return cp, false, err
	}
	if cp.Cleaning {
		done, err := s.clean(ctx, tx, l)
		if err != nil {
			return cp, false, err
		}
		if !done {
			return cp, true, s.put(ctx, tx, l.cp, cp)
		}
		cp.Cleaning, cp.After = false, 0
	}
	batch, err := src(ctx, tx, cp.After, StepMessages)
	if err != nil {
		return cp, false, err
	}
	if batch.Revision != head.Revision || batch.Generation != head.Generation || len(batch.Messages) > StepMessages {
		return cp, false, ErrCorrupt
	}
	for _, m := range batch.Messages {
		if m.Seq <= cp.After || m.Seq > batch.After {
			return cp, false, ErrCorrupt
		}
		if err := s.index(ctx, tx, l, m); err != nil {
			return cp, false, err
		}
	}
	if batch.After > cp.After {
		cp.After = batch.After
	}
	if !batch.More {
		cp.Revision = head.Revision
	}
	return cp, batch.More, s.put(ctx, tx, l.cp, cp)
}

func (s *Store) index(ctx context.Context, tx ports.WriteTx, l layout, m Message) error {
	tags := rule.Extract(m.Text).Tags
	if len(tags) == 0 {
		return nil
	}
	if err := s.put(ctx, tx, l.m+seqKey(m.Seq), msgRec{Seq: m.Seq, Tags: tags}); err != nil {
		return err
	}
	for _, t := range tags {
		tid := s.id("t", t.Key)
		if err := s.put(ctx, tx, l.p+tid+"/"+invKey(m.Seq), posting{Seq: m.Seq}); err != nil {
			return err
		}
		var cv vocab
		found, err := s.get(ctx, tx, l.v+tid, &cv)
		if err != nil {
			return err
		}
		if found && cv.Key != t.Key {
			return ErrCorrupt
		}
		cv.Key, cv.Count = t.Key, cv.Count+1
		if m.Seq >= cv.Last {
			cv.Last, cv.Display = m.Seq, t.Display
		}
		if err := s.put(ctx, tx, l.v+tid, cv); err != nil {
			return err
		}
		av := vocab{}
		ak := s.scope + "/v/" + tid
		afound, err := s.get(ctx, tx, ak, &av)
		if err != nil {
			return err
		}
		if afound && av.Key != t.Key {
			return ErrCorrupt
		}
		av.Key, av.Count, av.Display = t.Key, av.Count+1, t.Display
		if !found {
			av.Convs++
		}
		if err := s.put(ctx, tx, ak, av); err != nil {
			return err
		}
	}
	return nil
}

// clean — порция очистки разговора: сначала словарь (каждая строка вычитается из словаря аккаунта), затем
// сообщения и вхождения. true — разговор очищен.
func (s *Store) clean(ctx context.Context, tx ports.WriteTx, l layout) (bool, error) {
	keys, err := collect(tx, []byte(l.v), nil, StepCleanup)
	if err != nil {
		return false, err
	}
	for _, k := range keys {
		var cv vocab
		if err := s.open(ctx, string(k), mustGet(tx, k), &cv); err == nil {
			ak := s.scope + "/v/" + strings.TrimPrefix(string(k), l.v)
			var av vocab
			if found, err := s.get(ctx, tx, ak, &av); err != nil && !errors.Is(err, ErrCorrupt) {
				return false, err
			} else if found && err == nil {
				av.Count -= cv.Count
				av.Convs--
				if av.Count <= 0 || av.Convs <= 0 {
					err = tx.Delete(Namespace, []byte(ak))
				} else {
					err = s.put(ctx, tx, ak, av)
				}
				if err != nil {
					return false, err
				}
			}
		}
		// Повреждённая строка словаря вычесть нельзя — она просто удаляется; счётчик аккаунта может завыситься и
		// исправляется только полной перестройкой (стиранием проекции).
		if err := tx.Delete(Namespace, k); err != nil {
			return false, err
		}
	}
	if len(keys) == StepCleanup {
		return false, nil
	}
	budget := StepCleanup - len(keys)
	for _, p := range []string{l.m, l.p} {
		ks, err := collect(tx, []byte(p), nil, budget)
		if err != nil {
			return false, err
		}
		for _, k := range ks {
			if err := tx.Delete(Namespace, k); err != nil {
				return false, err
			}
		}
		budget -= len(ks)
		if budget == 0 {
			return false, nil
		}
	}
	return true, nil
}

func mustGet(tx ports.ReadTx, k []byte) []byte {
	b, _ := tx.Get(Namespace, k)
	return b
}

// Step — ограниченный шаг индексации разговора. indexing=true — нужно повторить.
func (s *Store) Step(ctx context.Context, conv string, src Source) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.active(); err != nil {
		return false, err
	}
	if !validConv(conv) || src == nil {
		return false, ErrInvalid
	}
	// Совпадающая проекция — без транзакции записи: обход всех разговоров не должен стоить fsync на каждый.
	same := false
	if err := s.st.View(ctx, func(tx ports.ReadTx) error {
		cp, head, found, err := s.state(ctx, tx, s.conv(conv), src)
		same = current(cp, head, found)
		return err
	}); err != nil {
		return false, err
	}
	if same {
		return false, nil
	}
	var indexing bool
	err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		var err error
		_, indexing, err = s.step(ctx, tx, conv, src)
		return err
	})
	return indexing, s.recover(ctx, conv, err)
}

// recover — при повреждённой строке разговора проекция разговора переводится в очистку, а не отдаёт неверное.
func (s *Store) recover(ctx context.Context, conv string, err error) error {
	if !errors.Is(err, ErrCorrupt) {
		return err
	}
	l := s.conv(conv)
	if uerr := s.st.Update(ctx, func(tx ports.WriteTx) error {
		return tx.Delete(Namespace, []byte(l.cp))
	}); uerr != nil {
		return uerr
	}
	return err
}

// ── выдача ──────────────────────────────────────────────────────────────

// Entry — вхождение тега: место сообщения в порядке MLS и написание тега в нём.
type Entry struct {
	Seq     uint64 `json:"mls_seq"`
	Display string `json:"display"`
}

// Page — страница поиска, новые первыми.
type Page struct {
	Entries      []Entry `json:"entries"`
	Next         string  `json:"next,omitempty"`
	Indexing     bool    `json:"indexing"`
	HistoryScope string  `json:"history_scope"`
}

type cursor struct {
	Generation uint64 `json:"g"`
	Conv       string `json:"c"`
	Tag        string `json:"t"`
	Seq        uint64 `json:"s"`
}

// Search — сообщения разговора с тегом, новые первыми; сначала ограниченный шаг индексации. Пока идёт очистка
// поколения, выдача пуста (устаревшие строки не выдаются никогда).
func (s *Store) Search(ctx context.Context, conv, tag, cur string, limit int, src Source) (Page, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := Page{Entries: []Entry{}, HistoryScope: "local_device"}
	if err := s.active(); err != nil {
		return out, err
	}
	key, ok := rule.Normalize(tag)
	if !validConv(conv) || !ok || limit < 1 || limit > MaxSearchLimit || src == nil {
		return out, ErrInvalid
	}
	l := s.conv(conv)
	tid := s.id("t", key)
	prefix := l.p + tid + "/"
	var c cursor
	if cur != "" {
		b, err := base64.RawURLEncoding.DecodeString(cur)
		if err != nil || len(cur) > 1024 || s.open(ctx, l.root+"cursor", b, &c) != nil || c.Conv != conv || c.Tag != key || c.Seq == 0 {
			return out, ErrCursor
		}
	}
	err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		cp, indexing, err := s.step(ctx, tx, conv, src)
		if err != nil {
			return err
		}
		out.Indexing = indexing
		if cur != "" && c.Generation != cp.Generation {
			return ErrCursor
		}
		if cp.Cleaning {
			return nil
		}
		var start []byte
		if cur != "" {
			start = []byte(prefix + invKey(c.Seq))
		}
		more := false
		err = tx.ForEachPrefixFrom(Namespace, []byte(prefix), start, func(k, v []byte) error {
			if len(out.Entries) == limit {
				more = true
				return errStop
			}
			// AAD записи — её ключ: значение, перенесённое под чужой ключ, не расшифруется.
			var p posting
			if err := s.open(ctx, string(k), v, &p); err != nil {
				return ErrCorrupt
			}
			var m msgRec
			if found, err := s.get(ctx, tx, l.m+seqKey(p.Seq), &m); err != nil || !found || m.Seq != p.Seq {
				return ErrCorrupt
			}
			e := Entry{Seq: p.Seq}
			for _, t := range m.Tags {
				if t.Key == key {
					e.Display = t.Display
				}
			}
			if e.Display == "" {
				return ErrCorrupt
			}
			out.Entries = append(out.Entries, e)
			return nil
		})
		if err != nil && !errors.Is(err, errStop) {
			return err
		}
		if more {
			last := out.Entries[len(out.Entries)-1]
			b, err := s.seal(ctx, l.root+"cursor", cursor{Generation: cp.Generation, Conv: conv, Tag: key, Seq: last.Seq})
			if err != nil {
				return err
			}
			out.Next = base64.RawURLEncoding.EncodeToString(b)
		}
		return nil
	})
	if err != nil {
		return Page{}, s.recover(ctx, conv, err)
	}
	return out, nil
}

// Suggestion — тег словаря.
type Suggestion struct {
	Key           string `json:"tag"`
	Display       string `json:"display"`
	Count         int    `json:"count"`
	Conversations int    `json:"conversations"`
}

// SuggestResult — подсказки по убыванию числа вхождений.
type SuggestResult struct {
	Tags          []Suggestion `json:"tags"`
	Indexing      bool         `json:"indexing"`
	ScannedCapped bool         `json:"scanned_capped"`
}

// Suggest — теги словаря разговора (conv != "") или аккаунта, начинающиеся с префикса (contains=false) или
// содержащие его. Для разговора сначала ограниченный шаг индексации; словарь аккаунта отражает уже
// проиндексированное (его ведёт Step).
func (s *Store) Suggest(ctx context.Context, prefix, conv string, contains bool, limit int, src Source) (SuggestResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := SuggestResult{Tags: []Suggestion{}}
	if err := s.active(); err != nil {
		return out, err
	}
	q, ok := rule.NormalizePrefix(prefix)
	if !ok || limit < 1 || limit > MaxSuggestLimit || (conv != "" && (!validConv(conv) || src == nil)) {
		return out, ErrInvalid
	}
	err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		root := s.scope + "/v/"
		if conv != "" {
			cp, indexing, err := s.step(ctx, tx, conv, src)
			if err != nil {
				return err
			}
			out.Indexing = indexing
			if cp.Cleaning {
				return nil
			}
			root = s.conv(conv).v
		}
		scanned := 0
		err := tx.ForEachPrefixFrom(Namespace, []byte(root), nil, func(k, v []byte) error {
			if scanned == SuggestScanCap {
				out.ScannedCapped = true
				return errStop
			}
			scanned++
			var e vocab
			if err := s.open(ctx, string(k), v, &e); err != nil {
				return ErrCorrupt
			}
			if (contains && strings.Contains(e.Key, q)) || (!contains && strings.HasPrefix(e.Key, q)) {
				sg := Suggestion{Key: e.Key, Display: e.Display, Count: e.Count, Conversations: e.Convs}
				if conv != "" {
					sg.Conversations = 1
				}
				out.Tags = append(out.Tags, sg)
			}
			return nil
		})
		if err != nil && !errors.Is(err, errStop) {
			return err
		}
		return nil
	})
	if err != nil {
		if conv != "" {
			err = s.recover(ctx, conv, err)
		}
		return SuggestResult{}, err
	}
	sort.Slice(out.Tags, func(i, j int) bool {
		if out.Tags[i].Count != out.Tags[j].Count {
			return out.Tags[i].Count > out.Tags[j].Count
		}
		return out.Tags[i].Key < out.Tags[j].Key
	})
	if len(out.Tags) > limit {
		out.Tags = out.Tags[:limit]
	}
	return out, nil
}

// Related — тег, встречавшийся вместе с запрошенным.
type Related struct {
	Key     string `json:"tag"`
	Display string `json:"display"`
	Count   int    `json:"count"`
}

// Stats — сведения о теге в разговоре или аккаунте.
type Stats struct {
	Key           string    `json:"tag"`
	Display       string    `json:"display"`
	Count         int       `json:"count"`
	Conversations int       `json:"conversations"`
	Related       []Related `json:"related"`
	Indexing      bool      `json:"indexing"`
}

// Stats — число вхождений и разговоров; с conv — ещё связанные теги по RelatedSample новейшим вхождениям.
func (s *Store) Stats(ctx context.Context, tag, conv string, src Source) (Stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.active(); err != nil {
		return Stats{}, err
	}
	key, ok := rule.Normalize(tag)
	if !ok || (conv != "" && (!validConv(conv) || src == nil)) {
		return Stats{}, ErrInvalid
	}
	out := Stats{Key: key, Related: []Related{}}
	tid := s.id("t", key)
	err := s.st.Update(ctx, func(tx ports.WriteTx) error {
		vk := s.scope + "/v/"
		if conv != "" {
			cp, indexing, err := s.step(ctx, tx, conv, src)
			if err != nil {
				return err
			}
			out.Indexing = indexing
			if cp.Cleaning {
				return nil
			}
			vk = s.conv(conv).v
		}
		var e vocab
		found, err := s.get(ctx, tx, vk+tid, &e)
		if err != nil || !found {
			return err
		}
		if e.Key != key {
			return ErrCorrupt
		}
		out.Display, out.Count, out.Conversations = e.Display, e.Count, e.Convs
		if conv == "" {
			return nil
		}
		out.Conversations = 1
		l := s.conv(conv)
		co := map[string]*Related{}
		n := 0
		err = tx.ForEachPrefixFrom(Namespace, []byte(l.p+tid+"/"), nil, func(k, v []byte) error {
			if n == RelatedSample {
				return errStop
			}
			n++
			var p posting
			if err := s.open(ctx, string(k), v, &p); err != nil {
				return ErrCorrupt
			}
			var m msgRec
			if found, err := s.get(ctx, tx, l.m+seqKey(p.Seq), &m); err != nil || !found {
				return ErrCorrupt
			}
			for _, t := range m.Tags {
				if t.Key == key {
					continue
				}
				if r := co[t.Key]; r != nil {
					r.Count++
				} else {
					co[t.Key] = &Related{Key: t.Key, Display: t.Display, Count: 1}
				}
			}
			return nil
		})
		if err != nil && !errors.Is(err, errStop) {
			return err
		}
		for _, r := range co {
			out.Related = append(out.Related, *r)
		}
		sort.Slice(out.Related, func(i, j int) bool {
			if out.Related[i].Count != out.Related[j].Count {
				return out.Related[i].Count > out.Related[j].Count
			}
			return out.Related[i].Key < out.Related[j].Key
		})
		if len(out.Related) > RelatedLimit {
			out.Related = out.Related[:RelatedLimit]
		}
		return nil
	})
	if err != nil {
		if conv != "" {
			err = s.recover(ctx, conv, err)
		}
		return Stats{}, err
	}
	return out, nil
}

// Conversations — число разговоров, попавших в проекцию (реестр).
func (s *Store) Conversations(ctx context.Context) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.active(); err != nil {
		return 0, err
	}
	n := 0
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEachPrefixFrom(Namespace, []byte(s.scope+"/r/"), nil, func(_, _ []byte) error { n++; return nil })
	})
	return n, err
}
