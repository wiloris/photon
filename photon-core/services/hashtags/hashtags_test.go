package hashtags

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	bolt "go.etcd.io/bbolt"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	bboltadapter "github.com/wiloris/photon/photon-core/adapters/bbolt"
	"github.com/wiloris/photon/photon-core/ports"
)

// fakeSource — источник с управляемыми ревизией и поколением (как e2ee: добавление — revision++, замена —
// ещё и generation++).
type fakeSource struct {
	mu        sync.Mutex
	msgs      map[uint64]string
	rev, gen  uint64
	high      uint64
	failAfter int // >0 — ошибка источника на этом вызове с limit>0
	calls     int
}

func newSource() *fakeSource { return &fakeSource{msgs: map[uint64]string{}} }

func (f *fakeSource) add(seq uint64, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.msgs[seq]; ok || seq <= f.high {
		f.gen++
	}
	f.msgs[seq] = text
	f.rev++
	if seq > f.high {
		f.high = seq
	}
}

func (f *fakeSource) src() Source {
	return func(ctx context.Context, _ ports.ReadTx, after uint64, limit int) (Batch, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		b := Batch{Revision: f.rev, Generation: f.gen}
		if limit == 0 {
			return b, nil
		}
		f.calls++
		if f.failAfter > 0 && f.calls == f.failAfter {
			return b, errors.New("injected source failure")
		}
		b.After = after
		for s := after + 1; s <= f.high; s++ {
			t, ok := f.msgs[s]
			if !ok {
				continue
			}
			if len(b.Messages) == limit {
				b.More = true
				break
			}
			b.Messages = append(b.Messages, Message{Seq: s, Text: t})
			b.After = s
		}
		return b, nil
	}
}

func openStorage(t *testing.T, path string) *bboltadapter.Storage {
	t.Helper()
	st, err := bboltadapter.New(path, []bboltadapter.Migration{{Version: 1, Up: func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(Namespace))
		return err
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Migrate(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	return st
}

var testKey = ports.SymmetricKey(bytes.Repeat([]byte{7}, 32))

func setup(t *testing.T) (*Store, *bboltadapter.Storage, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	st := openStorage(t, path)
	s, err := New(context.Background(), st, aesgcm.New(), testKey, "123456789")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(); st.Close(context.Background()) })
	return s, st, path
}

func drain(t *testing.T, s *Store, conv string, src Source) int {
	t.Helper()
	steps := 0
	for {
		more, err := s.Step(context.Background(), conv, src)
		if err != nil {
			t.Fatal(err)
		}
		steps++
		if !more {
			return steps
		}
		if steps > 10000 {
			t.Fatal("indexing does not converge")
		}
	}
}

func seqs(p Page) []uint64 {
	out := []uint64{}
	for _, e := range p.Entries {
		out = append(out, e.Seq)
	}
	return out
}

func TestIndexSearchNewestFirstAndPagination(t *testing.T) {
	s, _, _ := setup(t)
	f := newSource()
	for i := uint64(1); i <= 250; i++ {
		text := "plain"
		if i%2 == 0 {
			text = fmt.Sprintf("#Go msg %d", i)
		}
		f.add(i, text)
	}
	if steps := drain(t, s, "g1", f.src()); steps != 3 { // 100 + 100 + 50: последний шаг сразу сообщает indexing=false
		t.Fatalf("steps = %d", steps)
	}
	ctx := context.Background()
	var all []uint64
	cur := ""
	for {
		p, err := s.Search(ctx, "g1", "#GO", cur, 40, f.src())
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, seqs(p)...)
		if p.Next == "" {
			break
		}
		cur = p.Next
	}
	if len(all) != 125 || all[0] != 250 || all[len(all)-1] != 2 {
		t.Fatalf("got %d entries %v…", len(all), all[:3])
	}
	for i := 1; i < len(all); i++ {
		if all[i] >= all[i-1] {
			t.Fatalf("not newest-first at %d", i)
		}
	}
	p, _ := s.Search(ctx, "g1", "go", "", 1, f.src())
	if p.Entries[0].Display != "Go" || p.HistoryScope != "local_device" {
		t.Fatalf("%+v", p)
	}
}

func TestStepIsBounded(t *testing.T) {
	s, _, _ := setup(t)
	f := newSource()
	for i := uint64(1); i <= 1000; i++ {
		f.add(i, "#t")
	}
	more, err := s.Step(context.Background(), "g", f.src())
	if err != nil || !more {
		t.Fatal(more, err)
	}
	st, _ := s.Stats(context.Background(), "t", "", nil)
	// Stats аккаунта индексацию не двигает: виден ровно первый шаг.
	if st.Count != StepMessages {
		t.Fatalf("count after one step = %d", st.Count)
	}
}

func TestAppendExtendsWithoutRescan(t *testing.T) {
	s, _, _ := setup(t)
	f := newSource()
	f.add(1, "#a")
	drain(t, s, "g", f.src())
	f.calls = 0
	f.add(2, "#a #b")
	drain(t, s, "g", f.src())
	if f.calls != 1 {
		t.Fatalf("append must read only the new tail, calls=%d", f.calls)
	}
	st, err := s.Stats(context.Background(), "a", "g", f.src())
	if err != nil || st.Count != 2 || len(st.Related) != 1 || st.Related[0].Key != "b" {
		t.Fatalf("%+v %v", st, err)
	}
}

// Надгробие (замена) — новое поколение: устаревшая строка не выдаётся ни на одном шаге перестройки.
func TestTombstoneRebuildNeverReturnsStale(t *testing.T) {
	s, _, _ := setup(t)
	f := newSource()
	for i := uint64(1); i <= 300; i++ {
		f.add(i, "#secret")
	}
	drain(t, s, "g", f.src())
	f.add(150, "") // удалено
	ctx := context.Background()
	for i := 0; i < 50; i++ {
		p, err := s.Search(ctx, "g", "secret", "", 100, f.src())
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range p.Entries {
			if e.Seq == 150 {
				t.Fatalf("stale entry returned on iteration %d", i)
			}
		}
		if !p.Indexing {
			if p.Entries[0].Seq != 300 {
				t.Fatal("rebuild incomplete")
			}
			st, _ := s.Stats(ctx, "secret", "", nil)
			if st.Count != 299 || st.Conversations != 1 {
				t.Fatalf("account vocab after rebuild: %+v", st)
			}
			return
		}
	}
	t.Fatal("rebuild did not finish")
}

func TestCursorBoundToQueryAndGeneration(t *testing.T) {
	s, _, _ := setup(t)
	f := newSource()
	for i := uint64(1); i <= 10; i++ {
		f.add(i, "#x #y")
	}
	drain(t, s, "g", f.src())
	ctx := context.Background()
	p, err := s.Search(ctx, "g", "x", "", 3, f.src())
	if err != nil || p.Next == "" {
		t.Fatal(err)
	}
	if _, err := s.Search(ctx, "g", "y", p.Next, 3, f.src()); !errors.Is(err, ErrCursor) {
		t.Fatalf("other tag: %v", err)
	}
	if _, err := s.Search(ctx, "h", "x", p.Next, 3, f.src()); !errors.Is(err, ErrCursor) {
		t.Fatalf("other conversation: %v", err)
	}
	if _, err := s.Search(ctx, "g", "x", p.Next+"A", 3, f.src()); !errors.Is(err, ErrCursor) {
		t.Fatalf("tampered: %v", err)
	}
	// Добавление не инвалидирует курсор (keyset), новое поколение — инвалидирует.
	f.add(11, "#x")
	if _, err := s.Search(ctx, "g", "x", p.Next, 3, f.src()); err != nil {
		t.Fatalf("append must keep cursor valid: %v", err)
	}
	f.add(5, "")
	if _, err := s.Search(ctx, "g", "x", p.Next, 3, f.src()); !errors.Is(err, ErrCursor) {
		t.Fatalf("new generation: %v", err)
	}
}

func TestRestartContinuesFromCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	ctx := context.Background()
	f := newSource()
	for i := uint64(1); i <= 250; i++ {
		f.add(i, "#r")
	}
	st := openStorage(t, path)
	s, err := New(ctx, st, aesgcm.New(), testKey, "acct")
	if err != nil {
		t.Fatal(err)
	}
	if more, err := s.Step(ctx, "g", f.src()); err != nil || !more {
		t.Fatal(more, err)
	}
	s.Close()
	st.Close(ctx)

	st = openStorage(t, path)
	defer st.Close(ctx)
	s, err = New(ctx, st, aesgcm.New(), testKey, "acct")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	drain(t, s, "g", f.src())
	r, _ := s.Stats(ctx, "r", "g", f.src())
	if r.Count != 250 {
		t.Fatalf("count after restart = %d (double or lost indexing)", r.Count)
	}
}

// Сбой источника посреди шага откатывает весь шаг: счётчики не удваиваются.
func TestStepFailureRollsBack(t *testing.T) {
	s, _, _ := setup(t)
	f := newSource()
	for i := uint64(1); i <= 150; i++ {
		f.add(i, "#z")
	}
	f.failAfter = 2
	ctx := context.Background()
	if _, err := s.Step(ctx, "g", f.src()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Step(ctx, "g", f.src()); err == nil {
		t.Fatal("injected failure not reported")
	}
	drain(t, s, "g", f.src())
	r, _ := s.Stats(ctx, "z", "g", f.src())
	if r.Count != 150 {
		t.Fatalf("count = %d", r.Count)
	}
}

func TestKeyChangeWipesProjection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	ctx := context.Background()
	st := openStorage(t, path)
	defer st.Close(ctx)
	f := newSource()
	f.add(1, "#k")
	s, _ := New(ctx, st, aesgcm.New(), testKey, "acct")
	drain(t, s, "g", f.src())
	s.Close()
	other := ports.SymmetricKey(bytes.Repeat([]byte{9}, 32))
	s2, err := New(ctx, st, aesgcm.New(), other, "acct")
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if r, _ := s2.Stats(ctx, "k", "", nil); r.Count != 0 {
		t.Fatalf("old projection visible after key change: %+v", r)
	}
	if n := countRows(t, st, scopeOf("acct")+"/"); n != 1 { // только новая контрольная запись
		t.Fatalf("rows after wipe = %d", n)
	}
	drain(t, s2, "g", f.src())
	if r, _ := s2.Stats(ctx, "k", "", nil); r.Count != 1 {
		t.Fatalf("rebuild under new key: %+v", r)
	}
}

func TestInvalidateLocalForcesWipe(t *testing.T) {
	s, st, _ := setup(t)
	ctx := context.Background()
	f := newSource()
	f.add(1, "#q")
	drain(t, s, "g", f.src())
	if err := st.Update(ctx, func(tx ports.WriteTx) error { return InvalidateLocal(tx, "123456789") }); err != nil {
		t.Fatal(err)
	}
	s2, err := New(ctx, st, aesgcm.New(), testKey, "123456789")
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if r, _ := s2.Stats(ctx, "q", "", nil); r.Count != 0 {
		t.Fatalf("projection survived invalidation: %+v", r)
	}
}

func countRows(t *testing.T, st ports.Storage, prefix string) int {
	n := 0
	if err := st.View(context.Background(), func(tx ports.ReadTx) error {
		return tx.ForEachPrefix(Namespace, []byte(prefix), func(_, _ []byte) error { n++; return nil })
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// На диске нет ни тегов, ни id разговора, ни текста — ни в ключах, ни в значениях.
func TestNoPlaintextOnDisk(t *testing.T) {
	s, st, path := setup(t)
	f := newSource()
	f.add(1, "#ConfidentialTopic and #секретнаятема")
	conv := "gSECRETCONVERSATIONID"
	drain(t, s, conv, f.src())
	if _, err := s.Suggest(context.Background(), "conf", "", false, 10, nil); err != nil {
		t.Fatal(err)
	}
	st.Close(context.Background())
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, needle := range []string{"confidential", "Confidential", "секретнаятема", "SECRETCONVERSATIONID", "123456789"} {
		if bytes.Contains(raw, []byte(needle)) {
			t.Fatalf("plaintext %q found in database file", needle)
		}
	}
}

func TestCorruptRowTriggersRebuild(t *testing.T) {
	s, st, _ := setup(t)
	ctx := context.Background()
	f := newSource()
	for i := uint64(1); i <= 5; i++ {
		f.add(i, "#c")
	}
	drain(t, s, "g", f.src())
	l := s.conv("g")
	var victim []byte
	st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEachPrefix(Namespace, []byte(l.p), func(k, _ []byte) error {
			victim = bytes.Clone(k)
			return errStop
		})
	})
	if err := st.Update(ctx, func(tx ports.WriteTx) error { return tx.Put(Namespace, victim, []byte("garbage")) }); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Search(ctx, "g", "c", "", 10, f.src()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corruption not detected: %v", err)
	}
	for i := 0; i < 20; i++ {
		p, err := s.Search(ctx, "g", "c", "", 10, f.src())
		if err != nil {
			t.Fatal(err)
		}
		if !p.Indexing {
			if len(p.Entries) != 5 {
				t.Fatalf("after rebuild: %v", seqs(p))
			}
			return
		}
	}
	t.Fatal("no recovery")
}

func TestSuggestPrefixContainsAndRanking(t *testing.T) {
	s, _, _ := setup(t)
	ctx := context.Background()
	f1, f2 := newSource(), newSource()
	f1.add(1, "#golang #gopher #go")
	f1.add(2, "#golang #rust")
	f2.add(1, "#golang #django")
	drain(t, s, "a", f1.src())
	drain(t, s, "b", f2.src())
	r, err := s.Suggest(ctx, "#Go", "", false, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Tags) != 3 || r.Tags[0].Key != "golang" || r.Tags[0].Count != 3 || r.Tags[0].Conversations != 2 {
		t.Fatalf("%+v", r.Tags)
	}
	c, _ := s.Suggest(ctx, "ang", "", true, 10, nil)
	if len(c.Tags) != 2 || c.Tags[0].Key != "golang" || c.Tags[1].Key != "django" {
		t.Fatalf("contains: %+v", c.Tags)
	}
	inB, _ := s.Suggest(ctx, "g", "b", false, 10, f2.src())
	if len(inB.Tags) != 1 || inB.Tags[0].Count != 1 {
		t.Fatalf("conversation scope: %+v", inB.Tags)
	}
	if n, _ := s.Conversations(ctx); n != 2 {
		t.Fatalf("conversations = %d", n)
	}
}

func TestInvalidArguments(t *testing.T) {
	s, _, _ := setup(t)
	ctx := context.Background()
	f := newSource()
	for _, c := range []struct {
		conv, tag string
		limit     int
	}{{"", "a", 1}, {"g", "#a b", 1}, {"g", "123", 1}, {"g", "a", 0}, {"g", "a", 101}, {"a\x00b", "a", 1}} {
		if _, err := s.Search(ctx, c.conv, c.tag, "", c.limit, f.src()); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v: %v", c, err)
		}
	}
	s.Close()
	if _, err := s.Step(ctx, "g", f.src()); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestConcurrentStepAndQueries(t *testing.T) {
	s, _, _ := setup(t)
	ctx := context.Background()
	f := newSource()
	for i := uint64(1); i <= 400; i++ {
		f.add(i, "#race #x"+strings.Repeat("y", int(i%5)))
	}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				var err error
				switch w % 4 {
				case 0:
					_, err = s.Step(ctx, "g", f.src())
				case 1:
					_, err = s.Search(ctx, "g", "race", "", 50, f.src())
				case 2:
					_, err = s.Suggest(ctx, "x", "", false, 10, nil)
				case 3:
					f.add(uint64(1000+w*100+i), "#race")
				}
				if err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	drain(t, s, "g", f.src())
	r, _ := s.Stats(ctx, "race", "g", f.src())
	f.mu.Lock()
	want := len(f.msgs)
	f.mu.Unlock()
	if r.Count != want {
		t.Fatalf("count = %d want %d", r.Count, want)
	}
}

// Ревизия источника пошла назад (состояние E2EE пересоздано без InvalidateLocal): проекция перестраивается, а не
// считает себя совпавшей.
func TestRevisionRollbackRebuilds(t *testing.T) {
	s, _, _ := setup(t)
	ctx := context.Background()
	f := newSource()
	for i := uint64(1); i <= 5; i++ {
		f.add(i, "#old")
	}
	drain(t, s, "g", f.src())
	g := newSource()
	g.add(1, "#new")
	drain(t, s, "g", g.src())
	if r, _ := s.Stats(ctx, "old", "", nil); r.Count != 0 {
		t.Fatalf("stale tags after source reset: %+v", r)
	}
	if r, _ := s.Stats(ctx, "new", "g", g.src()); r.Count != 1 {
		t.Fatalf("%+v", r)
	}
}

// Перестройка одного разговора вычитает из словаря аккаунта ровно его вклад.
func TestRebuildSubtractsOnlyOwnContribution(t *testing.T) {
	s, _, _ := setup(t)
	ctx := context.Background()
	a, b := newSource(), newSource()
	for i := uint64(1); i <= 3; i++ {
		a.add(i, "#shared")
	}
	b.add(1, "#shared")
	drain(t, s, "a", a.src())
	drain(t, s, "b", b.src())
	a.add(2, "") // надгробие в a: 2 вхождения вместо 3
	drain(t, s, "a", a.src())
	r, _ := s.Stats(ctx, "shared", "", nil)
	if r.Count != 3 || r.Conversations != 2 {
		t.Fatalf("account vocab = %+v, want count 3 in 2 conversations", r)
	}
}

// Значение, перенесённое под другой ключ (подмена строк на диске), обнаруживается: AAD — ключ записи.
func TestMovedValueDetected(t *testing.T) {
	s, st, _ := setup(t)
	ctx := context.Background()
	f := newSource()
	f.add(1, "#m")
	f.add(2, "#m")
	drain(t, s, "g", f.src())
	l := s.conv("g")
	var keys, vals [][]byte
	st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEachPrefix(Namespace, []byte(l.p), func(k, v []byte) error {
			keys, vals = append(keys, bytes.Clone(k)), append(vals, bytes.Clone(v))
			return nil
		})
	})
	if len(keys) != 2 {
		t.Fatal(len(keys))
	}
	st.Update(ctx, func(tx ports.WriteTx) error { return tx.Put(Namespace, keys[0], vals[1]) })
	if _, err := s.Search(ctx, "g", "m", "", 10, f.src()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("moved value accepted: %v", err)
	}
}

// Смена версии правила: открытие проекции стирает строки прежней версии целиком (словарь аккаунта не смешивает
// версии), выдача до перестройки пуста, после — полна; прерванное стирание продолжается при следующем открытии.
func TestRuleVersionChangeWipesAndRebuilds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	ctx := context.Background()
	st := openStorage(t, path)
	defer st.Close(ctx)
	a, b := newSource(), newSource()
	for i := uint64(1); i <= 1500; i++ { // > 1000 строк: стирание идёт несколькими транзакциями
		a.add(i, fmt.Sprintf("#t%d #общий", i))
	}
	b.add(1, "#общий")
	s1, _ := New(ctx, st, aesgcm.New(), testKey, "acct")
	drain(t, s1, "a", a.src())
	drain(t, s1, "b", b.src())
	s1.Close()
	old := ruleVersion
	ruleVersion = old + 1
	defer func() { ruleVersion = old }()
	s2, err := New(ctx, st, aesgcm.New(), testKey, "acct")
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if n := countRows(t, st, scopeOf("acct")+"/"); n != 1 {
		t.Fatalf("rows of the previous rule version left: %d", n)
	}
	if r, _ := s2.Stats(ctx, "общий", "", nil); r.Count != 0 {
		t.Fatalf("account vocabulary mixes rule versions: %+v", r)
	}
	drain(t, s2, "a", a.src())
	drain(t, s2, "b", b.src())
	if r, _ := s2.Stats(ctx, "общий", "", nil); r.Count != 1501 || r.Conversations != 2 {
		t.Fatalf("after rebuild: %+v", r)
	}
}

// HMAC-идентификаторы: один и тот же тег у разных аккаунтов (разные ключи) даёт разные id — сопоставить проекции
// аккаунтов по ключам нельзя; id не равен бесключевому SHA-256 тега — словарная атака без ключа не работает.
func TestBlindIDsAreKeyedAndUnlinkable(t *testing.T) {
	ctx := context.Background()
	st := openStorage(t, filepath.Join(t.TempDir(), "db"))
	defer st.Close(ctx)
	a, _ := New(ctx, st, aesgcm.New(), testKey, "100000001")
	defer a.Close()
	b, _ := New(ctx, st, aesgcm.New(), ports.SymmetricKey(bytes.Repeat([]byte{8}, 32)), "100000002")
	defer b.Close()
	if a.id("t", "secret") == b.id("t", "secret") {
		t.Fatal("same tag gives the same blind id across accounts")
	}
	plain := sha256.Sum256([]byte("t\x00secret"))
	if a.id("t", "secret") == hex.EncodeToString(plain[:16]) {
		t.Fatal("blind id equals unkeyed hash: dictionary attack without key")
	}
	if a.id("t", "secret") == a.id("c", "secret") {
		t.Fatal("tag and conversation ids share a domain")
	}
}
