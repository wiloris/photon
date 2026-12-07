package dispatcher

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/hashtags"
)

// 821 — правило без хранилища и без E2EE: инстанс без StoragePath исполняет его.
func TestHashtagsExtractWithoutStorage(t *testing.T) {
	d, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var out struct {
		RuleVersion int `json:"rule_version"`
		Tags        []struct{ Tag, Display string }
		Occurrences []struct {
			Tag        string `json:"tag"`
			UTF16Start int    `json:"utf16_start"`
			UTF16End   int    `json:"utf16_end"`
		}
		Truncated bool
	}
	if code := sourceCall(t, d, actionHashtagsExtract, `{"version":1,"text":"😀 #Ёлка и #ёлка, C#"}`, &out); code != "" {
		t.Fatal(code)
	}
	if out.RuleVersion != 1 || len(out.Tags) != 1 || out.Tags[0].Tag != "елка" || out.Tags[0].Display != "Ёлка" || len(out.Occurrences) != 2 {
		t.Fatalf("%+v", out)
	}
	if out.Occurrences[0].UTF16Start != 3 || out.Occurrences[0].UTF16End != 8 {
		t.Fatalf("utf16 offsets %+v", out.Occurrences[0])
	}
	if code := sourceCall(t, d, actionHashtagsExtract, `{"version":2,"text":"#x"}`, nil); code != "unsupported_hashtags_version" {
		t.Fatal(code)
	}
	big := `{"version":1,"text":"` + strings.Repeat("a", hashtagsMaxText+1) + `"}`
	if _, err := d.SendAction(actionHashtagsExtract, []byte(big)); Classify(err) != ClassInvalidArgument {
		t.Fatalf("oversized text: %v", err)
	}
	// Без E2EE проекции нет: ожидаемое состояние, не сбой вызова.
	if code := sourceCall(t, d, actionHashtagsSearch, `{"version":1,"conversation_id":"c","tag":"x"}`, nil); code != "e2ee_not_set_up" {
		t.Fatal(code)
	}
}

func TestHashtagsLocalActionsOffline(t *testing.T) {
	d := sourceDispatcher(t, t.TempDir())
	if d.hashtags == nil || d.hashtagsErr != nil {
		t.Fatalf("projection not opened: %v", d.hashtagsErr)
	}
	var idx struct {
		Indexing      bool
		Conversations int
	}
	if code := sourceCall(t, d, actionHashtagsIndex, `{"version":1}`, &idx); code != "" || idx.Indexing {
		t.Fatal(code, idx)
	}
	var page hashtags.Page
	if code := sourceCall(t, d, actionHashtagsSearch, `{"version":1,"conversation_id":"c","tag":"#Go","limit":5}`, &page); code != "" {
		t.Fatal(code)
	}
	if page.HistoryScope != "local_device" || len(page.Entries) != 0 {
		t.Fatalf("%+v", page)
	}
	var sg hashtags.SuggestResult
	if code := sourceCall(t, d, actionHashtagsSuggest, `{"version":1,"prefix":"g","mode":"contains"}`, &sg); code != "" || len(sg.Tags) != 0 {
		t.Fatal(code, sg)
	}
	var stats hashtags.Stats
	if code := sourceCall(t, d, actionHashtagsStats, `{"version":1,"tag":"go","conversation_id":"c"}`, &stats); code != "" || stats.Key != "go" {
		t.Fatal(code, stats)
	}
	if code := sourceCall(t, d, actionHashtagsSearch, `{"version":1,"conversation_id":"c","tag":"go","cursor":"tampered"}`, nil); code != "hashtags_cursor_invalid" {
		t.Fatal(code)
	}
	for _, body := range []string{
		`{"version":1,"conversation_id":"c","tag":"#a b"}`,
		`{"version":1,"conversation_id":"","tag":"go"}`,
		`{"version":1,"conversation_id":"c","tag":"go","limit":101}`,
		`{"version":1,"prefix":"g","mode":"regex"}`,
		`{"version":1,"unknown":true}`,
	} {
		a := actionHashtagsSearch
		if strings.Contains(body, "prefix") {
			a = actionHashtagsSuggest
		}
		if _, err := d.SendAction(a, []byte(body)); Classify(err) != ClassInvalidArgument {
			t.Errorf("%s: %v", body, err)
		}
	}
}

func TestHashtagsSurviveUnreadableE2EEKey(t *testing.T) {
	dir := t.TempDir()
	d := sourceDispatcher(t, dir)
	rows := hashtagsScopeRows(t, d.st, "")
	key := filepath.Join(dir, "key")
	original, err := os.ReadFile(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, []byte(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := d.openE2EE(); err == nil {
		t.Fatal("wrong key accepted")
	}
	if err := os.WriteFile(key, original, 0600); err != nil {
		t.Fatal(err)
	}
	d.Close()
	if got := hashtagsScopeRows(t, sourceDispatcher(t, dir).st, ""); rows == 0 || got != rows {
		t.Fatal("projection changed", got)
	}
}

func scopeHex(account string) string {
	// Та же формула, что у hashtags.scopeOf: проверяем раскладку снаружи, а не импортируем приватное.
	return sha256Hex(account)
}

func hashtagsScopeRows(t *testing.T, st ports.Storage, prefix string) int {
	t.Helper()
	n := 0
	if err := st.View(context.Background(), func(tx ports.ReadTx) error {
		return tx.ForEachPrefix(hashtags.Namespace, []byte(prefix), func(_, _ []byte) error { n++; return nil })
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// Замена аккаунта снимает контрольную запись проекции прежнего аккаунта в транзакции замены: его состояние E2EE
// стёрто, и при возврате прежний чекпоинт совпал бы с обнулёнными ревизиями.
func TestHashtagsInvalidatedOnAccountReplace(t *testing.T) {
	d := sourceDispatcher(t, t.TempDir())
	old := d.e2eeAt.Account
	marker := []byte(scopeHex(old) + "/k")
	has := func() bool {
		var ok bool
		_ = d.st.View(context.Background(), func(tx ports.ReadTx) error {
			_, err := tx.Get(hashtags.Namespace, marker)
			ok = err == nil
			return nil
		})
		return ok
	}
	if !has() {
		t.Fatal("marker missing before replace")
	}
	if err := d.setupIdentity("100000002", "d2", true); err != nil {
		t.Fatal(err)
	}
	if has() {
		t.Fatal("previous account projection not invalidated")
	}
	if d.hashtags == nil || d.e2eeAt.Account != "100000002" {
		t.Fatal("projection of the new account not opened")
	}
}

// groupEngine — достаточно для CreateGroup: разговоры E2EE без сообщений.
type groupEngine struct{ e2ee.Engine }

func (groupEngine) CreateGroup(_ context.Context, st e2ee.Store) ([]byte, error) {
	return []byte("g"), st.Put("state", []byte("v0"))
}
func (groupEngine) Sign(context.Context, e2ee.Store, []byte) ([]byte, error) {
	return []byte("sig"), nil
}
func (groupEngine) Authenticator(context.Context, e2ee.Store, []byte) (uint64, []byte, error) {
	return 0, []byte("auth"), nil
}

// 822 без conversation_id обходит разговоры по кругу ограниченными порциями и сообщает indexing=false, только
// когда подряд проверены все.
func TestHashtagsIndexAllRotates(t *testing.T) {
	d := sourceDispatcher(t, t.TempDir())
	d.e2eeMu.Lock()
	d.cfg.E2EE.NewEngine = func([]byte) (e2ee.Engine, error) { return groupEngine{}, nil }
	d.e2ee = nil
	if err := d.startE2EE(d.e2eeAt); err != nil {
		d.e2eeMu.Unlock()
		t.Fatal(err)
	}
	svc := d.e2ee.Service()
	d.e2eeMu.Unlock()
	const n = hashtagsIndexVisits + 6
	for i := 0; i < n; i++ {
		if _, err := svc.CreateGroup(context.Background(), fmt.Sprintf("c%03d", i)); err != nil {
			t.Fatal(err)
		}
	}
	var idx struct {
		Indexing      bool
		Conversations int
	}
	if code := sourceCall(t, d, actionHashtagsIndex, `{"version":1}`, &idx); code != "" || !idx.Indexing || idx.Conversations != hashtagsIndexVisits {
		t.Fatalf("first call: %s %+v", code, idx)
	}
	for i := 0; i < 5 && idx.Indexing; i++ {
		if code := sourceCall(t, d, actionHashtagsIndex, `{"version":1}`, &idx); code != "" {
			t.Fatal(code)
		}
	}
	if idx.Indexing || idx.Conversations != n {
		t.Fatalf("after rotation: %+v", idx)
	}
}

// Контракт с photon-sdk (HashtagsCodec): настоящие ответы 822–825 несут все поля, которые SDK считает
// обязательными. Пропавшее или переименованное поле превратило бы типизированный результат SDK в Unavailable.
func TestHashtagsResponseShapeMatchesSDK(t *testing.T) {
	d := sourceDispatcher(t, t.TempDir())
	cases := []struct {
		action int32
		body   string
		keys   []string
	}{
		{actionHashtagsExtract, `{"version":1,"text":"#a"}`, []string{"rule_version", "tags", "occurrences", "truncated"}},
		{actionHashtagsIndex, `{"version":1}`, []string{"indexing", "conversations"}},
		{actionHashtagsSearch, `{"version":1,"conversation_id":"c","tag":"a"}`, []string{"entries", "indexing", "history_scope"}},
		{actionHashtagsSuggest, `{"version":1,"prefix":"a"}`, []string{"tags", "indexing", "scanned_capped"}},
		{actionHashtagsStats, `{"version":1,"tag":"a","conversation_id":"c"}`, []string{"tag", "display", "count", "conversations", "related", "indexing"}},
	}
	for _, c := range cases {
		var data map[string]json.RawMessage
		if code := sourceCall(t, d, c.action, c.body, &data); code != "" {
			t.Fatalf("%d: %s", c.action, code)
		}
		for _, k := range c.keys {
			if _, ok := data[k]; !ok {
				t.Errorf("%d: нет поля %q (есть %v)", c.action, k, data)
			}
		}
	}
	var ex struct {
		Occurrences []map[string]json.RawMessage `json:"occurrences"`
	}
	sourceCall(t, d, actionHashtagsExtract, `{"version":1,"text":"#a"}`, &ex)
	for _, k := range []string{"tag", "display", "byte_start", "byte_end", "utf16_start", "utf16_end"} {
		if _, ok := ex.Occurrences[0][k]; !ok {
			t.Errorf("occurrence: нет поля %q", k)
		}
	}
}
