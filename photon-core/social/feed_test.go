package social

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

type memTx struct {
	rows map[string]Post
	seq  uint64
}

func (m *memTx) Get(id string) (Post, bool, error) { p, ok := m.rows[id]; return p, ok, nil }
func (m *memTx) Put(p Post) error                  { m.rows[p.ID] = p; return nil }
func (m *memTx) Next() (uint64, error)             { m.seq++; return m.seq, nil }
func (m *memTx) Scan(fn func(Post) error) error {
	for _, p := range m.rows {
		if err := fn(p); err != nil {
			return err
		}
	}
	return nil
}

type policy bool

func (p policy) Read(Post) bool   { return bool(p) }
func (p policy) Create(Post) bool { return bool(p) }
func (p policy) Edit(Post) bool   { return bool(p) }
func (p policy) Delete(Post) bool { return bool(p) }
func engine(s Source) Engine {
	return Engine{Tx: &memTx{rows: map[string]Post{}}, Policy: policy(true), Source: s, Actor: "123456789", Now: 100}
}
func post(s Source, id string) Post {
	return Post{ID: id, Source: s, Author: "123456789", Audience: Audience{Kind: "public"}, Content: &Content{Text: "hello #PEACE"}}
}

type reader map[Source]Engine

func (r reader) History(_ context.Context, s Source, w Window, n int) (Page, error) {
	e, ok := r[s]
	if !ok {
		return Page{}, ErrNotFound
	}
	return e.List(w, n)
}

func TestFeedStableAcrossEditsDeletesAndInserts(t *testing.T) {
	a, b := Source{"user", "123456789"}, Source{"channel", "channel1"}
	r := reader{a: engine(a), b: engine(b)}
	for _, s := range []Source{a, b} {
		for i := 1; i <= 9; i++ {
			e := r[s]
			e.Now = int64(i)
			if _, err := e.Create(post(s, fmt.Sprintf("p%d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	f := Feed{r}
	page, err := f.List(context.Background(), []Source{a, b}, "", 3)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	var last int64 = 1000
	consume := func(page FeedPage) {
		for _, p := range page.Posts {
			k := p.Source.Kind + "/" + p.ID
			if seen[k] {
				t.Fatalf("duplicate %s", k)
			}
			seen[k] = true
			if p.CreatedAt > last {
				t.Fatal("order")
			}
			last = p.CreatedAt
		}
	}
	consume(page)
	e := r[a]
	old, err := e.Get("p8")
	if err != nil {
		t.Fatal(err)
	}
	old.Content = &Content{Text: "edited #new"}
	e.Now = 100
	if _, err = e.Edit(old, 1); err != nil {
		t.Fatal(err)
	}
	// Deleting the last emitted source row must not invalidate the cursor.
	tail := page.Posts[len(page.Posts)-1]
	if err = r[tail.Source].Delete(tail.ID, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Create(post(a, "newer")); err != nil {
		t.Fatal(err)
	}
	for page.Cursor != "" {
		page, err = f.List(context.Background(), []Source{b, a}, page.Cursor, 3)
		if err != nil {
			t.Fatal(err)
		}
		consume(page)
	}
	if len(seen) != 18 {
		t.Fatalf("lost preexisting posts: %d", len(seen))
	}
	if seen["user/newer"] {
		t.Fatal("post-snapshot insert leaked")
	}
}
func TestEnginePrivacyAndCAS(t *testing.T) {
	s := Source{"user", "123456789"}
	e := engine(s)
	p, err := e.Create(post(s, "one"))
	if err != nil {
		t.Fatal(err)
	}
	retry, err := e.Create(post(s, "one"))
	if err != nil || retry.Sequence != p.Sequence {
		t.Fatal("create retry", err)
	}
	e.Policy = policy(false)
	if _, err = e.Get(p.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	page, err := e.List(Window{}, 10)
	if err != nil || len(page.Posts) != 0 {
		t.Fatal("hidden post", err)
	}
	e.Policy = policy(true)
	p.Content = &Content{Text: "changed"}
	if _, err = e.Edit(p, 2); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	changed, err := e.Edit(p, 1)
	if err != nil || changed.Revision != 2 || changed.CreatedAt != p.CreatedAt {
		t.Fatal(err)
	}
	if err = e.Delete(p.ID, 1); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err = e.Delete(p.ID, 2); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Create(post(s, "one")); !errors.Is(err, ErrConflict) {
		t.Fatal("resurrection", err)
	}
}
func TestMissingCryptoAndMediaFailClosed(t *testing.T) {
	s := Source{"user", "123456789"}
	e := engine(s)
	p := post(s, "private")
	p.Audience.Kind = "followers"
	p.Content = nil
	p.Sealed = &Sealed{Suite: "social-v1", Ciphertext: make([]byte, 28), Envelopes: map[string][]byte{"device": make([]byte, 32)}}
	if _, err := e.Create(p); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
	p = post(s, "media")
	p.Content.Attachments = []Attachment{{MediaID: "object", Kind: "photo"}}
	if _, err := e.Create(p); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
}
func TestCursorBindsSourceSelection(t *testing.T) {
	a := Source{"user", "123456789"}
	e := engine(a)
	for _, id := range []string{"one", "two"} {
		if _, err := e.Create(post(a, id)); err != nil {
			t.Fatal(err)
		}
	}
	f := Feed{reader{a: e}}
	p, err := f.List(context.Background(), []Source{a}, "", 1)
	if err != nil || p.Cursor == "" {
		t.Fatal(err)
	}
	if _, err = f.List(context.Background(), []Source{{"user", "987654321"}}, p.Cursor, 1); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err = f.List(context.Background(), []Source{a}, "garbage", 1); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestFeedAccessRevocation(t *testing.T) {
	a, b := Source{"user", "123456789"}, Source{"group", "group"}
	r := reader{a: engine(a), b: engine(b)}
	for _, s := range []Source{a, b} {
		for i := 0; i < 3; i++ {
			e := r[s]
			e.Now = int64(100 + i)
			if _, err := e.Create(post(s, fmt.Sprintf("p%d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	f := Feed{r}
	first, err := f.List(context.Background(), []Source{a, b}, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	delete(r, b)
	next, err := f.List(context.Background(), []Source{a, b}, first.Cursor, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range next.Posts {
		if p.Source == b {
			t.Fatal("revoked source returned")
		}
	}
}
func TestTagCursorAndEdit(t *testing.T) {
	s := Source{"user", "123456789"}
	e := engine(s)
	for _, id := range []string{"a", "b"} {
		if _, err := e.Create(post(s, id)); err != nil {
			t.Fatal(err)
		}
	}
	e.Tag = "#PEACE"
	page, err := e.List(Window{}, 1)
	if err != nil || len(page.Posts) != 1 {
		t.Fatal(err)
	}
	e.Tag = "other"
	if _, err = e.List(page.Window, 1); !errors.Is(err, ErrInvalid) {
		t.Fatal("cursor crossed tag query", err)
	}
	p, err := e.Get("a")
	if err != nil {
		t.Fatal(err)
	}
	p.Content = &Content{Text: "#other"}
	if _, err = e.Edit(p, 1); err != nil {
		t.Fatal(err)
	}
	e.Tag = "peace"
	page, err = e.List(Window{}, 10)
	if err != nil || len(page.Posts) != 1 || page.Posts[0].ID != "b" {
		t.Fatal("stale tag", err)
	}
}
