package social

import (
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"
)

type orderedFixture struct {
	*memTx
	visited int
}

func (m *orderedFixture) Head() (uint64, error) { return m.seq, nil }
func (m *orderedFixture) Descend(head, before uint64, fn func(Post) error) error {
	rows := []Post{}
	for _, p := range m.rows {
		if p.Sequence <= head && (before == 0 || p.Sequence < before) {
			rows = append(rows, p)
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Sequence > rows[j].Sequence })
	for _, p := range rows {
		m.visited++
		if err := fn(p); err != nil {
			return err
		}
	}
	return nil
}
func TestOrderedHistoryMatchesLegacy(t *testing.T) {
	s := Source{"user", "123456789"}
	e := engine(s)
	for i := 0; i < 1000; i++ {
		if _, err := e.Create(post(s, fmt.Sprintf("p%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	original := e.Tx.(*memTx)
	indexed := &orderedFixture{memTx: original}
	fast := e
	fast.Tx = indexed
	a, err := fast.List(Window{}, 30)
	if err != nil || indexed.visited != 31 {
		t.Fatalf("bounded visit: %d %v", indexed.visited, err)
	}
	if err = e.Delete(a.Posts[29].ID, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Create(post(s, "new")); err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"", "peace", "absent"} {
		e.Tag = tag
		fast.Tag = tag
		w := Window{}
		for {
			want, err := e.List(w, 30)
			if err != nil {
				t.Fatal(err)
			}
			got, err := fast.List(w, 30)
			if err != nil || !reflect.DeepEqual(want, got) {
				t.Fatalf("mismatch tag=%s err=%v", tag, err)
			}
			if !got.More {
				break
			}
			w = got.Window
		}
	}
	// Independent read cursors over an immutable snapshot.
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f := e
			f.Tag = ""
			f.Tx = &orderedFixture{memTx: original}
			if _, err := f.List(a.Window, 30); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
}
