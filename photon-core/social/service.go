package social

import (
	"encoding/json"
	"errors"
	"sort"

	"github.com/wiloris/photon/photon-core/hashtags"
)

// Transaction is scoped to exactly one source. The server adapter supplies it
// inside the same authoritative transaction used to check source permissions.
type Transaction interface {
	Get(id string) (Post, bool, error)
	Put(Post) error
	Next() (uint64, error)
	Scan(func(Post) error) error
}

// OrderedTransaction optionally provides descending sequence traversal.
// Head and traversal must share the transaction snapshot.
type OrderedTransaction interface {
	Head() (uint64, error)
	Descend(head, before uint64, fn func(Post) error) error
}

// Policy must consult authoritative state in the source transaction, including
// blocks, membership periods, channel roles and source visibility. Missing policy
// never grants access. Checks must not rely on a pre-transaction snapshot.
type Policy interface {
	Read(Post) bool
	Create(Post) bool
	Edit(Post) bool
	Delete(Post) bool
}

// Bindings integrates existing Media publication ownership and retention.
// Both methods execute in the publication's transaction; failure rolls it back.
type Bindings interface {
	Replace(previous, next Post) error
}

type Engine struct {
	Tx     Transaction
	Policy Policy
	Media  Bindings
	Source Source
	Actor  string
	Now    int64
	Tag    string
}

func (e Engine) ready() bool {
	return e.Tx != nil && e.Policy != nil && e.Source.Valid() && validID(e.Actor) && e.Now > 0
}
func (e Engine) prepare(p *Post) error {
	p.SourceInfo = nil
	p.CommentCount = nil
	p.Repost = nil
	p.CanRepost = false
	p.ViewerRepost = nil
	p.RepostCount = nil
	p.Likes = nil
	p.ViewerLiked = nil
	p.ChainLikes = nil
	if !e.ready() || p.Source != e.Source || p.Author != e.Actor {
		return ErrInvalid
	}
	return p.Validate()
}
func (e Engine) bind(old, next Post) error {
	has := func(p Post) bool { return p.Content != nil && len(p.Content.Attachments) > 0 }
	if e.Media == nil {
		if has(old) || has(next) {
			return ErrUnsupported
		}
		return nil
	}
	return e.Media.Replace(old, next)
}
func (e Engine) Create(p Post) (Post, error) {
	if err := e.prepare(&p); err != nil {
		return Post{}, err
	}
	if !e.Policy.Create(p) {
		return Post{}, ErrForbidden
	}
	old, found, err := e.Tx.Get(p.ID)
	if err != nil {
		return Post{}, err
	}
	if found {
		// Retrying a create must never resurrect a tombstone or overwrite an edit.
		a, _ := json.Marshal(struct {
			Source   Source
			Author   string
			Audience Audience
			Content  *Content
			Sealed   *Sealed
			Parent   *PostAddress
		}{p.Source, p.Author, p.Audience, p.Content, p.Sealed, p.RepostParent})
		b, _ := json.Marshal(struct {
			Source   Source
			Author   string
			Audience Audience
			Content  *Content
			Sealed   *Sealed
			Parent   *PostAddress
		}{old.Source, old.Author, old.Audience, old.Content, old.Sealed, old.RepostParent})
		if old.State == "published" && old.Revision == 1 && string(a) == string(b) {
			return old, nil
		}
		return Post{}, ErrConflict
	}
	seq, err := e.Tx.Next()
	if err != nil {
		return Post{}, err
	}
	p.State = "published"
	p.CreatedAt = e.Now
	p.UpdatedAt = e.Now
	p.Revision = 1
	p.Sequence = seq
	if err = e.bind(Post{}, p); err != nil {
		return Post{}, err
	}
	if err = e.Tx.Put(p); err != nil {
		return Post{}, err
	}
	return p, nil
}
func (e Engine) Get(id string) (Post, error) {
	if !e.ready() || !validID(id) {
		return Post{}, ErrInvalid
	}
	p, ok, err := e.Tx.Get(id)
	if err != nil {
		return Post{}, err
	}
	if !ok || p.Source != e.Source || p.State != "published" || !e.Policy.Read(p) {
		return Post{}, ErrNotFound
	}
	return p, nil
}
func (e Engine) Edit(p Post, expected uint64) (Post, error) {
	if err := e.prepare(&p); err != nil {
		return Post{}, err
	}
	old, err := e.Get(p.ID)
	if err != nil {
		return Post{}, err
	}
	if !e.Policy.Edit(old) || old.Author != e.Actor {
		return Post{}, ErrForbidden
	}
	if p.Content.Repost != nil || (old.Content != nil && old.Content.Repost != nil) {
		return Post{}, ErrUnsupported
	}
	if expected == 0 || old.Revision != expected {
		return Post{}, ErrConflict
	}
	// Editing content must preserve its audience.
	a, _ := json.Marshal(p.Audience)
	b, _ := json.Marshal(old.Audience)
	if string(a) != string(b) {
		return Post{}, ErrInvalid
	}
	p.CreatedAt = old.CreatedAt
	p.Sequence = old.Sequence
	p.Revision = old.Revision + 1
	p.State = old.State
	p.UpdatedAt = e.Now
	if p.UpdatedAt < old.UpdatedAt {
		p.UpdatedAt = old.UpdatedAt
	}
	if err = e.bind(old, p); err != nil {
		return Post{}, err
	}
	if err = e.Tx.Put(p); err != nil {
		return Post{}, err
	}
	return p, nil
}
func (e Engine) Delete(id string, expected uint64) error {
	old, err := e.Get(id)
	if err != nil {
		return err
	}
	if !e.Policy.Delete(old) {
		return ErrForbidden
	}
	if expected == 0 || old.Revision != expected {
		return ErrConflict
	}
	p := old
	p.Content = nil
	p.Sealed = nil
	p.State = "deleted"
	p.Revision++
	p.UpdatedAt = e.Now
	if p.UpdatedAt < old.UpdatedAt {
		p.UpdatedAt = old.UpdatedAt
	}
	if err = e.bind(old, p); err != nil {
		return err
	}
	return e.Tx.Put(p)
}

type Window struct {
	Head    uint64 `json:"head"`
	Before  uint64 `json:"before"`
	Started bool   `json:"started"`
	Tag     string `json:"tag,omitempty"`
}
type Page struct {
	Posts            []Post `json:"posts"`
	Window           Window `json:"window"`
	More             bool   `json:"more"`
	RepostsSupported bool   `json:"reposts_supported,omitempty"`
}

// List freezes the source sequence high-water mark, so concurrent inserts cannot
// enter later pages. Edits retain sequence; tombstones do not invalidate cursors.
// The source adapter enforces monotonic CreatedAt for chronological ordering.
func (e Engine) List(w Window, limit int) (Page, error) {
	if !e.ready() || limit < 1 || limit > 100 || (!w.Started && (w.Head != 0 || w.Before != 0)) || w.Before > w.Head {
		return Page{}, ErrInvalid
	}
	tag := ""
	if e.Tag != "" {
		var ok bool
		tag, ok = hashtags.Normalize(e.Tag)
		if !ok {
			return Page{}, ErrInvalid
		}
	}
	if (w.Started && w.Tag != tag) || (!w.Started && w.Tag != "") {
		return Page{}, ErrInvalid
	}
	rows := []Post{}
	head := w.Head
	ordered, indexed := e.Tx.(OrderedTransaction)
	if indexed && !w.Started {
		var err error
		head, err = ordered.Head()
		if err != nil {
			return Page{}, err
		}
	}
	stop := errors.New("social page complete")
	visit := func(p Post) error {
		if p.Source != e.Source {
			return ErrInvalid
		}
		if !w.Started && p.Sequence > head {
			head = p.Sequence
		}
		if w.Started && (p.Sequence > w.Head || w.Before != 0 && p.Sequence >= w.Before) {
			return nil
		}
		matches := tag == ""
		if !matches && p.Content != nil {
			for _, t := range p.Content.Hashtags {
				if t.Key == tag {
					matches = true
					break
				}
			}
		}
		if matches && p.State == "published" && e.Policy.Read(p) {
			rows = append(rows, p)
			if indexed && len(rows) > limit {
				return stop
			}
		}
		return nil
	}
	var err error
	if indexed {
		err = ordered.Descend(head, w.Before, visit)
	} else {
		err = e.Tx.Scan(visit)
	}
	if err != nil && !errors.Is(err, stop) {
		return Page{}, err
	}
	if !indexed {
		sort.Slice(rows, func(i, j int) bool { return rows[i].Sequence > rows[j].Sequence })
	}
	more := len(rows) > limit
	if more {
		rows = rows[:limit]
	}
	out := Page{Posts: rows, Window: Window{Head: head, Before: w.Before, Started: true, Tag: tag}, More: more}
	if len(rows) > 0 {
		out.Window.Before = rows[len(rows)-1].Sequence
	}
	return out, nil
}
