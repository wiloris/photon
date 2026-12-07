package social

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
)

// Reader is implemented by a network adapter or the server source dispatcher.
// It must recheck read authorization on every call, including cursor continuations.
type Reader interface {
	History(context.Context, Source, Window, int) (Page, error)
}
type Feed struct{ Reader Reader }
type FeedPage struct {
	Posts            []Post `json:"posts"`
	Cursor           string `json:"cursor,omitempty"`
	Tag              string `json:"tag,omitempty"`
	RepostsSupported bool   `json:"reposts_supported,omitempty"`
}
type feedCursor struct {
	Version int      `json:"v"`
	Query   string   `json:"q"`
	Windows []Window `json:"w"`
	Done    []bool   `json:"d"`
}

// List merges explicitly selected sources. Discovery is intentionally not part
// of feed construction. Each source has its own frozen high-water mark; only
// emitted records advance that source's position in the continuation cursor.
func (f Feed) List(ctx context.Context, sources []Source, cursor string, limit int) (FeedPage, error) {
	if f.Reader == nil || len(sources) == 0 || len(sources) > 200 || limit < 1 || limit > 100 || len(cursor) > 65536 {
		return FeedPage{}, ErrInvalid
	}
	sources = append([]Source(nil), sources...)
	sort.Slice(sources, func(i, j int) bool {
		if sources[i].Kind != sources[j].Kind {
			return sources[i].Kind < sources[j].Kind
		}
		return sources[i].ID < sources[j].ID
	})
	for i, s := range sources {
		if !s.Valid() || i > 0 && s == sources[i-1] {
			return FeedPage{}, ErrInvalid
		}
	}
	b, _ := json.Marshal(sources)
	hash := sha256.Sum256(b)
	query := hex.EncodeToString(hash[:])
	c := feedCursor{Version: 1, Query: query, Windows: make([]Window, len(sources)), Done: make([]bool, len(sources))}
	if cursor != "" {
		b, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil || json.Unmarshal(b, &c) != nil || c.Version != 1 || c.Query != query || len(c.Windows) != len(sources) || len(c.Done) != len(sources) {
			return FeedPage{}, ErrInvalid
		}
	}
	type candidate struct {
		post   Post
		source int
	}
	rows := []candidate{}
	pages := make([]Page, len(sources))
	for i, s := range sources {
		if c.Done[i] {
			continue
		}
		p, err := f.Reader.History(ctx, s, c.Windows[i], limit)
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrForbidden) {
			c.Done[i] = true
			continue
		}
		if err != nil {
			return FeedPage{}, err
		} // Never convert an unavailable source into an empty successful page.
		pages[i] = p
		if !c.Windows[i].Started {
			c.Windows[i] = Window{Head: p.Window.Head, Started: true}
		}
		for _, post := range p.Posts {
			rows = append(rows, candidate{post, i})
		}
		if len(p.Posts) == 0 && !p.More {
			c.Done[i] = true
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i].post, rows[j].post
		if a.CreatedAt != b.CreatedAt {
			return a.CreatedAt > b.CreatedAt
		}
		if a.Source != b.Source {
			if a.Source.Kind != b.Source.Kind {
				return a.Source.Kind < b.Source.Kind
			}
			return a.Source.ID < b.Source.ID
		}
		return a.Sequence > b.Sequence
	})
	if len(rows) > limit {
		rows = rows[:limit]
	}
	out := FeedPage{Posts: make([]Post, 0, len(rows))}
	used := make([]int, len(sources))
	for _, r := range rows {
		out.Posts = append(out.Posts, r.post)
		c.Windows[r.source].Before = r.post.Sequence
		used[r.source]++
	}
	more := false
	for i := range sources {
		if used[i] == len(pages[i].Posts) && !pages[i].More {
			c.Done[i] = true
		}
		more = more || !c.Done[i]
	}
	if more {
		b, _ := json.Marshal(c)
		out.Cursor = base64.RawURLEncoding.EncodeToString(b)
	}
	return out, nil
}
