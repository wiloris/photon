// Package social defines publications independently of chat messages and localfeed.
package social

import (
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/wiloris/photon/photon-core/hashtags"
)

var (
	ErrInvalid     = errors.New("social_invalid")
	ErrNotFound    = errors.New("social_not_found")
	ErrForbidden   = errors.New("social_forbidden")
	ErrConflict    = errors.New("social_conflict")
	ErrUnsupported = errors.New("social_unsupported")
)

const MaxBodyBytes = 64 << 10

type Source struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

func (s Source) Valid() bool {
	return (s.Kind == "user" || s.Kind == "group" || s.Kind == "channel") && validID(s.ID)
}
func validID(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

type Audience struct {
	Kind       string   `json:"kind"` // public, followers, restricted, members
	Recipients []string `json:"recipients,omitempty"`
}

func (a Audience) Validate(s Source) error {
	switch a.Kind {
	case "public":
	case "followers":
		if s.Kind != "user" {
			return ErrInvalid
		}
	case "members":
		if s.Kind == "user" {
			return ErrInvalid
		}
	case "restricted":
		if s.Kind != "user" || len(a.Recipients) == 0 || len(a.Recipients) > 200 {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	if a.Kind != "restricted" && len(a.Recipients) != 0 {
		return ErrInvalid
	}
	seen := map[string]bool{}
	for _, id := range a.Recipients {
		if !validID(id) || seen[id] {
			return ErrInvalid
		}
		seen[id] = true
	}
	return nil
}

// Attachment contains an opaque Media object reference, never a file URL or key.
// The publication adapter must atomically bind it through the Media subsystem.
type Attachment struct {
	MediaID    string       `json:"media_id"`
	Kind       string       `json:"kind"`
	ThumbID    string       `json:"thumb_id,omitempty"`
	Width      int          `json:"width,omitempty"`
	Height     int          `json:"height,omitempty"`
	DurationMs int64        `json:"duration_ms,omitempty"`
	Original   *MediaObject `json:"original,omitempty"`
	Thumb      *MediaObject `json:"thumb,omitempty"`
}

// MediaObject is populated by the publication adapter from verified uploads.
type MediaObject struct {
	MediaID string `json:"media_id"`
	Mime    string `json:"mime"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
}

// PostAddress identifies a publication within its immutable source.
type PostAddress struct {
	Source Source `json:"source"`
	PostID string `json:"post_id"`
}

func (a PostAddress) ValidProfilePost() bool {
	return a.Source.Kind == "user" && a.Source.Valid() && validID(a.PostID)
}

type Content struct {
	Text        string         `json:"text"`
	Links       []string       `json:"links,omitempty"`
	Attachments []Attachment   `json:"attachments,omitempty"`
	Hashtags    []hashtags.Tag `json:"hashtags,omitempty"`
	Repost      *PostAddress   `json:"repost,omitempty"`
}

func (c *Content) Normalize() error {
	if c.Repost != nil {
		if !c.Repost.ValidProfilePost() || c.Text != "" || len(c.Links)+len(c.Attachments)+len(c.Hashtags) != 0 {
			return ErrInvalid
		}
		return nil
	}
	if !utf8.ValidString(c.Text) || len(c.Text) > 32<<10 || len(c.Links) > 10 || len(c.Attachments) > 10 {
		return ErrInvalid
	}
	if strings.TrimSpace(c.Text) == "" && len(c.Links) == 0 && len(c.Attachments) == 0 {
		return ErrInvalid
	}
	for _, link := range c.Links {
		u, err := url.Parse(link)
		if err != nil || len(link) > 4096 || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil {
			return ErrInvalid
		}
	}
	seen := map[string]bool{}
	for _, a := range c.Attachments {
		if !validID(a.MediaID) || seen[a.MediaID] || (a.Kind != "photo" && a.Kind != "video") {
			return ErrInvalid
		}
		seen[a.MediaID] = true
	}
	c.Hashtags = hashtags.Extract(c.Text).Tags
	b, err := json.Marshal(c)
	if err != nil || len(b) > MaxBodyBytes {
		return ErrInvalid
	}
	return nil
}

// Sealed is retained for decoding and explicitly rejecting obsolete requests.
type Sealed struct {
	Suite      string            `json:"suite"`
	Ciphertext []byte            `json:"ciphertext"`
	Envelopes  map[string][]byte `json:"envelopes"` // authenticated device ID -> wrapped content key
}
type Post struct {
	SourceInfo   *SourceInfo `json:"source_info,omitempty"`
	CommentCount *uint64     `json:"comment_count,omitempty"`
	Repost       *RepostView `json:"repost,omitempty"`
	CanRepost    bool        `json:"can_repost,omitempty"`
	ID           string      `json:"id"`
	Source       Source      `json:"source"`
	Author       string      `json:"author,omitempty"`
	Audience     Audience    `json:"audience"`
	Content      *Content    `json:"content,omitempty"`
	Sealed       *Sealed     `json:"sealed,omitempty"`
	State        string      `json:"state"`
	CreatedAt    int64       `json:"created_at"`
	UpdatedAt    int64       `json:"updated_at"`
	Revision     uint64      `json:"revision"`
	Sequence     uint64      `json:"sequence"`

	// ViewerRepost identifies the requesting user's active repost of this original.
	ViewerRepost *RepostReceipt `json:"viewer_repost,omitempty"`
	// RepostCount is set on eligible originals and counts reposts visible to the viewer.
	RepostCount *uint64 `json:"repost_count,omitempty"`
	// RepostParent records the immediate wrapper used when resharing. It survives
	// deletion so descendants retain their provenance. Response projections redact it.
	RepostParent *PostAddress `json:"repost_parent,omitempty"`
	Likes        *uint64      `json:"likes,omitempty"`
	ViewerLiked  *bool        `json:"viewer_liked,omitempty"`
	ChainLikes   *uint64      `json:"chain_likes,omitempty"`
}

type RepostReceipt struct {
	ID       string `json:"id"`
	Revision uint64 `json:"revision"`
}

func (p *Post) Validate() error {
	if !validID(p.ID) || !p.Source.Valid() || !validID(p.Author) {
		return ErrInvalid
	}
	if err := p.Audience.Validate(p.Source); err != nil {
		return err
	}
	if p.Sealed != nil {
		return ErrUnsupported
	}
	if p.Content == nil {
		return ErrInvalid
	}
	if p.Content.Repost != nil && (p.Source.Kind != "user" || p.Source.ID != p.Author ||
		p.Audience.Kind != "public" || *p.Content.Repost == (PostAddress{Source: p.Source, PostID: p.ID})) {
		return ErrInvalid
	}
	if p.RepostParent != nil && (p.Content.Repost == nil || !p.RepostParent.ValidProfilePost() ||
		*p.RepostParent == *p.Content.Repost || *p.RepostParent == (PostAddress{Source: p.Source, PostID: p.ID})) {
		return ErrInvalid
	}
	return p.Content.Normalize()
}
