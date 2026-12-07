package social

import (
	"errors"
	"testing"

	"github.com/wiloris/photon/photon-core/hashtags"
)

func TestRepostContentAndImmutableType(t *testing.T) {
	user := Source{Kind: "user", ID: "123456789"}
	e := engine(user)
	ref := PostAddress{Source: Source{Kind: "user", ID: "987654321"}, PostID: "original"}
	valid := post(user, "shared")
	valid.Content = &Content{Repost: &ref}
	for name, corrupt := range map[string]func(*Post){
		"secret text": func(p *Post) { p.Content.Text = "copied #peace" },
		"link":        func(p *Post) { p.Content.Links = []string{"https://example.com/"} },
		"media":       func(p *Post) { p.Content.Attachments = []Attachment{{MediaID: "media", Kind: "photo"}} },
		"hashtags":    func(p *Post) { p.Content.Hashtags = hashtags.Extract("#peace").Tags },
		"audience":    func(p *Post) { p.Audience = Audience{Kind: "restricted", Recipients: []string{"1"}} },
		"owner":       func(p *Post) { p.Author = "42" },
		"self":        func(p *Post) { p.Content.Repost = &PostAddress{Source: p.Source, PostID: p.ID} },
		"channel":     func(p *Post) { p.Content.Repost = &PostAddress{Source: Source{"channel", "c"}, PostID: "p"} },
	} {
		t.Run(name, func(t *testing.T) {
			p := valid
			content := *valid.Content
			p.Content = &content
			corrupt(&p)
			if err := p.Validate(); !errors.Is(err, ErrInvalid) {
				t.Fatalf("accepted unsupported content: %v", err)
			}
		})
	}
	valid.Repost = &RepostView{Status: "available"}
	valid.CanRepost = true
	valid.ViewerRepost = &RepostReceipt{ID: "forged", Revision: 7}
	count := uint64(99)
	valid.RepostCount = &count
	valid.Likes, valid.ChainLikes = &count, &count
	liked := true
	valid.ViewerLiked = &liked
	saved, err := e.Create(valid)
	if err != nil || saved.Repost != nil || saved.CanRepost || saved.ViewerRepost != nil ||
		saved.RepostCount != nil || saved.Likes != nil || saved.ChainLikes != nil ||
		saved.ViewerLiked != nil || *saved.Content.Repost != ref {
		t.Fatalf("stored projection or missing reference: %+v %v", saved, err)
	}
	if _, err := e.Edit(post(user, valid.ID), 1); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("repost converted to ordinary post: %v", err)
	}
	if _, err := e.Create(post(user, "ordinary")); err != nil {
		t.Fatal(err)
	}
	valid.ID = "ordinary"
	if _, err := e.Edit(valid, 1); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("ordinary post converted to repost: %v", err)
	}
}

func TestRepostParentIsImmutableAndSurvivesDeletion(t *testing.T) {
	user := Source{Kind: "user", ID: "123456789"}
	e := engine(user)
	ref := PostAddress{Source: Source{Kind: "user", ID: "987654321"}, PostID: "root"}
	parent := PostAddress{Source: Source{Kind: "user", ID: "112233445"}, PostID: "parent"}
	share := post(user, "child")
	share.Content = &Content{Repost: &ref}
	share.RepostParent = &parent
	if _, err := e.Create(share); err != nil {
		t.Fatal(err)
	}
	share.RepostParent = nil
	if _, err := e.Create(share); !errors.Is(err, ErrConflict) {
		t.Fatalf("retry replaced the stored parent: %v", err)
	}
	if err := e.Delete(share.ID, 1); err != nil {
		t.Fatal(err)
	}
	deleted, found, err := e.Tx.Get(share.ID)
	if err != nil || !found || deleted.State != "deleted" || deleted.Content != nil ||
		deleted.RepostParent == nil || *deleted.RepostParent != parent {
		t.Fatalf("deleted repost lost its provenance: %+v %v", deleted, err)
	}
}
