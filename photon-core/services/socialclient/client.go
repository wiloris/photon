// Package socialclient provides the shared social API over the existing session.
package socialclient

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/wiloris/photon/photon-core/protobuf"
	"github.com/wiloris/photon/photon-core/services/session"
	"github.com/wiloris/photon/photon-core/social"
)

type Session interface {
	Do(context.Context, int32, []byte) (session.Response, error)
}
type Client struct{ Session Session }
type Rejection struct{ Code string }

func (e *Rejection) Error() string { return e.Code }
func (e *Rejection) Unwrap() error {
	for _, err := range []error{social.ErrInvalid, social.ErrNotFound, social.ErrForbidden, social.ErrConflict, social.ErrUnsupported} {
		if e.Code == err.Error() {
			return err
		}
	}
	return nil
}

func NewID() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
func (c Client) call(ctx context.Context, action int32, req, out any) error {
	if c.Session == nil {
		return social.ErrInvalid
	}
	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	res, err := c.Session.Do(ctx, action, b)
	if err != nil {
		return err
	}
	if !res.OK {
		return &Rejection{Code: res.Error}
	}
	if out == nil {
		return nil
	}
	if err = json.Unmarshal(res.Data, out); err != nil {
		return fmt.Errorf("social response: %w", err)
	}
	return nil
}
func (c Client) Create(ctx context.Context, p social.Post) (social.Post, error) {
	if err := p.Validate(); err != nil {
		return social.Post{}, err
	}
	var out social.Post
	err := c.call(ctx, 960, map[string]any{"source": p.Source, "post": p}, &out)
	return out, err
}
func (c Client) Edit(ctx context.Context, p social.Post, expected uint64) (social.Post, error) {
	if err := p.Validate(); err != nil {
		return social.Post{}, err
	}
	if expected == 0 {
		return social.Post{}, social.ErrInvalid
	}
	var out social.Post
	err := c.call(ctx, 961, map[string]any{"source": p.Source, "post": p, "expected_revision": expected}, &out)
	return out, err
}
func (c Client) Delete(ctx context.Context, s social.Source, id string, expected uint64) error {
	if !s.Valid() || id == "" || expected == 0 {
		return social.ErrInvalid
	}
	return c.call(ctx, 962, map[string]any{"source": s, "id": id, "expected_revision": expected}, nil)
}
func (c Client) Get(ctx context.Context, s social.Source, id string) (social.Post, error) {
	var out social.Post
	err := c.call(ctx, 963, map[string]any{"source": s, "id": id}, &out)
	return out, err
}

// OpenRepost reads an original through the indicated repost with fresh access checks.
func (c Client) OpenRepost(ctx context.Context, original, via social.PostAddress) (social.Post, error) {
	if !original.ValidProfilePost() || !via.ValidProfilePost() {
		return social.Post{}, social.ErrInvalid
	}
	var out social.Post
	err := c.call(ctx, 963, map[string]any{"source": original.Source, "id": original.PostID, "via_repost": via}, &out)
	return out, err
}
func (c Client) History(ctx context.Context, s social.Source, w social.Window, limit int) (social.Page, error) {
	var out social.Page
	err := c.call(ctx, 964, map[string]any{"source": s, "window": w, "limit": limit}, &out)
	return out, err
}
func (c Client) Feed(ctx context.Context, sources []social.Source, cursor string, limit int) (social.FeedPage, error) {
	var out social.FeedPage
	err := c.call(ctx, 965, map[string]any{"sources": sources, "cursor": cursor, "limit": limit}, &out)
	return out, err
}

// SearchTag returns visible public profile publications across sources.
func (c Client) SearchTag(ctx context.Context, tag, cursor string, limit int) (social.FeedPage, error) {
	var out social.FeedPage
	err := c.call(ctx, 965, map[string]any{"tag": tag, "cursor": cursor, "limit": limit}, &out)
	return out, err
}

func (c Client) Comments(ctx context.Context, src social.Source, postID string, before uint64, limit int) (social.CommentPage, error) {
	var out social.CommentPage
	err := c.call(ctx, int32(protobuf.Action_ACTION_SOCIAL_COMMENT_LIST),
		social.CommentRequest{Source: src, PostID: postID, Before: before, Limit: limit}, &out)
	return out, err
}

func (c Client) CommentBranch(ctx context.Context, src social.Source, postID, parentID string, before uint64, limit int) (social.CommentPage, error) {
	var out social.CommentPage
	err := c.call(ctx, int32(protobuf.Action_ACTION_SOCIAL_COMMENT_LIST),
		social.CommentRequest{Source: src, PostID: postID, Threaded: true, ParentID: parentID, Before: before, Limit: limit}, &out)
	return out, err
}

func (c Client) ReplyToComment(ctx context.Context, src social.Source, postID, parentID, id, text string) (social.CommentMutation, error) {
	return c.commentMutation(ctx, protobuf.Action_ACTION_SOCIAL_COMMENT_CREATE,
		social.CommentRequest{Source: src, PostID: postID, ParentID: parentID, ID: id, Text: text})
}

func (c Client) CreateCommentWithImage(ctx context.Context, src social.Source, postID, parentID, id, text, imageID string) (social.CommentMutation, error) {
	return c.commentMutation(ctx, protobuf.Action_ACTION_SOCIAL_COMMENT_CREATE,
		social.CommentRequest{Source: src, PostID: postID, ParentID: parentID, ID: id, Text: text, ImageID: imageID})
}

func (c Client) SetCommentLike(ctx context.Context, src social.Source, postID, id string, liked bool) (social.CommentMutation, error) {
	return c.commentMutation(ctx, protobuf.Action_ACTION_SOCIAL_COMMENT_LIKE,
		social.CommentRequest{Source: src, PostID: postID, ID: id, Liked: &liked})
}

func (c Client) CreateComment(ctx context.Context, src social.Source, postID, id, text string) (social.CommentMutation, error) {
	return c.commentMutation(ctx, protobuf.Action_ACTION_SOCIAL_COMMENT_CREATE,
		social.CommentRequest{Source: src, PostID: postID, ID: id, Text: text})
}

func (c Client) EditComment(ctx context.Context, src social.Source, postID, id, text string, revision uint64) (social.CommentMutation, error) {
	return c.commentMutation(ctx, protobuf.Action_ACTION_SOCIAL_COMMENT_EDIT,
		social.CommentRequest{Source: src, PostID: postID, ID: id, Text: text, Expected: revision})
}

func (c Client) DeleteComment(ctx context.Context, src social.Source, postID, id string, revision uint64) (social.CommentMutation, error) {
	return c.commentMutation(ctx, protobuf.Action_ACTION_SOCIAL_COMMENT_DELETE,
		social.CommentRequest{Source: src, PostID: postID, ID: id, Expected: revision})
}

func (c Client) commentMutation(ctx context.Context, action protobuf.Action, req social.CommentRequest) (social.CommentMutation, error) {
	var out social.CommentMutation
	err := c.call(ctx, int32(action), req, &out)
	return out, err
}

var _ social.Reader = Client{}

// ByTag returns public publications from a source using the shared hashtag rule.
func (c Client) ByTag(ctx context.Context, s social.Source, tag string, w social.Window, limit int) (social.Page, error) {
	var out social.Page
	err := c.call(ctx, 964, map[string]any{"source": s, "tag": tag, "window": w, "limit": limit}, &out)
	return out, err
}

func (c Client) SetPostLike(ctx context.Context, src social.Source, postID string, active bool, requestID string) (social.PostActionResponse, error) {
	return c.postFeedback(ctx, protobuf.Action_ACTION_SOCIAL_POST_LIKE, social.PostActionRequest{
		Source: src, PostID: postID, Active: &active, RequestID: requestID,
	})
}

func (c Client) SetPostBookmark(ctx context.Context, src social.Source, postID string, active bool, requestID string) (social.PostActionResponse, error) {
	return c.postFeedback(ctx, protobuf.Action_ACTION_SOCIAL_POST_BOOKMARK, social.PostActionRequest{
		Source: src, PostID: postID, Active: &active, RequestID: requestID,
	})
}

func (c Client) SetPostHide(ctx context.Context, src social.Source, postID string, active bool, requestID string) (social.PostActionResponse, error) {
	return c.postFeedback(ctx, protobuf.Action_ACTION_SOCIAL_POST_HIDE, social.PostActionRequest{
		Source: src, PostID: postID, Active: &active, RequestID: requestID,
	})
}

func (c Client) ReportPost(ctx context.Context, src social.Source, postID, reason, requestID string) (social.PostActionResponse, error) {
	t := true
	return c.postFeedback(ctx, protobuf.Action_ACTION_SOCIAL_POST_REPORT, social.PostActionRequest{
		Source: src, PostID: postID, Active: &t, Reason: reason, RequestID: requestID,
	})
}

func (c Client) postFeedback(ctx context.Context, action protobuf.Action, req social.PostActionRequest) (social.PostActionResponse, error) {
	var out social.PostActionResponse
	err := c.call(ctx, int32(action), req, &out)
	return out, err
}

func (c Client) DeleteAccount(ctx context.Context, confirm bool, requestID string) (social.AccountDeleteResponse, error) {
	var out social.AccountDeleteResponse
	err := c.call(ctx, int32(protobuf.Action_ACTION_ACCOUNT_DELETE), social.AccountDeleteRequest{
		Confirm: confirm, RequestID: requestID,
	}, &out)
	return out, err
}

func (c Client) RecordPostBehavior(ctx context.Context, req social.PostBehaviorRequest) (social.PostBehaviorResponse, error) {
	var out social.PostBehaviorResponse
	err := c.call(ctx, int32(protobuf.Action_ACTION_SOCIAL_POST_BEHAVIOR), req, &out)
	return out, err
}
