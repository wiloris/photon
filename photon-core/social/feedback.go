package social

import (
	"strings"
	"unicode/utf8"
)

const MaxReportReasonBytes = 512

// PostActionRequest is the JSON wire payload for explicit publication actions:
//   - ACTION_SOCIAL_POST_LIKE (971)
//   - ACTION_SOCIAL_POST_BOOKMARK (972)
//   - ACTION_SOCIAL_POST_HIDE (973)
//   - ACTION_SOCIAL_POST_REPORT (974)
//
// Active defaults to true when nil. Setting Active=false revokes Like, Bookmark, or Hide idempotently.
type PostActionRequest struct {
	Source    Source `json:"source"`
	PostID    string `json:"post_id"`
	Active    *bool  `json:"active,omitempty"`
	Reason    string `json:"reason,omitempty"`
	RequestID string `json:"request_id,omitempty"`
}

func (r PostActionRequest) ValidTarget() bool {
	return r.Source.Kind == "user" && r.Source.Valid() && validID(r.PostID)
}

func (r PostActionRequest) DesiredActive() bool {
	if r.Active == nil {
		return true
	}
	return *r.Active
}

func NormalizeReportReason(reason string) (string, error) {
	if len(reason) > MaxReportReasonBytes || !utf8.ValidString(reason) {
		return "", ErrInvalid
	}
	return strings.TrimSpace(reason), nil
}

// PostActionResponse is returned for Like, Bookmark, Hide, and Report actions.
type PostActionResponse struct {
	Active  bool   `json:"active"`
	Likes   uint64 `json:"likes,omitempty"`
	Applied bool   `json:"applied"`
}

// AccountDeleteRequest is the JSON wire payload for ACTION_ACCOUNT_DELETE (247).
// Strictly authorizes self-deletion (caller deletes their own account only).
type AccountDeleteRequest struct {
	Confirm   bool   `json:"confirm"`
	RequestID string `json:"request_id,omitempty"`
}

// AccountDeleteResponse confirms idempotent account deletion.
type AccountDeleteResponse struct {
	AccountID string `json:"account_id"`
	Deleted   bool   `json:"deleted"`
	Applied   bool   `json:"applied"`
}

// Approved Stage 4.3 behavioral signal names (platform-independent: Android, iOS, Desktop).
// Passive impressions, seen, scroll, dwell-only tracking, and fast_close are strictly forbidden.
const (
	BehaviorPostOpen      = "post_open"
	BehaviorCommentsOpen  = "comments_open"
	BehaviorGalleryNav    = "gallery_nav"
	BehaviorVideoProgress = "video_progress"
	BehaviorVideoComplete = "video_complete"

	MinVideoProgressMs    int64   = 3000
	MinVideoProgressRatio float64 = 0.25
	MinVideoCompleteRatio float64 = 0.75
)

// PostBehaviorRequest is the platform-independent JSON wire payload for ACTION_SOCIAL_POST_BEHAVIOR (975).
type PostBehaviorRequest struct {
	Source       Source `json:"source"`
	PostID       string `json:"post_id"`
	Signal       string `json:"signal"`
	GallerySteps int    `json:"gallery_steps,omitempty"`
	WatchedMs    int64  `json:"watched_ms,omitempty"`
	DurationMs   int64  `json:"duration_ms,omitempty"`
	RequestID    string `json:"request_id,omitempty"`
}

func (r PostBehaviorRequest) ValidTarget() bool {
	return r.Source.Kind == "user" && r.Source.Valid() && validID(r.PostID)
}

func (r PostBehaviorRequest) ValidSignal() bool {
	switch r.Signal {
	case BehaviorPostOpen, BehaviorCommentsOpen, BehaviorGalleryNav, BehaviorVideoProgress, BehaviorVideoComplete:
		return true
	default:
		return false
	}
}

// PostBehaviorResponse confirms idempotent behavioral signal ingestion (never fails UX on rate limit).
type PostBehaviorResponse struct {
	Applied     bool `json:"applied"`
	RateLimited bool `json:"rate_limited,omitempty"`
}
