package session

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	photonpb "github.com/wiloris/photon/photon-core/protobuf"
	"github.com/wiloris/photon/photon-core/services/autodial"
	"github.com/wiloris/photon/photon-core/services/diag"
)

// Retry a network exchange within its original deadline. A registration
// request is eligible only until the first Write, which may send even on error.
func RetryExchange[T any](ctx context.Context, exchange func() (T, bool, error)) (T, error) {
	var last error
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, exchangeDeadline(err, last)
		}
		result, retry, err := exchange()
		if ctx.Err() == context.DeadlineExceeded && err != nil {
			return result, exchangeDeadline(err, last)
		}
		if !retry || attempt == 2 || ctx.Err() != nil {
			return result, err
		}
		last = err
		wait := Jitter(time.Duration(1<<attempt) * 250 * time.Millisecond)
		diag.NetworkStage(ctx, "retry", wait, err)
		delay := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			delay.Stop()
			return result, exchangeDeadline(ctx.Err(), last)
		case <-delay.C:
		}
	}
}

func exchangeDeadline(err, last error) error {
	var routes *autodial.ErrNoRoute
	if errors.Is(err, context.DeadlineExceeded) && errors.As(last, &routes) && !routes.Stopped {
		return last
	}
	return err
}

func IsTransientExchange(err error) bool {
	if err == nil || autodial.IsSecurityFailure(err) || errors.Is(err, context.Canceled) {
		return false
	}
	var routes *autodial.ErrNoRoute
	if errors.As(err, &routes) {
		return !routes.Stopped
	}
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ports.ErrConnectionClosed) ||
		errors.Is(err, ports.ErrStreamAborted) || errors.Is(err, ErrConnectionLost) || autodial.DefaultFallback(err)
}

// MayRepeatAction is an allowlist of remote reads. A transport failure alone
// cannot establish whether the server processed a mutating action.
func MayRepeatAction(action int32, payload []byte) bool {
	switch photonpb.Action(action) {
	case photonpb.Action_ACTION_GET_FEED,
		photonpb.Action_ACTION_GET_THREAD,
		photonpb.Action_ACTION_GET_PINNED_POSTS,
		photonpb.Action_ACTION_SEARCH_POSTS,
		photonpb.Action_ACTION_GET_REACTIONS,
		photonpb.Action_ACTION_GET_POST_SOCIAL_INFO,
		photonpb.Action_ACTION_GET_ME,
		photonpb.Action_ACTION_GET_USER,
		photonpb.Action_ACTION_GET_USERS,
		photonpb.Action_ACTION_GET_USER_STATUS,
		photonpb.Action_ACTION_GET_USER_PROFILE,
		photonpb.Action_ACTION_SEARCH_USERS,
		photonpb.Action_ACTION_GET_USERS_BY_IDS,
		photonpb.Action_ACTION_GET_USER_AVATAR,
		photonpb.Action_ACTION_GET_MY_PHOTON_PROFILE,
		photonpb.Action_ACTION_FIND_BY_PHOTON_ID,
		photonpb.Action_ACTION_LIST_DIRECT_MESSAGES,
		photonpb.Action_ACTION_LIST_DIRECT_CONVERSATIONS,
		photonpb.Action_ACTION_LIST_DIRECT_MESSAGES_V2,
		photonpb.Action_ACTION_LIST_DIRECT_MESSAGES_BEFORE,
		photonpb.Action_ACTION_FIND_BY_USERNAME,
		photonpb.Action_ACTION_RESOLVE_USERNAME,
		photonpb.Action_ACTION_CONVERSATION_SYNC,
		photonpb.Action_ACTION_SOCIAL_GET,
		photonpb.Action_ACTION_SOCIAL_HISTORY,
		photonpb.Action_ACTION_SOCIAL_FEED,
		photonpb.Action_ACTION_SOCIAL_COMMENT_LIST,
		photonpb.Action_ACTION_DEVICE_LIST,
		photonpb.Action_ACTION_MLS_OP_STATUS:
		return true
	case photonpb.Action_ACTION_DEVICE_LOGIN_METHOD:
		var query struct {
			Receipt bool   `json:"receipt"`
			Current string `json:"current_token"`
			Target  string `json:"target_token"`
		}
		return json.Unmarshal(payload, &query) == nil && query.Receipt && query.Current == "" && query.Target == ""
	}
	return false
}

// Jitter spreads reconnects after a shared outage.
func Jitter(delay time.Duration) time.Duration {
	if delay <= 0 {
		return 0
	}
	return delay/2 + time.Duration(rand.Int64N(int64(delay)))
}
