package dispatcher

import (
	"context"
	"errors"
	"fmt"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	rule "github.com/wiloris/photon/photon-core/hashtags"
	"github.com/wiloris/photon/photon-core/ports"
	photonpb "github.com/wiloris/photon/photon-core/protobuf"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/hashtags"
	"github.com/wiloris/photon/photon-core/services/session"
)

// Photon Hashtags на устройстве (ADR-151, PHOTON_HASHTAGS_ARCHITECTURE.md §5.1, §6): 821 — правило без
// хранилища; 822–825 — проекция расшифрованных сообщений E2EE. Сети нет ни в одном из них.

const (
	actionHashtagsExtract = int32(photonpb.Action_ACTION_LOCAL_HASHTAGS_EXTRACT)
	actionHashtagsIndex   = int32(photonpb.Action_ACTION_LOCAL_HASHTAGS_INDEX)
	actionHashtagsSearch  = int32(photonpb.Action_ACTION_LOCAL_HASHTAGS_SEARCH)
	actionHashtagsSuggest = int32(photonpb.Action_ACTION_LOCAL_HASHTAGS_SUGGEST)
	actionHashtagsStats   = int32(photonpb.Action_ACTION_LOCAL_HASHTAGS_STATS)

	// hashtagsMaxText — предел текста 821 (≈ 4 предела сообщения 16383 рун по 1 байту; 64 КиБ).
	hashtagsMaxText = 64 << 10
	// hashtagsIndexConvs, hashtagsIndexVisits — шаги и обходы разговоров одним 822 без conversation_id.
	hashtagsIndexConvs  = 4
	hashtagsIndexVisits = 64
)

func isHashtagsAction(a int32) bool { return a >= actionHashtagsExtract && a <= actionHashtagsStats }

// openHashtags — проекция аккаунта на ключе состояния E2EE. Под e2eeMu (или в New до выдачи инстанса).
// Сбой открытия не мешает E2EE: действия 822–825 отвечают hashtags_unavailable.
func (d *Dispatcher) openHashtags(account string) {
	d.closeHashtags()
	s, err := hashtags.New(d.ctx, d.st, aesgcm.New(), d.e2eeKey, account)
	d.hashtags, d.hashtagsErr = s, err
}

func (d *Dispatcher) closeHashtags() {
	if d.hashtags != nil {
		d.hashtags.Close()
	}
	d.hashtags, d.hashtagsErr = nil, nil
}

// invalidateHashtags — в транзакции сброса E2EE или замены аккаунта: источник обнуляет ревизии, прежний
// чекпоинт иначе совпал бы с новым. Нет namespace — нечего снимать.
func invalidateHashtags(tx ports.WriteTx, account string) error {
	err := hashtags.InvalidateLocal(tx, account)
	if errors.Is(err, ports.ErrNamespaceNotFound) {
		return nil
	}
	return err
}

func hashtagSource(svc *e2ee.Service, conv string) hashtags.Source {
	src := svc.TextSource(conv)
	return func(ctx context.Context, tx ports.ReadTx, after uint64, limit int) (hashtags.Batch, error) {
		b, err := src(ctx, tx, after, limit)
		out := hashtags.Batch{Revision: b.Revision, Generation: b.Generation, After: b.After, More: b.More}
		for _, it := range b.Items {
			out.Messages = append(out.Messages, hashtags.Message{Seq: it.Seq, Text: it.Text})
		}
		return out, err
	}
}

func (d *Dispatcher) hashtagsAction(ctx context.Context, action int32, payload []byte) ([]byte, error) {
	reject := func(code string) ([]byte, error) { return envelope(session.Response{OK: false, Error: code}) }
	var req struct {
		Version uint32 `json:"version"`
		Text    string `json:"text"`
		Conv    string `json:"conversation_id"`
		Tag     string `json:"tag"`
		Prefix  string `json:"prefix"`
		Mode    string `json:"mode"`
		Cursor  string `json:"cursor"`
		Limit   int    `json:"limit"`
	}
	if err := decodeRequest(payload, &req); err != nil {
		return nil, err
	}
	if req.Version != 1 {
		return reject("unsupported_hashtags_version")
	}
	if action == actionHashtagsExtract {
		if len(req.Text) > hashtagsMaxText {
			return nil, fmt.Errorf("%w: text exceeds %d bytes", session.ErrInvalidPayload, hashtagsMaxText)
		}
		r := rule.Extract(req.Text)
		return okEnvelope(struct {
			RuleVersion int `json:"rule_version"`
			rule.Result
		}{rule.RuleVersion, r})
	}

	// Тот же замок, что у Media: смена аккаунта и сброс E2EE не идут параллельно с проекцией.
	d.e2eeMu.Lock()
	defer d.e2eeMu.Unlock()
	if d.e2ee == nil {
		return reject("e2ee_not_set_up")
	}
	if d.hashtags == nil {
		return reject("hashtags_unavailable")
	}
	svc := d.e2ee.Service()
	st := d.hashtags
	src := func(conv string) hashtags.Source {
		if conv == "" {
			return nil
		}
		return hashtagSource(svc, conv)
	}
	if req.Limit == 0 {
		req.Limit = 20
	}
	var out any
	var err error
	switch action {
	case actionHashtagsIndex:
		out, err = d.hashtagsIndex(ctx, svc, st, req.Conv)
	case actionHashtagsSearch:
		out, err = st.Search(ctx, req.Conv, req.Tag, req.Cursor, req.Limit, src(req.Conv))
	case actionHashtagsSuggest:
		if req.Mode != "" && req.Mode != "prefix" && req.Mode != "contains" {
			return nil, fmt.Errorf("%w: mode", session.ErrInvalidPayload)
		}
		out, err = st.Suggest(ctx, req.Prefix, req.Conv, req.Mode == "contains", req.Limit, src(req.Conv))
	case actionHashtagsStats:
		out, err = st.Stats(ctx, req.Tag, req.Conv, src(req.Conv))
	default:
		return nil, fmt.Errorf("%w: %d", session.ErrUnknownAction, action)
	}
	switch {
	case err == nil:
		return okEnvelope(out)
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case errors.Is(err, hashtags.ErrInvalid):
		return nil, fmt.Errorf("%w: %v", session.ErrInvalidPayload, err)
	case errors.Is(err, hashtags.ErrCursor):
		return reject("hashtags_cursor_invalid")
	case errors.Is(err, hashtags.ErrCorrupt):
		// Разговор уже переведён в перестройку: повтор вызова продолжит её.
		return reject("hashtags_rebuilding")
	}
	return nil, fmt.Errorf("dispatcher: hashtags: %w", err)
}

// hashtagsIndex — 822: шаг одного разговора или обход реестра E2EE (не больше hashtagsIndexConvs шагов с
// работой и hashtagsIndexVisits разговоров). indexing=true — повторить.
func (d *Dispatcher) hashtagsIndex(ctx context.Context, svc *e2ee.Service, st *hashtags.Store, conv string) (any, error) {
	type result struct {
		Indexing      bool `json:"indexing"`
		Conversations int  `json:"conversations"`
	}
	var r result
	if conv != "" {
		more, err := st.Step(ctx, conv, hashtagSource(svc, conv))
		if err != nil {
			return nil, err
		}
		r.Indexing = more
	} else {
		convs, err := svc.Conversations(ctx)
		if err != nil {
			return nil, err
		}
		// Обход продолжается с места прошлого вызова (d.hashtagsResume) по кругу; indexing=false — только когда
		// подряд проверены все разговоры и ни один не потребовал работы (d.hashtagsStreak).
		begin := 0
		for begin < len(convs) && convs[begin] <= d.hashtagsResume {
			begin++
		}
		worked, pinned := 0, false
		for visited := 0; visited < len(convs) && visited < hashtagsIndexVisits && worked < hashtagsIndexConvs; visited++ {
			i := (begin + visited) % len(convs)
			more, err := st.Step(ctx, convs[i], hashtagSource(svc, convs[i]))
			if err != nil {
				return nil, err
			}
			switch {
			case more:
				worked, d.hashtagsStreak = worked+1, 0
				if !pinned { // первый недоделанный — первым в следующем вызове
					pinned, d.hashtagsResume = true, ""
					if i > 0 {
						d.hashtagsResume = convs[i-1]
					}
				}
			default:
				d.hashtagsStreak++
				if !pinned {
					d.hashtagsResume = convs[i]
				}
			}
		}
		r.Indexing = d.hashtagsStreak < len(convs)
	}
	n, err := st.Conversations(ctx)
	r.Conversations = n
	return r, err
}
