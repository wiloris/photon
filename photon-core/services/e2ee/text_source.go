package e2ee

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/wiloris/photon/photon-core/ports"
)

// TextItem — текст расшифрованного сообщения на его месте в порядке MLS. Пустой текст — удалённое или
// непроверенное (invalid, unsupported, binding_mismatch): место учитывается, содержимое не выдаётся.
type TextItem struct {
	Seq  uint64
	Text string
}

func (t TextItem) String() string   { return "e2ee.TextItem{redacted}" }
func (t TextItem) GoString() string { return t.String() }

// TextBatch — порция текстов и ревизия сообщений разговора (как у GallerySource).
type TextBatch struct {
	Revision, Generation, After uint64
	More                        bool
	Items                       []TextItem
}

// TextSource — тексты сообщений разговора строго после after, не больше limit, в транзакции вызывающего:
// производные проекции (теги, PHOTON_HASHTAGS_ARCHITECTURE.md §6.1) фиксируются вместе со снимком источника.
// limit=0 — только ревизия. Вызывающий обязан использовать то же Storage, что Service.
func (s *Service) TextSource(conv string) func(context.Context, ports.ReadTx, uint64, int) (TextBatch, error) {
	return func(ctx context.Context, tx ports.ReadTx, after uint64, limit int) (TextBatch, error) {
		var out TextBatch
		r, err := s.messageRevision(ctx, tx, conv)
		if err != nil {
			return out, err
		}
		out.Revision, out.Generation, out.After = r.Revision, r.Generation, after
		if limit == 0 {
			return out, nil
		}
		stop := errors.New("page end")
		err = tx.ForEachPrefixFrom(Namespace, []byte(msgPrefix+conv+"/"), []byte(msgKey(conv, after)), func(k, _ []byte) error {
			if len(out.Items) == limit {
				out.More = true
				return stop
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			b, err := s.getSecret(ctx, tx, string(k))
			if err != nil {
				return err
			}
			defer clear(b)
			var m Message
			if json.Unmarshal(b, &m) != nil || string(k) != msgKey(conv, m.Seq) || m.Seq <= after {
				return errors.New("e2ee: corrupt text source")
			}
			it := TextItem{Seq: m.Seq}
			if v := m.View(); v.Status == "" || v.Status == "available" {
				it.Text = v.Text
			}
			out.Items = append(out.Items, it)
			out.After = m.Seq
			return nil
		})
		if errors.Is(err, stop) {
			err = nil
		}
		return out, err
	}
}

// Conversations — разговоры с состоянием E2EE на устройстве (реестр c/<разговор>), по возрастанию id.
func (s *Service) Conversations(ctx context.Context) ([]string, error) {
	var out []string
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEachPrefixFrom(Namespace, []byte(convPrefix), nil, func(k, _ []byte) error {
			if c := strings.TrimPrefix(string(k), convPrefix); c != "" && !strings.Contains(c, "/") {
				out = append(out, c)
			}
			return nil
		})
	})
	return out, err
}
