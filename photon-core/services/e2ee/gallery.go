package e2ee

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/media"
)

type messageRevision struct{ Revision, Generation, High uint64 }

func revisionKey(conv string) string { return "mr/" + conv }
func (s *Service) messageRevision(ctx context.Context, tx ports.ReadTx, conv string) (messageRevision, error) {
	var r messageRevision
	b, err := s.getSecret(ctx, tx, revisionKey(conv))
	if errors.Is(err, ErrNotFound) {
		return r, nil
	}
	if err != nil {
		return r, err
	}
	defer clear(b)
	if json.Unmarshal(b, &r) != nil {
		return r, errors.New("e2ee: corrupt message revision")
	}
	return r, nil
}
func (s *Service) reviseMessage(ctx context.Context, tx ports.WriteTx, conv string, m Message, raw []byte) error {
	r, err := s.messageRevision(ctx, tx, conv)
	if err != nil {
		return err
	}
	// A store upgraded from before revision tracking may already contain a
	// projected history. Bootstrap its high-water from conversation state so
	// a late materialized message cannot slip behind that checkpoint.
	if r.Revision == 0 {
		c, err := readConv(tx, conv)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if err == nil {
			r.High = c.Seq
		}
	}
	old, err := s.getSecret(ctx, tx, msgKey(conv, m.Seq))
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	defer clear(old)
	if err == nil && bytes.Equal(old, raw) {
		return nil
	}
	if err == nil || m.Seq <= r.High {
		r.Generation++
	}
	r.Revision++
	if m.Seq > r.High {
		r.High = m.Seq
	}
	b, _ := json.Marshal(r)
	return s.putSecret(ctx, tx, revisionKey(conv), b)
}

// GallerySource reads only this transaction's authenticated local messages.
// The media service owns projection, checkpoint and pagination. limit=0 reads
// revision metadata only. Caller must use the same account Storage as Service.
func (s *Service) GallerySource(conv string) media.GallerySource {
	return func(ctx context.Context, tx ports.ReadTx, after uint64, limit int) (media.GalleryBatch, error) {
		var out media.GalleryBatch
		r, err := s.messageRevision(ctx, tx, conv)
		if err != nil {
			return out, err
		}
		out.Revision, out.Generation = r.Revision, r.Generation
		if limit == 0 {
			return out, nil
		}
		stop := errors.New("page end")
		count := 0
		err = tx.ForEachPrefixFrom(Namespace, []byte(msgPrefix+conv+"/"), []byte(msgKey(conv, after)), func(k, _ []byte) error {
			if count == limit {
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
				return errors.New("e2ee: corrupt gallery source")
			}
			count++
			out.After = m.Seq
			v := m.View()
			if v.Status == "available" {
				for i, a := range v.Attachments {
					out.Entries = append(out.Entries, media.GalleryEntry{Seq: m.Seq, Ordinal: i, ID: a.ID, Category: a.Category, Name: a.Name, MIME: a.MIME, MediaIDs: a.MediaIDs})
				}
			}
			return nil
		})
		if errors.Is(err, stop) {
			err = nil
		}
		return out, err
	}
}
