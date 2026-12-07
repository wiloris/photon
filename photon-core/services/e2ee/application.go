package e2ee

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/media"
)

var ErrApplicationConflict = errors.New("e2ee: conflicting application operation")

var ErrPublicationTerminal = errors.New("e2ee: publication terminal; retry requires a new operation")

type BindingContext struct {
	Invalid  bool     `json:"invalid,omitempty"`
	Version  uint32   `json:"version,omitempty"`
	IntentID string   `json:"intent_id,omitempty"`
	MediaIDs []string `json:"media_ids,omitempty"`
}

// ApplicationView never carries keys or descriptors. Unknown/malformed magic
// gets a placeholder, never a raw string containing secret metadata.
type ApplicationView struct {
	Text        string           `json:"text"`
	Status      string           `json:"application_status,omitempty"`
	Attachments []AttachmentView `json:"attachments,omitempty"`
}
type RepresentationView struct {
	Role    string `json:"role"`
	MediaID string `json:"media_id"`
	// Size — размер открытого файла из проверенного описания внутри MLS-сообщения. Видно только участникам
	// разговора (сервер видит шифротекст); ключ и хеш шифротекста в представление не выходят.
	Size uint64 `json:"size"`
}
type AttachmentView struct {
	Representations []RepresentationView `json:"representations"`
	ID              string               `json:"id"`
	Category        string               `json:"category"`
	Name            string               `json:"name"`
	MIME            string               `json:"mime"`
	MediaIDs        []string             `json:"media_ids"`
}

func (m Message) View() ApplicationView {
	if m.Deleted {
		return ApplicationView{Status: "deleted"}
	}
	a, err := media.DecodeApplication(m.Text, media.DefaultMaxCipherBytes)
	if errors.Is(err, media.ErrNotApplication) {
		if m.Binding.Version != 0 {
			return ApplicationView{Status: "invalid"}
		}
		return ApplicationView{Text: string(m.Text)}
	}
	if errors.Is(err, media.ErrUnsupportedApplication) {
		return ApplicationView{Status: "unsupported"}
	}
	if err != nil {
		return ApplicationView{Status: "invalid"}
	}
	if m.Binding.Invalid || m.Binding.Version != 1 || m.Binding.IntentID == "" || !slices.Equal(a.MediaIDs(), m.Binding.MediaIDs) {
		return ApplicationView{Text: a.Text, Status: "binding_mismatch"}
	}
	v := ApplicationView{Text: a.Text, Status: "available"}
	for _, att := range a.Attachments {
		x := AttachmentView{ID: att.ID, Category: att.Category, Name: att.Name, MIME: att.MIME}
		for _, rep := range att.Representations {
			x.MediaIDs = append(x.MediaIDs, rep.MediaID)
			x.Representations = append(x.Representations, RepresentationView{Role: rep.Role, MediaID: rep.MediaID, Size: rep.Descriptor.Size})
		}
		v.Attachments = append(v.Attachments, x)
	}
	return v
}
func applicationPending(key, intent string, raw []byte) (PendingSend, error) {
	a, err := media.DecodeApplication(raw, media.DefaultMaxCipherBytes)
	if err != nil {
		return PendingSend{}, err
	}
	if key == "" || intent != key || len(a.MediaIDs()) == 0 {
		return PendingSend{}, media.ErrApplication
	}
	return PendingSend{Key: key, Text: append([]byte(nil), raw...), Version: 1, IntentID: intent, MediaIDs: a.MediaIDs()}, nil
}

// StageApplication journals the exact operation before remote Prepare. Its ID
// is client_msg_id, so a lost Prepare ACK is retried without inventing an intent.
func (s *Service) StageApplication(ctx context.Context, conv, key string, raw []byte) (PendingSend, error) {
	return s.StageMediaApplication(ctx, conv, key, raw, nil)
}
func (s *Service) StageMediaApplication(ctx context.Context, conv, key string, raw, request []byte) (PendingSend, error) {
	return s.StageMediaTaskApplication(ctx, conv, key, raw, request, "")
}
func (s *Service) StageMediaTaskApplication(ctx context.Context, conv, key string, raw, request []byte, taskID string) (PendingSend, error) {
	if taskID != "" && taskID != media.TaskID(conv, key) {
		return PendingSend{}, media.ErrApplication
	}
	if !ValidPublicationIdentity(conv, key) {
		return PendingSend{}, media.ErrApplication
	}
	want, err := applicationPending(key, key, raw)
	want.Request = append([]byte(nil), request...)
	want.TaskID = taskID
	if err != nil {
		return want, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err = s.st.Update(ctx, func(tx ports.WriteTx) error {
		if b, err := tx.Get(Namespace, []byte(sentPrefix+conv+"/"+key)); err == nil {
			seq, err := strconv.ParseUint(string(b), 10, 64)
			if err != nil {
				return err
			}
			rawMessage, err := s.getSecret(ctx, tx, msgKey(conv, seq))
			if err != nil {
				return err
			}
			var m Message
			if json.Unmarshal(rawMessage, &m) != nil || !bytes.Equal(m.Text, raw) || !bytes.Equal(m.Request, request) {
				return ErrApplicationConflict
			}
			return &AlreadySent{Seq: seq}
		} else if !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		b, err := s.getSecret(ctx, tx, sendKey(conv, key))
		if err == nil {
			var p PendingSend
			if json.Unmarshal(b, &p) != nil || p.Version != 1 || p.TaskID != taskID || p.IntentID != key || !bytes.Equal(p.Text, raw) || !bytes.Equal(p.Request, request) || !slices.Equal(p.MediaIDs, want.MediaIDs) {
				return ErrApplicationConflict
			}
			if p.Failed != "" {
				return ErrPublicationTerminal
			}
			want = p
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		b, _ = json.Marshal(want)
		return s.putSecret(ctx, tx, sendKey(conv, key), b)
	})
	return want, err
}
func (s *Service) EncryptPendingApplication(ctx context.Context, conv, key, intent string, raw []byte) ([]byte, error) {
	if !ValidPublicationIdentity(conv, key) {
		return nil, media.ErrApplication
	}
	p, err := applicationPending(key, intent, raw)
	if err != nil {
		return nil, err
	}
	return s.encryptPending(ctx, conv, p)
}

// Terminal failure retains exact operation and consumed ratchet; never rewind.
func (s *Service) FailPublication(ctx context.Context, conv, key, state string) error {
	if state != "cancelled" && state != "expired" {
		return errors.New("e2ee: invalid terminal outcome")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		b, err := s.getSecret(ctx, tx, sendKey(conv, key))
		if err != nil {
			return err
		}
		var p PendingSend
		if json.Unmarshal(b, &p) != nil || p.Version != 1 {
			return errors.New("e2ee: corrupt application operation")
		}
		p.Failed = state
		b, _ = json.Marshal(p)
		return s.putSecret(ctx, tx, sendKey(conv, key), b)
	})
}

// SavedApplication resolves both pending and accepted identities before upload.
func (s *Service) SavedApplication(ctx context.Context, conv, key string, request []byte) (PendingSend, uint64, bool, error) {
	if !ValidPublicationIdentity(conv, key) {
		return PendingSend{}, 0, false, media.ErrApplication
	}
	var p PendingSend
	var seq uint64
	found := false
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		b, err := s.getSecret(ctx, tx, sendKey(conv, key))
		if err == nil {
			if json.Unmarshal(b, &p) != nil || !bytes.Equal(p.Request, request) {
				return ErrApplicationConflict
			}
			found = true
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		b, err = tx.Get(Namespace, []byte(sentPrefix+conv+"/"+key))
		if errors.Is(err, ports.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		seq, err = strconv.ParseUint(string(b), 10, 64)
		if err != nil {
			return err
		}
		b, err = s.getSecret(ctx, tx, msgKey(conv, seq))
		if err != nil {
			return err
		}
		var m Message
		if json.Unmarshal(b, &m) != nil || !bytes.Equal(m.Request, request) {
			return ErrApplicationConflict
		}
		found = true
		return nil
	})
	return p, seq, found, err
}

func ValidPublicationIdentity(conv, key string) bool {
	return conv != "" && len(conv) <= 128 && key != "" && len(key) <= 128 && !strings.ContainsAny(conv+key, "/\x00")
}

func boundedBinding(b BindingContext) BindingContext {
	if len(b.IntentID) > 128 || len(b.MediaIDs) > media.MaxLogicalAttachments*media.MaxRepresentations {
		return BindingContext{Invalid: true}
	}
	for _, id := range b.MediaIDs {
		if len(id) > 128 {
			return BindingContext{Invalid: true}
		}
	}
	b.MediaIDs = append([]string(nil), b.MediaIDs...)
	return b
}
