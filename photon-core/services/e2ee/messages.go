package e2ee

// Расшифрованные сообщения и отложенная отправка (ADR-148 §3).
//
//   - Расшифрованное прикладное сообщение сохраняется в той же транзакции, что продвижение храповика и seq: MLS
//     второй раз его не расшифрует, и сбой между «расшифровал» и «сохранил» потерял бы сообщение навсегда.
//   - Своё сообщение — отложенная отправка: шифротекст и текст сохраняются при шифровании (тем же продвижением
//     храповика). Повтор после обрыва отправляет те же байты; свой шифротекст, пришедший в потоке на своё место,
//     отмечает отправку — как свой Commit (ADR-146 §4).
//
// Ключи (значения зашифрованы, как состояние MLS):
//
//	t/<разговор>/<seq %020d> — сообщение
//	o/<разговор>/<client_msg_id> — отложенная отправка

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/wiloris/photon/photon-core/ports"
)

// ErrAlreadySent — сообщение с этим ключом уже стоит на своём месте (AlreadySent.Seq): повтор не шифруется заново.
type AlreadySent struct{ Seq uint64 }

func (e *AlreadySent) Error() string { return fmt.Sprintf("e2ee: message already sent at %d", e.Seq) }

const (
	msgPrefix   = "t/"
	sendPrefix  = "o/"
	sentPrefix  = "q/"  // q/<разговор>/<client_msg_id> → seq (не секрет): повтор отправки узнаёт своё место
	peersPrefix = "pe/" // pe/<разговор> — собеседники (не секрет)
	// MaxMessages — предел выдачи Messages за один вызов.
	MaxMessages = 500
)

// Message — расшифрованное сообщение разговора на своём месте в порядке MLS.
type Message struct {
	Deleted bool           `json:"deleted,omitempty"`
	Request []byte         `json:"request,omitempty"`
	Binding BindingContext `json:"binding,omitempty"`
	Seq     uint64         `json:"s"`
	Sender  string         `json:"f"` // идентичность отправителя «photon_id/device_id»
	Text    []byte         `json:"t"`
	Own     bool           `json:"o,omitempty"`
	Key     string         `json:"k,omitempty"` // client_msg_id своего сообщения
}

// String/GoString не выводят текст.
func (m Message) String() string {
	return fmt.Sprintf("e2ee.Message{Seq:%d Own:%t Text:%d bytes}", m.Seq, m.Own, len(m.Text))
}
func (m Message) GoString() string { return m.String() }

// PendingSend — своё сообщение, зашифрованное и ещё не поставленное сервером в порядок.
type PendingSend struct {
	Epoch      *uint64  `json:"epoch,omitempty"`
	TaskID     string   `json:"task_id,omitempty"`
	Request    []byte   `json:"request,omitempty"`
	Version    uint32   `json:"v,omitempty"`
	IntentID   string   `json:"intent,omitempty"`
	MediaIDs   []string `json:"refs,omitempty"`
	Failed     string   `json:"failed,omitempty"`
	Key        string   `json:"k"`
	Ciphertext []byte   `json:"c"`
	Text       []byte   `json:"t"`
}

func (p PendingSend) String() string {
	return fmt.Sprintf("e2ee.PendingSend{Key:%s Ciphertext:%d bytes}", p.Key, len(p.Ciphertext))
}
func (p PendingSend) GoString() string { return p.String() }

func msgKey(conv string, seq uint64) string { return fmt.Sprintf("%s%s/%020d", msgPrefix, conv, seq) }
func sendKey(conv, key string) string       { return sendPrefix + conv + "/" + key }

func (s *Service) putMessage(ctx context.Context, tx ports.WriteTx, conv string, m Message) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if err := s.reviseMessage(ctx, tx, conv, m, b); err != nil {
		return err
	}
	return s.putSecret(ctx, tx, msgKey(conv, m.Seq), b)
}

// Messages — расшифрованные сообщения после места after, по порядку, не больше limit.
func (s *Service) Messages(ctx context.Context, conv string, after uint64, limit int) ([]Message, error) {
	if limit <= 0 || limit > MaxMessages {
		limit = MaxMessages
	}
	var out []Message
	prefix := []byte(msgPrefix + conv + "/")
	var start []byte
	if after > 0 {
		start = []byte(msgKey(conv, after))
	}
	stop := errors.New("stop")
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		err := tx.ForEachPrefixFrom(Namespace, prefix, start, func(k, _ []byte) error {
			if len(out) >= limit {
				return stop
			}
			b, err := s.getSecret(ctx, tx, string(k))
			if err != nil {
				return err
			}
			var m Message
			if err := json.Unmarshal(b, &m); err != nil {
				return errors.New("e2ee: stored message is corrupt")
			}
			out = append(out, m)
			return nil
		})
		if errors.Is(err, stop) {
			return nil
		}
		return err
	})
	return out, err
}

// EncryptPending шифрует своё сообщение и сохраняет его отложенной отправкой под ключом идемпотентности key
// (client_msg_id). Повтор с тем же key и тем же текстом возвращает прежний шифротекст без нового шифрования:
// после обрыва отправляются те же байты.
func (s *Service) EncryptPending(ctx context.Context, conv, key string, text []byte) ([]byte, error) {
	return s.encryptPending(ctx, conv, PendingSend{Key: key, Text: text})
}
func (s *Service) encryptPending(ctx context.Context, conv string, want PendingSend) ([]byte, error) {
	key, text := want.Key, want.Text
	if key == "" {
		return nil, errors.New("e2ee: empty message key")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var ct []byte
	err := s.update(ctx, func(op *opStore, tx ports.WriteTx) error {
		if b, err := tx.Get(Namespace, []byte(sentPrefix+conv+"/"+key)); err == nil {
			seq, _ := strconv.ParseUint(string(b), 10, 64)
			return &AlreadySent{Seq: seq}
		} else if !errors.Is(err, ports.ErrNotFound) {
			return fmt.Errorf("e2ee: storage read: %w", err)
		}
		if b, err := s.getSecret(ctx, tx, sendKey(conv, key)); err == nil {
			var p PendingSend
			if json.Unmarshal(b, &p) != nil || !bytes.Equal(p.Text, text) || p.Version != want.Version || p.IntentID != want.IntentID || !slices.Equal(p.MediaIDs, want.MediaIDs) {
				return errors.New("e2ee: message key reused with other text")
			}
			want.Request = p.Request
			want.TaskID = p.TaskID
			if p.Failed != "" {
				return ErrPublicationTerminal
			}
			if len(p.Ciphertext) > 0 {
				ct = p.Ciphertext
				return nil
			}
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		if _, found, err := s.readPending(ctx, tx, conv); err != nil {
			return err
		} else if found {
			return ErrPendingCommit
		}
		if err := s.sendable(ctx, op, tx, conv, c); err != nil {
			return err
		}
		if want.TaskID != "" {
			epoch, err := s.engine.Epoch(ctx, op, c.GroupID)
			if err != nil {
				return err
			}
			want.Epoch = &epoch
		}
		if ct, err = s.engine.Encrypt(ctx, op, c.GroupID, text); err != nil {
			return err
		}

		want.Ciphertext = ct
		b, _ := json.Marshal(want)
		return s.putSecret(ctx, tx, sendKey(conv, key), b)
	})
	if err != nil {
		return nil, err
	}
	return ct, nil
}

// PendingSends — свои сообщения, ещё не отмеченные на месте (после перезапуска тоже).
func (s *Service) PendingSends(ctx context.Context, conv string) ([]PendingSend, error) {
	var out []PendingSend
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEachPrefix(Namespace, []byte(sendPrefix+conv+"/"), func(k, _ []byte) error {
			b, err := s.getSecret(ctx, tx, string(k))
			if err != nil {
				return err
			}
			var p PendingSend
			if err := json.Unmarshal(b, &p); err != nil {
				return errors.New("e2ee: pending send is corrupt")
			}
			out = append(out, p)
			return nil
		})
	})
	return out, err
}

// Sent — сервер поставил своё сообщение key на место seq: отметка места, сохранение текста и снятие отложенной
// отправки — одна транзакция.
func (s *Service) Sent(ctx context.Context, conv, key string, seq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error {
		c, err := readConv(tx, conv)
		if err != nil {
			return err
		}
		sequenceErr := checkNext(c.Seq, seq)
		if sequenceErr != nil && !errors.Is(sequenceErr, ErrDuplicate) {
			return sequenceErr
		}
		b, err := s.getSecret(ctx, tx, sendKey(conv, key))
		if err != nil {
			if errors.Is(sequenceErr, ErrDuplicate) && errors.Is(err, ErrNotFound) {
				return sequenceErr
			}
			return err
		}
		var p PendingSend
		if err := json.Unmarshal(b, &p); err != nil {
			return errors.New("e2ee: pending send is corrupt")
		}
		if errors.Is(sequenceErr, ErrDuplicate) {
			if p.Version == 0 {
				return sequenceErr
			}
			// A tombstone may already have advanced MLS sequence via Skip. Retire the
			// accepted operation without rewinding state or exposing deleted content.
			return s.recordSent(ctx, tx, conv, p, seq, true)
		}
		binding := boundedBinding(BindingContext{Version: p.Version, IntentID: p.IntentID, MediaIDs: p.MediaIDs})
		if err := claimAppliedEvent(tx, conv, &c, seq, eventDigest("", p.Ciphertext, binding)); err != nil {
			return err
		}
		return s.applySent(ctx, tx, conv, c, p, seq)
	})
}

func (s *Service) applySent(ctx context.Context, tx ports.WriteTx, conv string, c ConvState, p PendingSend, seq uint64) error {
	c.Seq = seq
	if err := writeConv(tx, conv, c); err != nil {
		return err
	}
	return s.recordSent(ctx, tx, conv, p, seq, false)
}
func (s *Service) recordSent(ctx context.Context, tx ports.WriteTx, conv string, p PendingSend, seq uint64, deleted bool) error {
	if err := s.putMessage(ctx, tx, conv, Message{Deleted: deleted, Seq: seq, Sender: string(s.self()), Text: p.Text, Request: p.Request, Own: true, Key: p.Key, Binding: BindingContext{Version: p.Version, IntentID: p.IntentID, MediaIDs: p.MediaIDs}}); err != nil {
		return err
	}
	if err := tx.Put(Namespace, []byte(sentPrefix+conv+"/"+p.Key), []byte(strconv.FormatUint(seq, 10))); err != nil {
		return fmt.Errorf("e2ee: storage write: %w", err)
	}
	if err := tx.Delete(Namespace, []byte(sendKey(conv, p.Key))); err != nil {
		return fmt.Errorf("e2ee: storage delete: %w", err)
	}
	return nil
}

// ownSend — своя отложенная отправка с этими байтами шифротекста, если есть.
func (s *Service) ownSend(ctx context.Context, tx ports.ReadTx, conv string, msg []byte) (PendingSend, bool, error) {
	var hit PendingSend
	found := false
	err := tx.ForEachPrefix(Namespace, []byte(sendPrefix+conv+"/"), func(k, _ []byte) error {
		b, err := s.getSecret(ctx, tx, string(k))
		if err != nil {
			return err
		}
		var p PendingSend
		if json.Unmarshal(b, &p) == nil && len(p.Ciphertext) > 0 && bytes.Equal(p.Ciphertext, msg) {
			hit, found = p, true
		}
		return nil
	})
	return hit, found, err
}

// SetPeers — собеседники разговора (photon_id), как их назвал вызывающий при открытии. Не секрет.
func (s *Service) SetPeers(ctx context.Context, conv string, peers []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.Update(ctx, func(tx ports.WriteTx) error { return putJSON(tx, peersPrefix+conv, peers) })
}

// Peers — собеседники разговора, сохранённые SetPeers.
func (s *Service) Peers(ctx context.Context, conv string) ([]string, error) {
	var out []string
	err := s.st.View(ctx, func(tx ports.ReadTx) error {
		_, err := getJSON(tx, peersPrefix+conv, &out)
		return err
	})
	return out, err
}
