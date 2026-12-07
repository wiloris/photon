package e2ee

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"unicode/utf8"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
)

var ErrChannelAttestation = errors.New("e2ee: invalid or untrusted channel attestation")

// ChannelAttestation is evidence of an explicit channel-creation intent, not a
// permission to publish. ACL and the durable E2EE prohibition remain mandatory.
// Version 1 binds the configured ServerTrust domain and KT epoch; rotation requires new evidence.
type ChannelAttestation struct {
	Version      uint32 `json:"version"`
	Server       string `json:"server_identity"`
	Conversation string `json:"conversation_id"`
	Creator      string `json:"creator_account_id"`
	Request      string `json:"creation_request_id"`
	Kind         string `json:"kind"`
	Device       string `json:"device_id"`
	Generation   uint32 `json:"account_generation"`
	Head         []byte `json:"device_journal_head"`
	Purpose      string `json:"purpose"`
	Signature    []byte `json:"signature"`
}

func channelID(account, request string) string {
	h := sha256.Sum256([]byte("photon-group\x00" + account + "\x00" + request))
	return "g" + hex.EncodeToString(h[:16])
}
func (a ChannelAttestation) input() ([]byte, error) {
	if a.Version != 1 || a.Kind != "channel" || a.Purpose != "creation" || a.Generation == 0 || len(a.Head) != 32 || a.Conversation != channelID(a.Creator, a.Request) {
		return nil, ErrChannelAttestation
	}
	var b bytes.Buffer
	b.WriteString("peace/channel-type\x00")
	_ = binary.Write(&b, binary.BigEndian, a.Version)
	for _, v := range []string{a.Server, a.Conversation, a.Creator, a.Request, a.Kind, a.Device} {
		if v == "" || len(v) > 256 || !utf8.ValidString(v) || bytes.IndexByte([]byte(v), 0) >= 0 {
			return nil, ErrChannelAttestation
		}
		_ = binary.Write(&b, binary.BigEndian, uint32(len(v)))
		b.WriteString(v)
	}
	_ = binary.Write(&b, binary.BigEndian, a.Generation)
	_ = binary.Write(&b, binary.BigEndian, uint32(len(a.Head)))
	b.Write(a.Head)
	_ = binary.Write(&b, binary.BigEndian, uint32(len(a.Purpose)))
	b.WriteString(a.Purpose)
	return b.Bytes(), nil
}
func (s *Service) channelServer() (string, error) {
	if len(s.ktKey) != ed25519.PublicKeySize || s.channelTrustDomain == "" {
		return "", ErrNotTransparent
	}
	h := sha256.Sum256(append([]byte(s.channelTrustDomain+"\x00"), s.ktKey...))
	return "servertrust-kt-v1:" + hex.EncodeToString(h[:]), nil
}
func (s *Service) channelJournal(tx ports.ReadTx, account string) (devlog.State, error) {
	g, found, err := readGlobal(tx, account)
	if err != nil {
		return devlog.State{}, err
	}
	if !found || len(g.Evidence) > 0 || !s.trusted(account, g) {
		return devlog.State{}, ErrChannelAttestation
	}
	if err := s.ktProven(tx, account, g); err != nil {
		return devlog.State{}, err
	}
	return g.State, nil
}

// CreateChannelAttestation is deliberately not a generic signing oracle. The
// caller invokes it only for its own new kind=channel intent, before action900.
// The exact signed result is persisted before return, so retry never re-signs
// a different journal head after a lost ACK. No legacy kind migration is done.
func (s *Service) CreateChannelAttestation(ctx context.Context, request string) (ChannelAttestation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out ChannelAttestation
	d, err := s.device()
	if err != nil {
		return out, err
	}
	server, err := s.channelServer()
	if err != nil {
		return out, err
	}
	conv := channelID(d.Account, request)
	err = s.st.Update(ctx, func(tx ports.WriteTx) error {
		if _, e := readConv(tx, conv); !errors.Is(e, ErrNoGroup) {
			if e != nil {
				return e
			}
			return ErrChannelAttestation
		}
		st, e := s.channelJournal(tx, d.Account)
		if e != nil {
			return e
		}
		key := "channel/creation/" + conv
		if found, e := getJSON(tx, key, &out); e != nil {
			return e
		} else if found {
			return s.verifyChannel(tx, out, server, conv)
		}
		out = ChannelAttestation{Version: 1, Server: server, Conversation: conv, Creator: d.Account, Request: request, Kind: "channel", Device: d.ID, Generation: st.Gen, Head: append([]byte(nil), st.Head...), Purpose: "creation"}
		input, e := out.input()
		if e != nil {
			return e
		}
		if d.Sign == nil {
			return ErrNoDevice
		}
		out.Signature, e = d.Sign(ctx, input)
		if e != nil {
			return e
		}
		if e = s.verifyChannel(tx, out, server, conv); e != nil {
			return e
		}
		return putJSON(tx, key, out)
	})
	if err != nil {
		return ChannelAttestation{}, err
	}
	return out, nil
}
func (s *Service) verifyChannel(tx ports.ReadTx, a ChannelAttestation, server, conv string) error {
	if a.Server != server || a.Conversation != conv {
		return ErrChannelAttestation
	}
	input, err := a.input()
	if err != nil {
		return err
	}
	st, err := s.channelJournal(tx, a.Creator)
	if err != nil {
		return err
	}
	d, active := st.Active(a.Device)
	if !active || a.Generation != st.Gen || len(d.Key) != ed25519.PublicKeySize {
		return ErrChannelAttestation
	}
	known := false
	for _, h := range st.Log {
		if bytes.Equal(h, a.Head) {
			known = true
			break
		}
	}
	if !known || !ed25519.Verify(d.Key, input, a.Signature) {
		return ErrChannelAttestation
	}
	return nil
}

// VerifyChannelAttestation uses only the locally verified journal and configured
// KT key, never keys or trust flags supplied by the document or server response.
// It is NOT a standalone authorization to send plaintext.
func (s *Service) VerifyChannelAttestation(ctx context.Context, conv string, a ChannelAttestation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	server, err := s.channelServer()
	if err != nil {
		return err
	}
	return s.st.View(ctx, func(tx ports.ReadTx) error {
		if _, e := readConv(tx, conv); !errors.Is(e, ErrNoGroup) {
			if e != nil {
				return e
			}
			return ErrChannelAttestation
		}
		return s.verifyChannel(tx, a, server, conv)
	})
}
