// Package eventdelivery defines the transport-independent Durable ACK records.
package eventdelivery

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"unicode/utf8"
)

const MLS = "mls"
const MLSMessage = "mls_message"

type Digest [sha256.Size]byte

var ErrInvalid = errors.New("event delivery: invalid record")

// Scope identifies one stream for one device and one incarnation of the domain object.
type Scope struct {
	Realm, Account, Device, DeviceIncarnation string
	Domain, ScopeIncarnation, Conversation    string
}

func (s Scope) Valid() bool {
	return valid(s.Realm, s.Account, s.Device, s.DeviceIncarnation, s.Domain, s.Conversation) && validIncarnation(s.ScopeIncarnation)
}

func (s Scope) ID() Digest {
	return framed("photon-event-stream-v2", s.Realm, s.Account, s.Device, s.DeviceIncarnation, s.Domain, s.ScopeIncarnation, s.Conversation)
}

// Origin identifies the domain mutation independently of the delivery scope.
type Origin struct {
	Realm, Domain, SourceIncarnation, SourceKey string
	Ordinal                                     int64
	Conversation, Kind                          string
	Payload                                     []byte
}

func (o Origin) Valid() bool {
	return valid(o.Realm, o.Domain, o.SourceKey, o.Conversation, o.Kind) && validIncarnation(o.SourceIncarnation) &&
		o.Ordinal >= 0 && len(o.Payload) > 0
}

func (o Origin) ID() Digest {
	return hashFields("photon-event-origin-v2", func(h hash.Hash) {
		fields(h, o.Realm, o.Domain, o.SourceIncarnation, o.SourceKey)
		number(h, o.Ordinal)
	})
}

func (o Origin) Effect() Digest {
	id := o.ID()
	return framed("photon-event-payload-v2", string(id[:]), o.Conversation, o.Kind, string(o.Payload))
}

type Assignment struct {
	Scope                  Scope
	Position, Generation   int64
	Origin, Effect, Ticket Digest
}

func (a Assignment) Valid() bool {
	return a.Scope.Valid() && a.Position > 0 && a.Generation > 0 &&
		a.Origin != (Digest{}) && a.Effect != (Digest{}) && a.Ticket != (Digest{})
}

type Ack struct {
	Assignment
	Outcome   Digest
	Signature []byte
}

func (a Ack) ID() Digest {
	return hashFields("photon-event-ack-v2", func(h hash.Hash) {
		scope := a.Scope.ID()
		ticket := sha256.Sum256(a.Ticket[:])
		fields(h, string(scope[:]))
		number(h, a.Position)
		number(h, a.Generation)
		fields(h, string(a.Origin[:]), string(a.Effect[:]), string(ticket[:]), "applied", string(a.Outcome[:]))
	})
}

func (a Ack) Verify(key ed25519.PublicKey) bool {
	id := a.ID()
	return a.Valid() && a.Outcome != (Digest{}) && len(key) == ed25519.PublicKeySize &&
		ed25519.Verify(key, id[:], a.Signature)
}

// AppliedMessage binds the stored outcome without exposing a digest of plaintext.
func AppliedMessage(origin, effect Digest) Digest {
	return framed("photon-event-mls-message-applied-v2", string(origin[:]), string(effect[:]))
}

func (d Digest) String() string { return hex.EncodeToString(d[:]) }

func validIncarnation(value string) bool { return validBounded(512, value) }

func valid(values ...string) bool { return validBounded(256, values...) }

func validBounded(max int, values ...string) bool {
	for _, value := range values {
		if len(value) == 0 || len(value) > max || !utf8.ValidString(value) {
			return false
		}
		for _, c := range value {
			if c < 0x20 || c == 0x7f {
				return false
			}
		}
	}
	return true
}

func framed(domain string, values ...string) Digest {
	return hashFields(domain, func(h hash.Hash) { fields(h, values...) })
}

func hashFields(domain string, write func(hash.Hash)) Digest {
	h := sha256.New()
	fields(h, domain)
	write(h)
	var out Digest
	h.Sum(out[:0])
	return out
}

func fields(h hash.Hash, values ...string) {
	for _, v := range values {
		number(h, int64(len(v)))
		_, _ = h.Write([]byte(v))
	}
}

func number(h hash.Hash, value int64) {
	var enc [8]byte
	binary.BigEndian.PutUint64(enc[:], uint64(value))
	_, _ = h.Write(enc[:])
}
