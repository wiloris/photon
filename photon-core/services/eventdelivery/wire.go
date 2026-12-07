package eventdelivery

import (
	"crypto/sha256"
	"fmt"
)

const Version = 2
const Feature = "durable_ack_v2"

// LegacyMode explicitly authorizes legacy Apply on an ordinary 931 response.
const LegacyMode = "legacy_verified"
const PresentationFeature = "mls_presentation"

type Request struct {
	Version   int    `json:"version"`
	Operation string `json:"operation"`
	Scope     Scope  `json:"scope"`
	After     int64  `json:"after,omitempty"`
	Ack       *Ack   `json:"ack,omitempty"`
}

type Offer struct {
	Redacted   bool       `json:"redacted,omitempty"`
	Assignment Assignment `json:"assignment"`
	Sequence   uint64     `json:"mls_seq"`
	Ciphertext []byte     `json:"ciphertext"`
}

type Reply struct {
	Redacted        bool    `json:"redacted,omitempty"`
	Version         int     `json:"version"`
	Realm           string  `json:"realm,omitempty"`
	Offers          []Offer `json:"offers,omitempty"`
	Generation      int64   `json:"generation,omitempty"`
	AppliedThrough  int64   `json:"applied_through,omitempty"`
	ResolvedThrough int64   `json:"resolved_through,omitempty"`
	AckID           Digest  `json:"ack_id,omitempty"`
}

func MLSOrigin(scope Scope, seq uint64, payload []byte) Origin {
	return Origin{Realm: scope.Realm, Domain: scope.Domain,
		SourceIncarnation: scope.ScopeIncarnation, SourceKey: fmt.Sprintf("%s/%020d", scope.Conversation, seq),
		Conversation: scope.Conversation, Kind: MLSMessage, Payload: payload}
}

func DeviceIncarnation(key []byte) string { return Digest(sha256.Sum256(key)).String() }

func ValidRealm(realm string) bool { return valid(realm) }
