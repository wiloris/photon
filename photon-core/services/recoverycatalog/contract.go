// Package recoverycatalog describes the optional recovery operations of 931.
package recoverycatalog

const (
	Capture  = "recovery_catalog_v1"
	Validate = "recovery_catalog_validate_v1"

	MaxConversations = 128
	MaxPositions     = 4096
	MaxTokenBytes    = 256 << 10
)

type Request struct {
	Operation string    `json:"operation"`
	Snapshot  *Snapshot `json:"snapshot,omitempty"`
}

type Snapshot struct {
	Account string         `json:"account"`
	Device  string         `json:"device"`
	Cuts    []Conversation `json:"cuts"`
	ID      string         `json:"snapshot_id"`
}

type Conversation struct {
	ID          string   `json:"conversation_id"`
	Position    uint64   `json:"position"`
	Cursor      string   `json:"cursor"`
	MLSSeq      uint64   `json:"mls_seq"`
	GroupID     []byte   `json:"group_id,omitempty"`
	WelcomeSeq  uint64   `json:"welcome_seq,omitempty"`
	Text        []uint64 `json:"text,omitempty"`
	TextDigest  [32]byte `json:"text_digest"`
	Unsupported bool     `json:"unsupported,omitempty"`
	Revision    [32]byte `json:"revision"`
}

type Validation struct {
	Current Snapshot `json:"current"`
}
