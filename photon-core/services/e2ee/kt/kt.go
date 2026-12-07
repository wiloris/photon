// Package kt — журнал прозрачности ключей E2EE PEACE (ADR-149 §3): дерево Меркла RFC 6962 над всеми записями
// журналов устройств всех аккаунтов, голова которого подписана ключом прозрачности сервера.
//
// Общий для сервера (ведёт журнал, подписывает голову) и клиента (полный аудитор: проходит все листья, сам
// пересчитывает корень и сверяет его с подписанной головой). Пакет — только формат и вычисления: хранения, сети
// и политики в нём нет.
//
// Лист — не сама запись журнала устройств, а её место и хеш: метка аккаунта (хеш photon_id), поколение, номер,
// хеш записи. Клиенту этого достаточно для всех проверок (включение своих и чужих записей, единственность места,
// чужое поколение своего аккаунта), а содержимое журналов — ключи устройств — всем клиентам не раздаётся.
package kt

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
)

const (
	// LeafSize — длина листа: метка аккаунта, поколение, номер, хеш записи.
	LeafSize = 32 + 4 + 8 + 32
	// MaxLeaves — предел листьев в одном ответе сервера.
	MaxLeaves = 1000

	accountTagVers = "photon-kt-account-v1\x00"
	headVers       = "photon-kt-head-v1\x00"
)

var (
	ErrLeaf = errors.New("kt: malformed leaf")
	ErrHead = errors.New("kt: head signature is invalid")
)

// Tag — метка аккаунта в листьях. photon_id перебором восстанавливается, поэтому метка не скрывает аккаунт —
// она лишь не кладёт его в журнал открытым текстом. Те же сведения (журнал по photon_id) отдаёт 1311.
type Tag [32]byte

func AccountTag(account string) Tag { return sha256.Sum256([]byte(accountTagVers + account)) }

// Leaf — место записи журнала устройств и её хеш.
type Leaf struct {
	Account Tag
	Gen     uint32
	Seq     uint64
	Entry   [32]byte // devlog.Entry.Hash()
}

// LeafOf — лист записи журнала устройств.
func LeafOf(e devlog.Entry) Leaf {
	l := Leaf{Account: AccountTag(e.Account), Gen: e.Gen, Seq: e.Seq}
	copy(l.Entry[:], e.Hash())
	return l
}

func (l Leaf) Marshal() []byte {
	b := make([]byte, 0, LeafSize)
	b = append(b, l.Account[:]...)
	b = binary.BigEndian.AppendUint32(b, l.Gen)
	b = binary.BigEndian.AppendUint64(b, l.Seq)
	return append(b, l.Entry[:]...)
}

func ParseLeaf(b []byte) (Leaf, error) {
	if len(b) != LeafSize {
		return Leaf{}, ErrLeaf
	}
	var l Leaf
	copy(l.Account[:], b[:32])
	l.Gen = binary.BigEndian.Uint32(b[32:36])
	l.Seq = binary.BigEndian.Uint64(b[36:44])
	copy(l.Entry[:], b[44:])
	if l.Gen == 0 {
		return Leaf{}, ErrLeaf
	}
	return l, nil
}

// LeafHash — хеш листа RFC 6962: SHA-256(0x00 ‖ лист).
func LeafHash(leaf []byte) []byte {
	h := sha256.New()
	h.Write([]byte{0})
	h.Write(leaf)
	return h.Sum(nil)
}

func nodeHash(l, r []byte) []byte {
	h := sha256.New()
	h.Write([]byte{1})
	h.Write(l)
	h.Write(r)
	return h.Sum(nil)
}

// EmptyRoot — корень пустого дерева: SHA-256 пустой строки.
func EmptyRoot() []byte { h := sha256.Sum256(nil); return h[:] }

// Range — компактное представление дерева из Size листьев: корни совершенных поддеревьев слева направо,
// по одному на каждый единичный бит Size. Дописывание листа — O(log n), корень — O(log n).
type Range struct {
	Size   uint64   `json:"n"`
	Hashes [][]byte `json:"h"`
}

// Append дописывает лист с хешем leafHash.
func (r *Range) Append(leafHash []byte) {
	r.Hashes = append(r.Hashes, append([]byte(nil), leafHash...))
	// Слияние равных поддеревьев: столько, сколько младших единичных битов у прежнего размера.
	for n := r.Size; n&1 == 1; n >>= 1 {
		k := len(r.Hashes)
		r.Hashes = append(r.Hashes[:k-2], nodeHash(r.Hashes[k-2], r.Hashes[k-1]))
	}
	r.Size++
}

// Root — корень RFC 6962 (Merkle Tree Hash) дерева.
func (r Range) Root() []byte {
	if len(r.Hashes) == 0 {
		return EmptyRoot()
	}
	acc := r.Hashes[len(r.Hashes)-1]
	for i := len(r.Hashes) - 2; i >= 0; i-- {
		acc = nodeHash(r.Hashes[i], acc)
	}
	return acc
}

// Clone — независимая копия.
func (r Range) Clone() Range {
	out := Range{Size: r.Size, Hashes: make([][]byte, len(r.Hashes))}
	for i, h := range r.Hashes {
		out.Hashes[i] = append([]byte(nil), h...)
	}
	return out
}

// Head — подписанная голова журнала прозрачности.
type Head struct {
	Size uint64 `json:"size"`
	Root []byte `json:"root"`
	Sig  []byte `json:"sig"`
}

func headTBS(size uint64, root []byte) []byte {
	b := append([]byte(headVers), binary.BigEndian.AppendUint64(nil, size)...)
	return append(b, root...)
}

// Sign — голова, подписанная ключом прозрачности сервера.
func Sign(priv ed25519.PrivateKey, size uint64, root []byte) Head {
	return Head{Size: size, Root: append([]byte(nil), root...), Sig: ed25519.Sign(priv, headTBS(size, root))}
}

// Verify — подпись головы ключом прозрачности pub.
func (h Head) Verify(pub ed25519.PublicKey) error {
	if len(pub) != ed25519.PublicKeySize || len(h.Root) != sha256.Size || !ed25519.Verify(pub, headTBS(h.Size, h.Root), h.Sig) {
		return ErrHead
	}
	return nil
}

// Equivocation — две подписанные головы одного размера с разными корнями: самодостаточное доказательство того,
// что сервер показывает разным клиентам разные журналы. Проверить его может любой, у кого есть ключ прозрачности.
func Equivocation(pub ed25519.PublicKey, a, b Head) bool {
	return a.Verify(pub) == nil && b.Verify(pub) == nil && a.Size == b.Size && !bytes.Equal(a.Root, b.Root)
}
