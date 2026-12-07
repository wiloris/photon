// Package devlog — подписанный журнал устройств аккаунта (ADR-147 §2).
//
// Журнал — цепочка записей: genesis поколения, затем add / mls / revoke, каждая подписана Ed25519 ключом
// устройства и ссылается на хеш предыдущей. Пакет только проверяет и сворачивает записи; хранит и доставляет их
// вызывающий. Одна и та же функция Apply используется клиентом (справочник группы, закрепление аккаунтов) и
// сервером (журнал аккаунта): правила не могут разойтись.
//
// Только стандартная библиотека: пакет импортирует и сервер, и ядро.
package devlog

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

// Операции записи.
const (
	OpGenesis = "genesis"
	OpAdd     = "add"
	OpMLS     = "mls"
	OpRevoke  = "revoke"
)

// domain — разделение подписей: подпись записи журнала не годится ни для чего другого.
const domain = "photon-devlog-v1\x00"

// Пределы полей.
const (
	MaxIDLen   = 128
	MaxMLSKey  = 256
	MaxDevices = 64 // устройств в поколении, включая отозванные
)

// Ошибки свёртки. Тексты без данных.
var (
	ErrMalformed = errors.New("devlog: malformed entry")
	ErrSignature = errors.New("devlog: bad signature")
	ErrNotNext   = errors.New("devlog: entry does not extend the chain") // не тот seq/prev/gen
	ErrDuplicate = errors.New("devlog: entry already applied")
	// ErrConflict — на том же месте цепочки уже другая запись с верной подписью: журнал раздвоен (подписант
	// выпустил две записи или сервер раздаёт разные цепочки). Это доказательство, а не сбой.
	ErrConflict    = errors.New("devlog: conflicting entry at the same position")
	ErrStale       = errors.New("devlog: entry of an older generation")
	ErrSigner      = errors.New("devlog: signer is not an active device")
	ErrDevice      = errors.New("devlog: device state does not allow the operation")
	ErrWrongAcct   = errors.New("devlog: entry of another account")
	ErrLastDevice  = errors.New("devlog: cannot revoke the last active device")
	ErrTooManyDevs = errors.New("devlog: too many devices")
)

// Entry — запись журнала.
type Entry struct {
	Account string `json:"a"`
	Gen     uint32 `json:"g"`
	Seq     uint64 `json:"n"`
	Prev    []byte `json:"p,omitempty"`
	Op      string `json:"o"`
	Device  string `json:"d"`           // субъект
	Key     []byte `json:"k,omitempty"` // Ed25519 ключ устройства: genesis, add
	MLS     []byte `json:"m,omitempty"` // ключ подписи MLS (PKIX DER, P-256): mls
	Signer  string `json:"s"`
	Sig     []byte `json:"x"`
	// ADR-149 §2, только genesis: Recovery — открытый ключ восстановления этого поколения (Ed25519); Link — хеш
	// genesis предыдущего поколения; LinkSig — подпись ключом восстановления предыдущего поколения над LinkInput.
	Recovery []byte `json:"r,omitempty"`
	Link     []byte `json:"lk,omitempty"`
	LinkSig  []byte `json:"ls,omitempty"`
}

// tbs — каноническое представление без подписи: длина-префиксные поля в фиксированном порядке.
func (e Entry) tbs() []byte {
	var b bytes.Buffer
	b.WriteString(domain)
	str := func(s string) { bin(&b, []byte(s)) }
	str(e.Account)
	_ = binary.Write(&b, binary.BigEndian, e.Gen)
	_ = binary.Write(&b, binary.BigEndian, e.Seq)
	bin(&b, e.Prev)
	str(e.Op)
	str(e.Device)
	bin(&b, e.Key)
	bin(&b, e.MLS)
	str(e.Signer)
	if len(e.Recovery) > 0 || len(e.Link) > 0 {
		// Поля ADR-149 — только когда есть: подписи записей до них остаются верными. Маркер исключает
		// неоднозначность конца представления.
		b.WriteByte(1)
		bin(&b, e.Recovery)
		bin(&b, e.Link)
	}
	return b.Bytes()
}

// LinkInput — что подписывает ключ восстановления предыдущего поколения, связывая с ним новое (ADR-149 §2).
func (e Entry) LinkInput() []byte { return append([]byte("photon-devlog-link-v1\x00"), e.tbs()...) }

func bin(b *bytes.Buffer, v []byte) {
	_ = binary.Write(b, binary.BigEndian, uint32(len(v)))
	b.Write(v)
}

// SigningInput — байты, которые подписывает устройство.
func (e Entry) SigningInput() []byte { return e.tbs() }

// Hash — хеш записи вместе с подписью: на него ссылается следующая запись.
func (e Entry) Hash() []byte {
	h := sha256.New()
	h.Write(e.tbs())
	bin2 := new(bytes.Buffer)
	bin(bin2, e.Sig)
	if len(e.LinkSig) > 0 {
		bin(bin2, e.LinkSig) // связь — часть записи: другая подпись связи — другая запись
	}
	h.Write(bin2.Bytes())
	return h.Sum(nil)
}

// Marshal / Unmarshal — представление на проводе и в хранилище (JSON).
func (e Entry) Marshal() []byte { b, _ := json.Marshal(e); return b }

func Unmarshal(b []byte) (Entry, error) {
	var e Entry
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		return Entry{}, ErrMalformed
	}
	return e, nil
}

// Device — устройство в поколении журнала.
type Device struct {
	Key    []byte `json:"k"`
	MLS    []byte `json:"m,omitempty"`
	Active bool   `json:"a"`
}

// State — свёрнутый журнал одного аккаунта (текущее поколение).
type State struct {
	Account string            `json:"a"`
	Gen     uint32            `json:"g"`
	Seq     uint64            `json:"n"`
	Head    []byte            `json:"h"`
	Genesis []byte            `json:"o"` // хеш genesis поколения — код безопасности аккаунта
	Devices map[string]Device `json:"d"`
	Log     [][]byte          `json:"l"`
	// Recovery — ключ восстановления текущего поколения (ADR-149 §2); пусто — восстановление со связью невозможно.
	Recovery []byte `json:"r,omitempty"` // хеши записей поколения по seq: повтор и раздвоение различимы
}

// Empty — журнала ещё нет.
func (s State) Empty() bool { return s.Gen == 0 }

// Active — действующее устройство и его запись.
func (s State) Active(device string) (Device, bool) {
	d, ok := s.Devices[device]
	return d, ok && d.Active
}

// Clone — независимая копия.
func (s State) Clone() State {
	c := s
	c.Head = append([]byte(nil), s.Head...)
	c.Genesis = append([]byte(nil), s.Genesis...)
	c.Log = append([][]byte(nil), s.Log...)
	c.Recovery = append([]byte(nil), s.Recovery...)
	c.Devices = make(map[string]Device, len(s.Devices))
	for k, v := range s.Devices {
		c.Devices[k] = v
	}
	return c
}

// Result — чем запись изменила состояние.
type Result struct {
	Reset bool // новое поколение: прежние устройства больше не действуют
	// Linked — новое поколение подписано ключом восстановления предыдущего (ADR-149 §2): его выпустил владелец
	// ключа восстановления, а не тот, кто только прошёл вход у провайдера.
	Linked bool
}

// Apply проверяет запись и возвращает новое состояние; s не меняется. Пустое s принимает только genesis.
func (s State) Apply(e Entry) (State, Result, error) {
	if err := wellFormed(e); err != nil {
		return s, Result{}, err
	}
	if !s.Empty() && e.Account != s.Account {
		return s, Result{}, ErrWrongAcct
	}
	if e.Op == OpGenesis {
		if !ed25519.Verify(ed25519.PublicKey(e.Key), e.tbs(), e.Sig) {
			return s, Result{}, ErrSignature
		}
		switch {
		case !s.Empty() && e.Gen == s.Gen && bytes.Equal(e.Hash(), s.Genesis):
			return s, Result{}, ErrDuplicate
		case !s.Empty() && e.Gen == s.Gen:
			return s, Result{}, ErrConflict
		case !s.Empty() && e.Gen < s.Gen:
			return s, Result{}, ErrStale
		}
		h := e.Hash()
		linked := !s.Empty() && e.Gen == s.Gen+1 && len(s.Recovery) == ed25519.PublicKeySize &&
			bytes.Equal(e.Link, s.Genesis) && ed25519.Verify(ed25519.PublicKey(s.Recovery), e.LinkInput(), e.LinkSig)
		n := State{Account: e.Account, Gen: e.Gen, Seq: 0, Head: h, Genesis: h, Log: [][]byte{h},
			Devices:  map[string]Device{e.Device: {Key: append([]byte(nil), e.Key...), Active: true}},
			Recovery: append([]byte(nil), e.Recovery...)}
		return n, Result{Reset: !s.Empty(), Linked: linked}, nil
	}
	if s.Empty() {
		return s, Result{}, ErrNotNext
	}
	if e.Gen < s.Gen {
		return s, Result{}, ErrStale
	}
	if e.Gen == s.Gen && e.Seq <= s.Seq {
		if e.Seq < uint64(len(s.Log)) && bytes.Equal(s.Log[e.Seq], e.Hash()) {
			return s, Result{}, ErrDuplicate
		}
		if s.verifiedAt(e) {
			return s, Result{}, ErrConflict
		}
		return s, Result{}, ErrNotNext
	}
	if e.Gen != s.Gen || e.Seq != s.Seq+1 || !bytes.Equal(e.Prev, s.Head) {
		return s, Result{}, ErrNotNext
	}
	signer, ok := s.Active(e.Signer)
	if !ok {
		return s, Result{}, ErrSigner
	}
	if !ed25519.Verify(ed25519.PublicKey(signer.Key), e.tbs(), e.Sig) {
		return s, Result{}, ErrSignature
	}
	n := s.Clone()
	switch e.Op {
	case OpAdd:
		if _, seen := s.Devices[e.Device]; seen {
			return s, Result{}, ErrDevice // идентификатор в поколении не используется повторно
		}
		for _, d := range s.Devices {
			if bytes.Equal(d.Key, e.Key) {
				return s, Result{}, ErrDevice
			}
		}
		if len(s.Devices) >= MaxDevices {
			return s, Result{}, ErrTooManyDevs
		}
		n.Devices[e.Device] = Device{Key: append([]byte(nil), e.Key...), Active: true}
	case OpMLS:
		d, ok := s.Active(e.Device)
		if !ok || e.Signer != e.Device {
			return s, Result{}, ErrDevice // ключ MLS привязывает только само устройство
		}
		d.MLS = append([]byte(nil), e.MLS...)
		n.Devices[e.Device] = d
	case OpRevoke:
		d, ok := s.Active(e.Device)
		if !ok {
			return s, Result{}, ErrDevice
		}
		active := 0
		for _, x := range s.Devices {
			if x.Active {
				active++
			}
		}
		if active <= 1 {
			return s, Result{}, ErrLastDevice
		}
		d.Active = false
		n.Devices[e.Device] = d
	}
	n.Seq = e.Seq
	n.Head = e.Hash()
	n.Log = append(n.Log, n.Head)
	return n, Result{}, nil
}

// verifiedAt — подпись записи на уже занятом месте верна ключом устройства, известного этому журналу. Без
// этой проверки любой мусор с чужим seq выглядел бы доказательством раздвоения.
func (s State) verifiedAt(e Entry) bool {
	if e.Seq == 0 || e.Seq > uint64(len(s.Log)) || !bytes.Equal(e.Prev, s.Log[e.Seq-1]) {
		return false
	}
	d, ok := s.Devices[e.Signer]
	return ok && ed25519.Verify(ed25519.PublicKey(d.Key), e.tbs(), e.Sig)
}

func wellFormed(e Entry) error {
	if !validID(e.Account) || !validID(e.Device) || !validID(e.Signer) || len(e.Sig) != ed25519.SignatureSize || e.Gen == 0 {
		return ErrMalformed
	}
	switch e.Op {
	case OpGenesis:
		if e.Seq != 0 || len(e.Prev) != 0 || e.Signer != e.Device || len(e.Key) != ed25519.PublicKeySize || len(e.MLS) != 0 {
			return ErrMalformed
		}
		if !oneOf(len(e.Recovery), 0, ed25519.PublicKeySize) || !oneOf(len(e.Link), 0, sha256.Size) ||
			!oneOf(len(e.LinkSig), 0, ed25519.SignatureSize) || (len(e.LinkSig) > 0) != (len(e.Link) > 0) {
			return ErrMalformed
		}
	case OpAdd:
		if e.Seq == 0 || len(e.Key) != ed25519.PublicKeySize || len(e.MLS) != 0 {
			return ErrMalformed
		}
	case OpMLS:
		if e.Seq == 0 || len(e.Key) != 0 || !validMLSKey(e.MLS) {
			return ErrMalformed
		}
	case OpRevoke:
		if e.Seq == 0 || len(e.Key) != 0 || len(e.MLS) != 0 {
			return ErrMalformed
		}
	default:
		return ErrMalformed
	}
	if e.Seq > 0 && len(e.Prev) != sha256.Size {
		return ErrMalformed
	}
	if e.Op != OpGenesis && (len(e.Recovery) > 0 || len(e.Link) > 0 || len(e.LinkSig) > 0) {
		return ErrMalformed
	}
	return nil
}

func oneOf(n int, vals ...int) bool {
	for _, v := range vals {
		if n == v {
			return true
		}
	}
	return false
}

// GenesisWithRecovery — genesis поколения gen с ключом восстановления recovery. Для связи с предыдущим поколением
// (ADR-149 §2) задать Link = хеш его genesis и подписать LinkInput ключом восстановления предыдущего поколения.
func GenesisWithRecovery(account string, gen uint32, device string, key, recovery, link []byte) Entry {
	e := Genesis(account, gen, device, key)
	e.Recovery = append([]byte(nil), recovery...)
	e.Link = append([]byte(nil), link...)
	return e
}

func validID(s string) bool { return s != "" && len(s) <= MaxIDLen }

func validMLSKey(der []byte) bool {
	if len(der) == 0 || len(der) > MaxMLSKey {
		return false
	}
	k, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return false
	}
	ek, ok := k.(*ecdsa.PublicKey)
	return ok && ek.Curve == elliptic.P256()
}

// Sign заполняет Sig записи подписью sign (ключ устройства-подписанта).
func Sign(e Entry, sign func([]byte) ([]byte, error)) (Entry, error) {
	sig, err := sign(e.tbs())
	if err != nil {
		return Entry{}, err
	}
	e.Sig = sig
	return e, nil
}

// Next — заготовка следующей записи цепочки s (без подписи).
func (s State) Next(op, device, signer string) Entry {
	return Entry{Account: s.Account, Gen: s.Gen, Seq: s.Seq + 1, Prev: append([]byte(nil), s.Head...), Op: op, Device: device, Signer: signer}
}

// Genesis — заготовка genesis поколения gen.
func Genesis(account string, gen uint32, device string, key []byte) Entry {
	return Entry{Account: account, Gen: gen, Op: OpGenesis, Device: device, Key: append([]byte(nil), key...), Signer: device}
}

// SafetyCode — код безопасности аккаунта: хеш genesis текущего поколения, для сверки пользователями.
func (s State) SafetyCode() string {
	if s.Empty() {
		return ""
	}
	return fmt.Sprintf("%d:%s", s.Gen, hex.EncodeToString(s.Genesis[:10]))
}

// Digest — канонический хеш состояния (для контрольных точек групп).
func (s State) Digest() []byte {
	var b bytes.Buffer
	b.WriteString("photon-devlog-state-v1\x00")
	bin(&b, []byte(s.Account))
	_ = binary.Write(&b, binary.BigEndian, s.Gen)
	_ = binary.Write(&b, binary.BigEndian, s.Seq)
	bin(&b, s.Head)
	h := sha256.Sum256(b.Bytes())
	return h[:]
}

// Set — справочники нескольких аккаунтов (справочник группы).
type Set map[string]State

// Clone — независимая копия.
func (s Set) Clone() Set {
	c := make(Set, len(s))
	for k, v := range s {
		c[k] = v.Clone()
	}
	return c
}

// Digest — канонический хеш набора: аккаунты по порядку.
func (s Set) Digest() []byte {
	keys := make([]string, 0, len(s))
	for k := range s {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	h.Write([]byte("photon-devlog-set-v1\x00"))
	for _, k := range keys {
		h.Write(s[k].Digest())
	}
	return h.Sum(nil)
}
