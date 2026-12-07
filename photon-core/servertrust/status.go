package servertrust

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"time"
	"unicode/utf8"
)

// PayloadType — тип статуса v1 (спецификация §5) в пространстве имён Photon (ADR-141). Новые статусы
// подписываются только им.
const PayloadType = "application/vnd.photon.server-trust-status.v1+json"

// LegacyPayloadType — прежнее имя того же типа (ADR-141, переходный этап): статусы, подписанные до перехода,
// остаются проверяемыми. Схема и правила те же; новые статусы этим типом не подписываются. Снимается этапом 3
// ADR-141.
const LegacyPayloadType = "application/vnd.engram.server-trust-status.v1+json"

// StatusPayloadType — ptype — тип статуса v1, текущий или прежний. Оба обозначают одну схему; принимать оба
// безопасно, пока никакой другой документ, подписанный ключами статуса, не носит ни один из них
// (TestStatusTypesDisjointFromOtherTypes). Защита от отката ведётся по состоянию (version, t_floor), а не по
// имени типа.
func StatusPayloadType(ptype string) bool { return ptype == PayloadType || ptype == LegacyPayloadType }

// MaxVersion — верхняя граница version (2^53 − 1, спецификация §5).
const MaxVersion = 1<<53 - 1

// Outcome — исход проверки статуса (спецификация §6).
type Outcome string

const (
	Applied   Outcome = "applied"
	Stale     Outcome = "stale"
	Replay    Outcome = "replay"
	Conflict  Outcome = "conflict"
	Rejected1 Outcome = "status:1"
	Rejected2 Outcome = "status:2"
	Rejected3 Outcome = "status:3"
	Rejected5 Outcome = "status:5"
)

// Result — исход и причина (для журнала клиента; на решение причина не влияет).
type Result struct {
	Outcome Outcome
	Err     error
}

// Payload — разобранный payload статуса.
type Payload struct {
	Version              uint64
	IssuedAt             time.Time
	RevokedIntermediates []string
	DistrustedRoots      []string
	MinLeafNotBefore     time.Time // нулевое — поле отсутствует
}

// ApplyStatus — спецификация §6 для статуса, полученного по соединению. u = notBefore листа этого
// соединения + 24 ч (VerifyChain возвращает notBefore).
func (v *Verifier) ApplyStatus(st State, envelope []byte, clock, u time.Time) (Result, State) {
	return v.apply(st, envelope, clock, u, false)
}

// ApplyBaseline — то же для базового статуса сборки: U = issued_at самого статуса.
func (v *Verifier) ApplyBaseline(st State, envelope []byte, clock time.Time) (Result, State) {
	return v.apply(st, envelope, clock, time.Time{}, true)
}

func (v *Verifier) apply(st State, envelope []byte, clock, u time.Time, baseline bool) (Result, State) {
	t := st.clockT(clock)

	// Шаг 1.
	ptype, payload, sigs, err := parseEnvelope(envelope)
	if err == nil && !StatusPayloadType(ptype) {
		err = fmt.Errorf("payloadType %q", ptype)
	}
	if err != nil {
		return Result{Rejected1, err}, st
	}
	// Шаг 2.
	p, err := ParsePayload(payload)
	if err != nil {
		return Result{Rejected2, err}, st
	}
	// Шаг 3.
	if p.IssuedAt.After(t.Add(24 * time.Hour)) {
		return Result{Rejected3, fmt.Errorf("issued_at %s позже T+24ч (%s)", fmtTime(p.IssuedAt), fmtTime(t))}, st
	}
	// Шаг 4.
	selfDistrust := map[string]bool{}
	for _, id := range p.DistrustedRoots {
		selfDistrust[id] = true
	}
	digest := sha256.Sum256(pae(ptype, payload))
	signers := map[string]bool{}
	for i, r := range v.roots {
		id := v.rootIDs[i]
		if !validAt(r, t) || st.Distrusted[id] || selfDistrust[id] {
			continue
		}
		// Шаг 5: корень считается один раз, сколько бы его подписей ни было.
		pub := r.PublicKey.(*ecdsa.PublicKey)
		for _, sig := range sigs {
			if ecdsa.VerifyASN1(pub, digest[:], sig) {
				signers[id] = true
				break
			}
		}
	}
	if len(signers) < 2 {
		return Result{Rejected5, fmt.Errorf("подписавших доверенных корней: %d", len(signers))}, st
	}
	// Шаг 6.
	switch {
	case p.Version < st.Version:
		return Result{Stale, fmt.Errorf("версия %d < %d", p.Version, st.Version)}, st
	case p.Version == st.Version && bytes.Equal(payload, st.Payload):
		return Result{Replay, nil}, st
	case p.Version == st.Version:
		return Result{Conflict, fmt.Errorf("версия %d с другим содержимым", p.Version)}, st
	}
	// Шаг 7.
	out := st.Clone()
	for _, id := range p.RevokedIntermediates {
		out.Revoked[id] = true
	}
	for _, id := range p.DistrustedRoots {
		out.Distrusted[id] = true
	}
	out.MinLeafNotBefore = maxTime(out.MinLeafNotBefore, p.MinLeafNotBefore)
	if baseline {
		u = p.IssuedAt
	}
	out.TFloor = maxTime(out.TFloor, minTime(p.IssuedAt, u))
	out.Version = p.Version
	out.Payload = bytes.Clone(payload)
	return Result{Applied, nil}, out
}

// pae — DSSE Pre-Authentication Encoding.
func pae(ptype string, payload []byte) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "DSSEv1 %d %s %d ", len(ptype), ptype, len(payload))
	b.Write(payload)
	return b.Bytes()
}

// PAE экспортирован для генератора векторов и будущей оснастки церемонии.
func PAE(ptype string, payload []byte) []byte { return pae(ptype, payload) }

func parseEnvelope(data []byte) (string, []byte, [][]byte, error) {
	if !utf8.Valid(data) {
		return "", nil, nil, errors.New("конверт не UTF-8")
	}
	obj, err := strictObject(data, []string{"payloadType", "payload", "signatures"}, nil)
	if err != nil {
		return "", nil, nil, fmt.Errorf("конверт: %w", err)
	}
	ptype, err := asString(obj["payloadType"])
	if err != nil {
		return "", nil, nil, fmt.Errorf("payloadType: %w", err)
	}
	pb64, err := asString(obj["payload"])
	if err != nil {
		return "", nil, nil, fmt.Errorf("payload: %w", err)
	}
	payload, err := canonicalB64(pb64)
	if err != nil {
		return "", nil, nil, fmt.Errorf("payload: %w", err)
	}
	raw := obj["signatures"]
	if len(raw) == 0 || raw[0] != '[' {
		return "", nil, nil, errors.New("signatures: не массив")
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return "", nil, nil, fmt.Errorf("signatures: %w", err)
	}
	if len(items) == 0 {
		return "", nil, nil, errors.New("signatures: пусто")
	}
	sigs := make([][]byte, 0, len(items))
	for i, it := range items {
		so, err := strictObject(it, []string{"sig"}, []string{"keyid"})
		if err != nil {
			return "", nil, nil, fmt.Errorf("signatures[%d]: %w", i, err)
		}
		if k, ok := so["keyid"]; ok {
			if _, err := asString(k); err != nil {
				return "", nil, nil, fmt.Errorf("signatures[%d].keyid: %w", i, err)
			}
		}
		s64, err := asString(so["sig"])
		if err != nil {
			return "", nil, nil, fmt.Errorf("signatures[%d].sig: %w", i, err)
		}
		sig, err := canonicalB64(s64)
		if err != nil {
			return "", nil, nil, fmt.Errorf("signatures[%d].sig: %w", i, err)
		}
		sigs = append(sigs, sig)
	}
	return ptype, payload, sigs, nil
}

var (
	reVersion = regexp.MustCompile(`^[1-9][0-9]*$`)
	reTime    = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$`)
	reKeyID   = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)
)

// ParsePayload — строгий разбор payload (спецификация §5).
func ParsePayload(data []byte) (Payload, error) {
	var p Payload
	if !utf8.Valid(data) {
		return p, errors.New("payload не UTF-8")
	}
	obj, err := strictObject(data,
		[]string{"version", "issued_at", "revoked_intermediates", "distrusted_roots"},
		[]string{"min_leaf_not_before"})
	if err != nil {
		return p, err
	}
	vs := string(obj["version"])
	if !reVersion.MatchString(vs) {
		return p, fmt.Errorf("version %q", vs)
	}
	n, err := strconv.ParseUint(vs, 10, 64)
	if err != nil || n > MaxVersion {
		return p, fmt.Errorf("version %q вне 1..2^53−1", vs)
	}
	p.Version = n
	if p.IssuedAt, err = asTime(obj["issued_at"]); err != nil {
		return p, fmt.Errorf("issued_at: %w", err)
	}
	if p.RevokedIntermediates, err = asKeyIDs(obj["revoked_intermediates"]); err != nil {
		return p, fmt.Errorf("revoked_intermediates: %w", err)
	}
	if p.DistrustedRoots, err = asKeyIDs(obj["distrusted_roots"]); err != nil {
		return p, fmt.Errorf("distrusted_roots: %w", err)
	}
	if raw, ok := obj["min_leaf_not_before"]; ok {
		if p.MinLeafNotBefore, err = asTime(raw); err != nil {
			return p, fmt.Errorf("min_leaf_not_before: %w", err)
		}
	}
	return p, nil
}

func asTime(raw json.RawMessage) (time.Time, error) {
	s, err := asString(raw)
	if err != nil {
		return time.Time{}, err
	}
	if !reTime.MatchString(s) {
		return time.Time{}, fmt.Errorf("формат %q", s)
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

func asKeyIDs(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 || raw[0] != '[' {
		return nil, errors.New("не массив")
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(items))
	seen := map[string]bool{}
	for i, it := range items {
		s, err := asString(it)
		if err != nil {
			return nil, fmt.Errorf("[%d]: %w", i, err)
		}
		if !reKeyID.MatchString(s) {
			return nil, fmt.Errorf("[%d]: key_id %q", i, s)
		}
		if b, err := base64.RawURLEncoding.Strict().DecodeString(s); err != nil || len(b) != 32 ||
			base64.RawURLEncoding.EncodeToString(b) != s {
			return nil, fmt.Errorf("[%d]: key_id %q не каноничен", i, s)
		}
		if seen[s] {
			return nil, fmt.Errorf("[%d]: повтор %s", i, s)
		}
		seen[s] = true
		out = append(out, s)
	}
	return out, nil
}

func asString(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || raw[0] != '"' {
		return "", errors.New("не строка")
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", err
	}
	return s, nil
}

func canonicalB64(s string) ([]byte, error) {
	b, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return nil, err
	}
	if base64.StdEncoding.EncodeToString(b) != s {
		return nil, errors.New("base64 не каноничен")
	}
	return b, nil
}

// strictObject разбирает ровно один JSON-объект: без повторов ключей, без неизвестных ключей,
// со всеми обязательными, без данных после объекта.
func strictObject(data []byte, required, optional []string) (map[string]json.RawMessage, error) {
	allowed := map[string]bool{}
	for _, k := range required {
		allowed[k] = true
	}
	for _, k := range optional {
		allowed[k] = true
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, errors.New("не объект")
	}
	out := map[string]json.RawMessage{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, err
		}
		k := kt.(string)
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("повтор поля %q", k)
		}
		if !allowed[k] {
			return nil, fmt.Errorf("неизвестное поле %q", k)
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, err
		}
		out[k] = raw
	}
	if _, err := dec.Token(); err != nil { // закрывающая '}'
		return nil, err
	}
	if _, err := dec.Token(); err == nil {
		return nil, errors.New("данные после объекта")
	} else if !errors.Is(err, io.EOF) {
		return nil, err
	}
	for _, k := range required {
		if _, ok := out[k]; !ok {
			return nil, fmt.Errorf("нет поля %q", k)
		}
	}
	return out, nil
}

func fmtTime(t time.Time) string { return t.UTC().Format(time.RFC3339) }
