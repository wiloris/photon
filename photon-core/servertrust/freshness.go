package servertrust

// Свежесть статуса — docs/server-trust-freshness.md (ADR-135). Делегирование ключей свежести подписывают 2 из 3
// корней по правилам статуса; утверждение свежести — один действующий ключ F. Как и остальной пакет: без сети,
// часов и хранилища; входное состояние не изменяется.

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
	"unicode/utf8"
)

const (
	// DelegationType — payloadType делегирования (спецификация §2).
	DelegationType = "application/vnd.photon.server-trust-freshness-delegation.v1+json"
	// FreshnessType — payloadType утверждения свежести (§4).
	FreshnessType = "application/vnd.photon.server-trust-freshness.v1+json"

	// MaxAge — предельный возраст утверждения свежести (ADR-135 п. 2). Константа, не настройка.
	MaxAge = 15 * 24 * time.Hour
	// MaxFreshKeyLifetime — предельный срок ключа F в делегировании (§2).
	MaxFreshKeyLifetime = 400 * 24 * time.Hour
	// MaxFreshKeys — предельное число действующих ключей F в делегировании (§2).
	MaxFreshKeys = 4
)

// Исходы делегирования и утверждения свежести (§3.1, §4). Applied, Stale, Replay, Conflict — общие со статусом.
const (
	DelegationRejected1 Outcome = "delegation:1"
	DelegationRejected2 Outcome = "delegation:2"
	DelegationRejected3 Outcome = "delegation:3"
	DelegationRejected5 Outcome = "delegation:5"

	Accepted           Outcome = "accepted"
	FreshnessRejected1 Outcome = "freshness:1"
	FreshnessRejected2 Outcome = "freshness:2"
	FreshnessRejected3 Outcome = "freshness:3"
	FreshnessRejected4 Outcome = "freshness:4"
	FreshnessRejected5 Outcome = "freshness:5"
	FreshnessRejected6 Outcome = "freshness:6"
)

// FreshKey — ключ F в делегировании.
type FreshKey struct {
	KeyID     string
	Pub       *ecdsa.PublicKey
	SPKI      []byte
	NotBefore time.Time
	NotAfter  time.Time
}

func (k FreshKey) validAt(t time.Time) bool { return !t.Before(k.NotBefore) && !t.After(k.NotAfter) }

// Delegation — разобранный payload делегирования.
type Delegation struct {
	Version     uint64
	IssuedAt    time.Time
	Keys        []FreshKey
	RevokedKeys []string
}

// Freshness — разобранный payload утверждения свежести.
type Freshness struct {
	StatusVersion     uint64
	StatusSHA256      string
	DelegationVersion uint64
	IssuedAt          time.Time
	ExpiresAt         time.Time
}

// FreshState — состояние свежести клиента (§3). Нулевое значение — начальное.
type FreshState struct {
	DVersion uint64
	DPayload []byte
	Revoked  map[string]bool
	// Fresh — принятое утверждение (байты конверта) и его разбор; FreshEnv == nil — утверждения нет.
	FreshEnv []byte
	Fresh    Freshness
	// FreshKeyID — ключ, подписавший Fresh.
	FreshKeyID string
}

// Clone — независимая копия.
func (f FreshState) Clone() FreshState {
	c := f
	c.DPayload = bytes.Clone(f.DPayload)
	c.FreshEnv = bytes.Clone(f.FreshEnv)
	c.Revoked = make(map[string]bool, len(f.Revoked))
	for k := range f.Revoked {
		c.Revoked[k] = true
	}
	return c
}

// delegation — текущее делегирование (разбор DPayload); ok=false — делегирования нет.
func (f FreshState) delegation() (Delegation, bool) {
	if f.DVersion == 0 {
		return Delegation{}, false
	}
	d, err := ParseDelegation(f.DPayload)
	return d, err == nil
}

// StatusHash — base64url без дополнения от SHA-256 байтов payload статуса (§4).
func StatusHash(payload []byte) string {
	sum := sha256.Sum256(payload)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// rootSigners — §6 шаги 4–5 server-trust.md: доверенные корни (срок по t, вне distrusted и selfDistrust), чья
// подпись конверта проверилась. Корень считается один раз.
func (v *Verifier) rootSigners(st State, ptype string, payload []byte, sigs [][]byte, t time.Time, selfDistrust map[string]bool) map[string]bool {
	digest := sha256.Sum256(pae(ptype, payload))
	signers := map[string]bool{}
	for i, r := range v.roots {
		id := v.rootIDs[i]
		if !validAt(r, t) || st.Distrusted[id] || selfDistrust[id] {
			continue
		}
		pub := r.PublicKey.(*ecdsa.PublicKey)
		for _, sig := range sigs {
			if ecdsa.VerifyASN1(pub, digest[:], sig) {
				signers[id] = true
				break
			}
		}
	}
	return signers
}

// ApplyDelegation — §3.1. st — текущее состояние доверия (корни в distrusted не подписывают; T по t_floor).
func (v *Verifier) ApplyDelegation(st State, fs FreshState, envelope []byte, clock time.Time) (Result, FreshState) {
	t := st.clockT(clock)
	ptype, payload, sigs, err := parseEnvelope(envelope)
	if err == nil && ptype != DelegationType {
		err = fmt.Errorf("payloadType %q", ptype)
	}
	if err != nil {
		return Result{DelegationRejected1, err}, fs
	}
	d, err := ParseDelegation(payload)
	if err != nil {
		return Result{DelegationRejected2, err}, fs
	}
	if d.IssuedAt.After(t.Add(24 * time.Hour)) {
		return Result{DelegationRejected3, fmt.Errorf("issued_at %s позже T+24ч (%s)", fmtTime(d.IssuedAt), fmtTime(t))}, fs
	}
	if n := len(v.rootSigners(st, ptype, payload, sigs, t, nil)); n < 2 {
		return Result{DelegationRejected5, fmt.Errorf("подписавших доверенных корней: %d", n)}, fs
	}
	switch {
	case d.Version < fs.DVersion:
		return Result{Stale, fmt.Errorf("версия делегирования %d < %d", d.Version, fs.DVersion)}, fs
	case d.Version == fs.DVersion && bytes.Equal(payload, fs.DPayload):
		return Result{Replay, nil}, fs
	case d.Version == fs.DVersion:
		return Result{Conflict, fmt.Errorf("версия делегирования %d с другим содержимым", d.Version)}, fs
	}
	out := fs.Clone()
	for _, id := range d.RevokedKeys {
		out.Revoked[id] = true
	}
	out.DVersion, out.DPayload = d.Version, bytes.Clone(payload)
	return Result{Applied, nil}, out
}

// ApplyFreshness — §4. st — текущее состояние доверия: утверждение относится ровно к его статусу.
func (v *Verifier) ApplyFreshness(st State, fs FreshState, envelope []byte, clock time.Time) (Result, FreshState) {
	t := st.clockT(clock)
	ptype, payload, sigs, err := parseEnvelope(envelope)
	if err == nil && ptype != FreshnessType {
		err = fmt.Errorf("payloadType %q", ptype)
	}
	if err != nil {
		return Result{FreshnessRejected1, err}, fs
	}
	f, err := ParseFreshness(payload)
	if err != nil {
		return Result{FreshnessRejected2, err}, fs
	}
	if f.IssuedAt.After(t.Add(24 * time.Hour)) {
		return Result{FreshnessRejected3, fmt.Errorf("issued_at %s позже T+24ч (%s)", fmtTime(f.IssuedAt), fmtTime(t))}, fs
	}
	d, ok := fs.delegation()
	if !ok || f.DelegationVersion != fs.DVersion {
		return Result{FreshnessRejected4, fmt.Errorf("делегирование версии %d, у клиента %d", f.DelegationVersion, fs.DVersion)}, fs
	}
	signer := ""
	digest := sha256.Sum256(pae(ptype, payload))
	for _, k := range d.Keys {
		if fs.Revoked[k.KeyID] || !k.validAt(f.IssuedAt) || !k.validAt(t) {
			continue
		}
		for _, sig := range sigs {
			if ecdsa.VerifyASN1(k.Pub, digest[:], sig) {
				signer = k.KeyID
				break
			}
		}
		if signer != "" {
			break
		}
	}
	if signer == "" {
		return Result{FreshnessRejected5, errors.New("нет подписи действующего ключа свежести")}, fs
	}
	if st.Version == 0 || f.StatusVersion != st.Version || f.StatusSHA256 != StatusHash(st.Payload) {
		return Result{FreshnessRejected6, fmt.Errorf("утверждение о статусе %d, у клиента %d", f.StatusVersion, st.Version)}, fs
	}
	if fs.FreshEnv != nil && !f.IssuedAt.After(fs.Fresh.IssuedAt) {
		return Result{Stale, fmt.Errorf("утверждение не новее принятого (%s)", fmtTime(fs.Fresh.IssuedAt))}, fs
	}
	out := fs.Clone()
	out.FreshEnv, out.Fresh, out.FreshKeyID = bytes.Clone(envelope), f, signer
	return Result{Accepted, nil}, out
}

// FreshUntil — до какого момента статус свеж (§4.1); нулевое время и ошибка — не свеж вовсе (без учёта часов).
func FreshUntil(st State, fs FreshState) (time.Time, error) {
	if fs.FreshEnv == nil {
		return time.Time{}, errors.New("утверждения свежести нет")
	}
	d, ok := fs.delegation()
	if !ok || fs.Fresh.DelegationVersion != fs.DVersion {
		return time.Time{}, errors.New("утверждение относится к прежнему делегированию")
	}
	var key *FreshKey
	for i := range d.Keys {
		if d.Keys[i].KeyID == fs.FreshKeyID {
			key = &d.Keys[i]
		}
	}
	if key == nil || fs.Revoked[fs.FreshKeyID] {
		return time.Time{}, errors.New("ключ утверждения больше не действует")
	}
	if st.Version == 0 || fs.Fresh.StatusVersion != st.Version || fs.Fresh.StatusSHA256 != StatusHash(st.Payload) {
		return time.Time{}, errors.New("статус продвинулся после утверждения")
	}
	until := minTime(fs.Fresh.ExpiresAt, fs.Fresh.IssuedAt.Add(MaxAge))
	return minTime(until, key.NotAfter), nil
}

// Fresh — §4.1: статус свеж в момент clock (T = max(clock, t_floor)).
func Fresh(st State, fs FreshState, clock time.Time) error {
	until, err := FreshUntil(st, fs)
	if err != nil {
		return err
	}
	if t := st.clockT(clock); !t.Before(until) {
		return fmt.Errorf("свежесть истекла %s (T %s)", fmtTime(until), fmtTime(t))
	}
	return nil
}

// ── разбор ──────────────────────────────────────────────────────────────────

func asVersion(raw json.RawMessage) (uint64, error) {
	vs := string(raw)
	if !reVersion.MatchString(vs) {
		return 0, fmt.Errorf("%q", vs)
	}
	n, err := strconv.ParseUint(vs, 10, 64)
	if err != nil || n > MaxVersion {
		return 0, fmt.Errorf("%q вне 1..2^53−1", vs)
	}
	return n, nil
}

// ParseDelegation — строгий разбор payload делегирования (§2).
func ParseDelegation(data []byte) (Delegation, error) {
	var d Delegation
	if !utf8.Valid(data) {
		return d, errors.New("payload не UTF-8")
	}
	obj, err := strictObject(data, []string{"version", "issued_at", "keys", "revoked_keys"}, nil)
	if err != nil {
		return d, err
	}
	if d.Version, err = asVersion(obj["version"]); err != nil {
		return d, fmt.Errorf("version: %w", err)
	}
	if d.IssuedAt, err = asTime(obj["issued_at"]); err != nil {
		return d, fmt.Errorf("issued_at: %w", err)
	}
	if d.RevokedKeys, err = asKeyIDs(obj["revoked_keys"]); err != nil {
		return d, fmt.Errorf("revoked_keys: %w", err)
	}
	revoked := map[string]bool{}
	for _, id := range d.RevokedKeys {
		revoked[id] = true
	}
	raw := obj["keys"]
	if len(raw) == 0 || raw[0] != '[' {
		return d, errors.New("keys: не массив")
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return d, fmt.Errorf("keys: %w", err)
	}
	if len(items) > MaxFreshKeys {
		return d, fmt.Errorf("keys: %d ключей, предел %d", len(items), MaxFreshKeys)
	}
	seen := map[string]bool{}
	for i, it := range items {
		k, err := parseFreshKey(it)
		if err != nil {
			return d, fmt.Errorf("keys[%d]: %w", i, err)
		}
		if seen[k.KeyID] {
			return d, fmt.Errorf("keys[%d]: повтор %s", i, k.KeyID)
		}
		if revoked[k.KeyID] {
			return d, fmt.Errorf("keys[%d]: %s одновременно в revoked_keys", i, k.KeyID)
		}
		seen[k.KeyID] = true
		d.Keys = append(d.Keys, k)
	}
	return d, nil
}

func parseFreshKey(raw json.RawMessage) (FreshKey, error) {
	var k FreshKey
	o, err := strictObject(raw, []string{"key_id", "spki", "not_before", "not_after"}, nil)
	if err != nil {
		return k, err
	}
	ids, err := asKeyIDs(json.RawMessage("[" + string(o["key_id"]) + "]"))
	if err != nil {
		return k, fmt.Errorf("key_id: %w", err)
	}
	s, err := asString(o["spki"])
	if err != nil {
		return k, fmt.Errorf("spki: %w", err)
	}
	if k.SPKI, err = canonicalB64(s); err != nil {
		return k, fmt.Errorf("spki: %w", err)
	}
	pub, err := x509.ParsePKIXPublicKey(k.SPKI)
	if err != nil {
		return k, fmt.Errorf("spki: %w", err)
	}
	ec, ok := pub.(*ecdsa.PublicKey)
	if !ok || ec.Curve != elliptic.P256() {
		return k, errors.New("spki: ключ не ECDSA P-256")
	}
	k.Pub = ec
	sum := sha256.Sum256(k.SPKI)
	if k.KeyID = base64.RawURLEncoding.EncodeToString(sum[:]); k.KeyID != ids[0] {
		return k, fmt.Errorf("key_id %s не равен key_id spki %s", ids[0], k.KeyID)
	}
	if k.NotBefore, err = asTime(o["not_before"]); err != nil {
		return k, fmt.Errorf("not_before: %w", err)
	}
	if k.NotAfter, err = asTime(o["not_after"]); err != nil {
		return k, fmt.Errorf("not_after: %w", err)
	}
	if !k.NotBefore.Before(k.NotAfter) {
		return k, errors.New("not_before не раньше not_after")
	}
	if k.NotAfter.Sub(k.NotBefore) > MaxFreshKeyLifetime {
		return k, fmt.Errorf("срок ключа больше %s", MaxFreshKeyLifetime)
	}
	return k, nil
}

// ParseFreshness — строгий разбор payload утверждения свежести (§4).
func ParseFreshness(data []byte) (Freshness, error) {
	var f Freshness
	if !utf8.Valid(data) {
		return f, errors.New("payload не UTF-8")
	}
	obj, err := strictObject(data, []string{"status_version", "status_sha256", "delegation_version", "issued_at", "expires_at"}, nil)
	if err != nil {
		return f, err
	}
	if f.StatusVersion, err = asVersion(obj["status_version"]); err != nil {
		return f, fmt.Errorf("status_version: %w", err)
	}
	if f.DelegationVersion, err = asVersion(obj["delegation_version"]); err != nil {
		return f, fmt.Errorf("delegation_version: %w", err)
	}
	ids, err := asKeyIDs(json.RawMessage("[" + string(obj["status_sha256"]) + "]"))
	if err != nil {
		return f, fmt.Errorf("status_sha256: %w", err)
	}
	f.StatusSHA256 = ids[0]
	if f.IssuedAt, err = asTime(obj["issued_at"]); err != nil {
		return f, fmt.Errorf("issued_at: %w", err)
	}
	if f.ExpiresAt, err = asTime(obj["expires_at"]); err != nil {
		return f, fmt.Errorf("expires_at: %w", err)
	}
	if !f.IssuedAt.Before(f.ExpiresAt) {
		return f, errors.New("expires_at не позже issued_at")
	}
	if f.ExpiresAt.Sub(f.IssuedAt) > MaxAge {
		return f, fmt.Errorf("expires_at дальше issued_at + %s", MaxAge)
	}
	return f, nil
}
