package servertrust

// Выпуск документов свежести — оснастка trust-ops (cmd/photon-trustops) и испытаний. Проверка здесь не
// ослабляется: выпущенное проходит те же ApplyDelegation/ApplyFreshness, что и полученное по сети.

import (
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// SignEnvelope — конверт DSSE (спецификация server-trust.md §5): подпись каждым ключом над PAE.
func SignEnvelope(ptype string, payload []byte, keys ...*ecdsa.PrivateKey) ([]byte, error) {
	if len(keys) == 0 {
		return nil, fmt.Errorf("servertrust: нет ключей подписи")
	}
	digest := sha256.Sum256(pae(ptype, payload))
	type sig struct {
		Sig string `json:"sig"`
	}
	env := struct {
		PayloadType string `json:"payloadType"`
		Payload     string `json:"payload"`
		Signatures  []sig  `json:"signatures"`
	}{PayloadType: ptype, Payload: base64.StdEncoding.EncodeToString(payload)}
	for _, k := range keys {
		s, err := ecdsa.SignASN1(rand.Reader, k, digest[:])
		if err != nil {
			return nil, err
		}
		env.Signatures = append(env.Signatures, sig{base64.StdEncoding.EncodeToString(s)})
	}
	return json.Marshal(env)
}

// PublicKeyID — key_id открытого ключа (base64url SHA-256 SPKI).
func PublicKeyID(pub *ecdsa.PublicKey) (string, []byte, error) {
	spki, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(spki)
	return base64.RawURLEncoding.EncodeToString(sum[:]), spki, nil
}

// NewFreshKey — запись ключа F для делегирования.
func NewFreshKey(pub *ecdsa.PublicKey, notBefore, notAfter time.Time) (FreshKey, error) {
	id, spki, err := PublicKeyID(pub)
	if err != nil {
		return FreshKey{}, err
	}
	return FreshKey{KeyID: id, Pub: pub, SPKI: spki, NotBefore: notBefore.UTC().Truncate(time.Second), NotAfter: notAfter.UTC().Truncate(time.Second)}, nil
}

func quoteList(ids []string) string {
	q := make([]string, len(ids))
	for i, s := range ids {
		q[i] = strconv.Quote(s)
	}
	return "[" + strings.Join(q, ",") + "]"
}

// EncodeDelegation — payload делегирования (§2) в каноническом виде.
func EncodeDelegation(d Delegation) []byte {
	keys := make([]string, len(d.Keys))
	for i, k := range d.Keys {
		keys[i] = fmt.Sprintf(`{"key_id":%q,"spki":%q,"not_before":%q,"not_after":%q}`,
			k.KeyID, base64.StdEncoding.EncodeToString(k.SPKI), fmtTime(k.NotBefore), fmtTime(k.NotAfter))
	}
	revoked := d.RevokedKeys
	if revoked == nil {
		revoked = []string{}
	}
	return []byte(fmt.Sprintf(`{"version":%d,"issued_at":%q,"keys":[%s],"revoked_keys":%s}`,
		d.Version, fmtTime(d.IssuedAt), strings.Join(keys, ","), quoteList(revoked)))
}

// EncodeFreshness — payload утверждения свежести (§4).
func EncodeFreshness(f Freshness) []byte {
	return []byte(fmt.Sprintf(`{"status_version":%d,"status_sha256":%q,"delegation_version":%d,"issued_at":%q,"expires_at":%q}`,
		f.StatusVersion, f.StatusSHA256, f.DelegationVersion, fmtTime(f.IssuedAt), fmtTime(f.ExpiresAt)))
}

// EnvelopeType — payloadType конверта DSSE; подписи не проверяются.
func EnvelopeType(envelope []byte) (string, error) {
	ptype, _, _, err := parseEnvelope(envelope)
	return ptype, err
}

// StatusOf — версия и хеш payload статуса из конверта (для выпуска утверждения о нём). Подписи не проверяются:
// выпускающий утверждает о файле, который публикует сам.
func StatusOf(envelope []byte) (version uint64, hash string, err error) {
	ptype, payload, _, err := parseEnvelope(envelope)
	if err != nil {
		return 0, "", err
	}
	if !StatusPayloadType(ptype) {
		return 0, "", fmt.Errorf("payloadType %q", ptype)
	}
	p, err := ParsePayload(payload)
	if err != nil {
		return 0, "", err
	}
	return p.Version, StatusHash(payload), nil
}

// DelegationVersionOf — версия делегирования из конверта (без проверки подписей).
func DelegationVersionOf(envelope []byte) (uint64, error) {
	ptype, payload, _, err := parseEnvelope(envelope)
	if err != nil {
		return 0, err
	}
	if ptype != DelegationType {
		return 0, fmt.Errorf("payloadType %q", ptype)
	}
	d, err := ParseDelegation(payload)
	if err != nil {
		return 0, err
	}
	return d.Version, nil
}

// FreshnessOf — разобранное утверждение свежести из конверта (без проверки подписи: согласованность снимка
// публикации, D-5; подпись проверяет ApplyFreshness).
func FreshnessOf(envelope []byte) (Freshness, error) {
	ptype, payload, _, err := parseEnvelope(envelope)
	if err != nil {
		return Freshness{}, err
	}
	if ptype != FreshnessType {
		return Freshness{}, fmt.Errorf("payloadType %q", ptype)
	}
	return ParseFreshness(payload)
}
