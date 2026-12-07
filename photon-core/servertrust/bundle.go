package servertrust

// Снимок доверенного состояния (D-5): статус, делегирование и утверждение свежести одним документом. Формат общий
// для trust-ops (photon-trustops publish) и сервера (tlsstore.BundleSource).

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// BundleFormat — формат снимка.
const BundleFormat = "photon-trust-bundle/1"

// MaxDocBytes — предел каждого документа снимка (как предел статуса у клиента).
const MaxDocBytes = 64 << 10

// Bundle — согласованный снимок.
type Bundle struct {
	Status, Delegation, Freshness []byte
}

type bundleFile struct {
	Format        string `json:"format"`
	StatusB64     string `json:"status_b64"`
	DelegationB64 string `json:"delegation_b64"`
	FreshnessB64  string `json:"freshness_b64"`
}

// EncodeBundle — файл снимка.
func EncodeBundle(b Bundle) []byte {
	out, _ := json.Marshal(bundleFile{Format: BundleFormat,
		StatusB64:     base64.StdEncoding.EncodeToString(b.Status),
		DelegationB64: base64.StdEncoding.EncodeToString(b.Delegation),
		FreshnessB64:  base64.StdEncoding.EncodeToString(b.Freshness)})
	return out
}

// DecodeBundle — строгий разбор: неизвестные поля, другой формат, пустой документ — ошибка.
func DecodeBundle(raw []byte) (Bundle, error) {
	var f bundleFile
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return Bundle{}, fmt.Errorf("servertrust: снимок: %w", err)
	}
	if f.Format != BundleFormat {
		return Bundle{}, fmt.Errorf("servertrust: снимок: формат %q", f.Format)
	}
	var b Bundle
	for _, x := range []struct {
		s   string
		dst *[]byte
	}{{f.StatusB64, &b.Status}, {f.DelegationB64, &b.Delegation}, {f.FreshnessB64, &b.Freshness}} {
		v, err := base64.StdEncoding.Strict().DecodeString(x.s)
		if err != nil || len(v) == 0 || len(v) > MaxDocBytes {
			return Bundle{}, errors.New("servertrust: снимок: документ пуст, не base64 или больше предела")
		}
		*x.dst = v
	}
	return b, nil
}

// BundleConsistent — утверждение относится ровно к статусу и делегированию снимка. Подписи не проверяются
// (это VerifyBundle).
func BundleConsistent(b Bundle) (statusVersion uint64, issued time.Time, err error) {
	v, h, err := StatusOf(b.Status)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("статус: %w", err)
	}
	dv, err := DelegationVersionOf(b.Delegation)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("делегирование: %w", err)
	}
	f, err := FreshnessOf(b.Freshness)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("утверждение: %w", err)
	}
	if f.StatusVersion != v || f.StatusSHA256 != h || f.DelegationVersion != dv {
		return 0, time.Time{}, fmt.Errorf("утверждение о статусе %d и делегировании %d, в снимке %d и %d", f.StatusVersion, f.DelegationVersion, v, dv)
	}
	return v, f.IssuedAt, nil
}

// VerifyBundle — полная проверка снимка так, как его примет клиент без состояния: статус, делегирование и
// утверждение на пустом состоянии.
func (v *Verifier) VerifyBundle(b Bundle, now time.Time) error {
	if _, _, err := BundleConsistent(b); err != nil {
		return err
	}
	res, st := v.ApplyBaseline(State{}, b.Status, now)
	if res.Outcome != Applied {
		return fmt.Errorf("статус: %s (%v)", res.Outcome, res.Err)
	}
	res, fs := v.ApplyDelegation(st, FreshState{}, b.Delegation, now)
	if res.Outcome != Applied {
		return fmt.Errorf("делегирование: %s (%v)", res.Outcome, res.Err)
	}
	if res, _ := v.ApplyFreshness(st, fs, b.Freshness, now); res.Outcome != Accepted {
		return fmt.Errorf("утверждение: %s (%v)", res.Outcome, res.Err)
	}
	return nil
}
