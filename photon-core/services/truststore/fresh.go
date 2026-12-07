package truststore

// Запись свежести (docs/server-trust-freshness.md §8, ADR-135 п. 6) — рядом с записью состояния, отдельно от
// неё: формат записи состояния общий с другими клиентами и не меняется.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/servertrust"
)

// FreshFormat — формат записи свежести.
const FreshFormat = "photon-server-trust-freshness/1"

// FreshBackend — где лежит запись свежести. Реализуют StorageBackend и FileBackend.
type FreshBackend interface {
	LoadFresh() ([]byte, error) // nil — записи нет
	SaveFresh([]byte) error
}

var keyFresh = []byte("freshness")

func (b StorageBackend) LoadFresh() ([]byte, error) {
	var out []byte
	err := b.St.View(context.Background(), func(tx ports.ReadTx) error {
		v, err := tx.Get(Namespace, keyFresh)
		if err == nil {
			out = append([]byte(nil), v...)
			return nil
		}
		if errors.Is(err, ports.ErrNotFound) {
			return nil
		}
		return err
	})
	return out, err
}

func (b StorageBackend) SaveFresh(raw []byte) error {
	return b.St.Update(context.Background(), func(tx ports.WriteTx) error { return tx.Put(Namespace, keyFresh, raw) })
}

func (b FileBackend) LoadFresh() ([]byte, error) {
	raw, err := os.ReadFile(b.Path + ".freshness")
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return raw, err
}

func (b FileBackend) SaveFresh(raw []byte) error { return atomicWrite(b.Path+".freshness", raw) }

type freshRecord struct {
	Format        string   `json:"format"`
	DelegationB64 string   `json:"delegation_b64,omitempty"`
	RevokedKeys   []string `json:"revoked_keys"`
	FreshnessB64  string   `json:"freshness_b64,omitempty"`
	// ClockFloor — нижняя граница времени (D-4): наибольшее наблюдённое время, но не дальше expires_at последнего
	// утверждения. Откат часов между запусками ниже неё не опускает T.
	ClockFloor string `json:"clock_floor,omitempty"`
}

// EncodeFresh — запись свежести. delegation — конверт текущего делегирования (nil — нет).
func EncodeFresh(delegation []byte, fs servertrust.FreshState, floor time.Time) []byte {
	r := freshRecord{Format: FreshFormat, RevokedKeys: servertrust.Sorted(fs.Revoked)}
	if !floor.IsZero() {
		r.ClockFloor = floor.UTC().Format(time.RFC3339Nano)
	}
	if delegation != nil {
		r.DelegationB64 = base64.StdEncoding.EncodeToString(delegation)
	}
	if fs.FreshEnv != nil {
		r.FreshnessB64 = base64.StdEncoding.EncodeToString(fs.FreshEnv)
	}
	sort.Strings(r.RevokedKeys)
	b, _ := json.Marshal(r)
	return b
}

// DecodeFresh восстанавливает состояние свежести, проверяя всё заново по текущему состоянию доверия:
// непрошедшее отбрасывается (закрытый отказ — точка не свежа до получения статуса). Повреждённая запись —
// пустое состояние и ошибка для журнала. Возвращает и конверт делегирования, прошедший проверку.
func DecodeFresh(v *servertrust.Verifier, st servertrust.State, raw []byte, clock time.Time) (servertrust.FreshState, []byte, error) {
	fs, del, _, err := DecodeFreshFloor(v, st, raw, clock)
	return fs, del, err
}

// DecodeFreshFloor — DecodeFresh и нижняя граница времени записи (D-4). Проверка документов идёт при
// T = max(clock, граница): откат часов не возвращает силу истёкшему.
func DecodeFreshFloor(v *servertrust.Verifier, st servertrust.State, raw []byte, clock time.Time) (servertrust.FreshState, []byte, time.Time, error) {
	fs := servertrust.FreshState{Revoked: map[string]bool{}}
	if raw == nil {
		return fs, nil, time.Time{}, nil
	}
	var r freshRecord
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil || r.Format != FreshFormat {
		return fs, nil, time.Time{}, fmt.Errorf("truststore: запись свежести повреждена: %v", err)
	}
	var floor time.Time
	if r.ClockFloor != "" {
		f, err := time.Parse(time.RFC3339Nano, r.ClockFloor)
		if err != nil {
			return fs, nil, time.Time{}, fmt.Errorf("truststore: clock_floor: %w", err)
		}
		floor = f
		if floor.After(clock) {
			clock = floor
		}
	}
	fs, del, err := decodeDocs(v, st, r, fs, clock)
	return fs, del, floor, err
}

func decodeDocs(v *servertrust.Verifier, st servertrust.State, r freshRecord, fs servertrust.FreshState, clock time.Time) (servertrust.FreshState, []byte, error) {
	for _, id := range r.RevokedKeys {
		fs.Revoked[id] = true
	}
	var del []byte
	if r.DelegationB64 != "" {
		env, err := base64.StdEncoding.Strict().DecodeString(r.DelegationB64)
		if err != nil {
			return fs, nil, fmt.Errorf("truststore: делегирование: %w", err)
		}
		res, ns := v.ApplyDelegation(st, fs, env, clock)
		if res.Outcome != servertrust.Applied {
			return fs, nil, fmt.Errorf("truststore: делегирование отвергнуто при чтении: %s", res.Outcome)
		}
		fs, del = ns, env
	}
	if r.FreshnessB64 != "" && del != nil {
		env, err := base64.StdEncoding.Strict().DecodeString(r.FreshnessB64)
		if err != nil {
			return fs, del, fmt.Errorf("truststore: утверждение: %w", err)
		}
		if res, ns := v.ApplyFreshness(st, fs, env, clock); res.Outcome == servertrust.Accepted {
			fs = ns
		}
	}
	return fs, del, nil
}

// LoadFresh — состояние свежести из хранилища (если backend его поддерживает) и базовое делегирование сборки,
// если оно новее записанного.
func (s *Store) LoadFresh(st servertrust.State, baseline []byte, clock time.Time) (servertrust.FreshState, []byte, time.Time, error) {
	var raw []byte
	var rerr error
	if fb, ok := s.b.(FreshBackend); ok {
		raw, rerr = fb.LoadFresh()
	}
	fs, del, floor, derr := DecodeFreshFloor(s.verifier, st, raw, clock)
	if baseline != nil {
		if res, ns := s.verifier.ApplyDelegation(st, fs, baseline, clock); res.Outcome == servertrust.Applied {
			fs, del = ns, baseline
		}
	}
	return fs, del, floor, errors.Join(rerr, derr)
}

// SaveFresh записывает состояние свежести. Без поддержки в backend — ничего (состояние только в памяти).
func (s *Store) SaveFresh(delegation []byte, fs servertrust.FreshState, floor time.Time) error {
	fb, ok := s.b.(FreshBackend)
	if !ok {
		return nil
	}
	return fb.SaveFresh(EncodeFresh(delegation, fs, floor))
}
