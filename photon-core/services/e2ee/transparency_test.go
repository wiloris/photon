package e2ee

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	"github.com/wiloris/photon/photon-core/services/e2ee/kt"
)

type ktTestStorage struct {
	ports.Storage
	data        map[string][]byte
	readError   func(key string, writing bool) error
	lastRead    string
	updateCalls int
}

type ktTestTx struct {
	ports.WriteTx
	store   *ktTestStorage
	data    map[string][]byte
	writing bool
}

func (s *ktTestStorage) View(_ context.Context, fn func(ports.ReadTx) error) error {
	return fn(&ktTestTx{store: s, data: s.data})
}

func (s *ktTestStorage) Update(_ context.Context, fn func(ports.WriteTx) error) error {
	s.updateCalls++
	next := maps.Clone(s.data)
	if err := fn(&ktTestTx{store: s, data: next, writing: true}); err != nil {
		return err
	}
	s.data = next
	return nil
}

func (tx *ktTestTx) Get(ns string, key []byte) ([]byte, error) {
	if ns != Namespace {
		return nil, ports.ErrNamespaceNotFound
	}
	name := string(key)
	tx.store.lastRead = name
	if tx.store.readError != nil {
		if err := tx.store.readError(name, tx.writing); err != nil {
			return nil, err
		}
	}
	value, found := tx.data[name]
	if !found {
		return nil, ports.ErrNotFound
	}
	return bytes.Clone(value), nil
}

func (tx *ktTestTx) Put(ns string, key, value []byte) error {
	if ns != Namespace {
		return ports.ErrNamespaceNotFound
	}
	tx.data[string(key)] = bytes.Clone(value)
	return nil
}

func putKTTestJSON(t *testing.T, data map[string][]byte, key string, value any) {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	data[key] = encoded
}

func TestKTMarkerReadTrustChecks(t *testing.T) {
	const account, device = "test-account", "test-device"
	signingKey := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	publicKey := signingKey.Public().(ed25519.PublicKey)
	entry := devlog.Genesis(account, 1, device, publicKey)
	tag := kt.AccountTag(account)
	duplicateKey := ktDupKey(tag)
	global := globalRec{
		State: devlog.State{
			Gen: 1, Seq: entry.Seq, Genesis: entry.Hash(),
			Devices: map[string]devlog.Device{device: {Active: true, Key: publicKey}},
		},
		Entries: []devlog.Entry{entry},
	}
	readFailure := fmt.Errorf("injected read failure: %w", io.ErrUnexpectedEOF)
	for _, tc := range []struct {
		name, key, alarm string
		value            []byte
		getErr, cause    error
		oldGeneration    bool
	}{
		{name: "absent"},
		{name: "empty", key: ktEvidKey, value: []byte{}},
		{name: "wrapped absence", key: ktEvidKey, getErr: fmt.Errorf("missing: %w", ports.ErrNotFound)},
		{name: "equivocation", key: ktEvidKey, value: []byte("present"), alarm: AlarmEquivocation},
		{name: "impersonation", key: duplicateKey, value: []byte("present"), alarm: AlarmImpersonation},
		{name: "older generation", oldGeneration: true, alarm: AlarmTaken},
		{name: "equivocation read error", key: ktEvidKey, getErr: readFailure, cause: io.ErrUnexpectedEOF},
		{name: "impersonation read error", key: duplicateKey, getErr: readFailure, cause: io.ErrUnexpectedEOF},
		{name: "namespace read error", key: ktEvidKey, getErr: ports.ErrNamespaceNotFound, cause: ports.ErrNamespaceNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			storage := &ktTestStorage{data: map[string][]byte{ktPosKey(tag, entry.Gen, entry.Seq): entry.Hash()}}
			putKTTestJSON(t, storage.data, globalPrefix+account, global)
			own := uint32(1)
			if tc.oldGeneration {
				own = 0
			}
			putKTTestJSON(t, storage.data, ktOwnGenKey, own)
			if tc.value != nil {
				storage.data[tc.key] = tc.value
			}
			storage.readError = func(key string, _ bool) error {
				if key == tc.key {
					return tc.getErr
				}
				return nil
			}
			svc := &Service{st: storage, ktKey: publicKey, dev: &Device{Account: account, ID: device, PublicKey: publicKey}}
			checkReadFailure := func(operation string, err error) {
				t.Helper()
				if !errors.Is(err, tc.cause) || storage.lastRead != tc.key {
					t.Fatalf("%s: error = %v, last read = %q, want cause %v and last read %q",
						operation, err, storage.lastRead, tc.cause, tc.key)
				}
			}
			conflict := tc.alarm == AlarmEquivocation || tc.alarm == AlarmImpersonation
			err := storage.View(ctx, func(tx ports.ReadTx) error { return svc.ktProven(tx, account, global) })
			if tc.cause != nil {
				checkReadFailure("ktProven", err)
			} else if conflict && !errors.Is(err, ErrTransparency) || !conflict && err != nil {
				t.Fatalf("ktProven: error = %v, conflict expected = %t", err, conflict)
			}
			unproven, err := svc.KTUnproven(ctx, []string{account})
			if tc.cause != nil {
				checkReadFailure("KTUnproven", err)
			} else if err != nil {
				t.Fatal("KTUnproven:", err)
			}
			if len(unproven) != 0 {
				t.Fatalf("unexpected refresh accounts: %v", unproven)
			}
			trust, err := svc.Trust(ctx, account)
			if tc.cause != nil {
				checkReadFailure("Trust", err)
				if trust != (AccountTrust{}) {
					t.Fatalf("Trust returned a partial result on failure: %+v", trust)
				}
			} else if err != nil || trust.Conflict != conflict || trust.Trusted == conflict || trust.Verified == conflict {
				t.Fatalf("Trust = %+v, %v, conflict expected = %t", trust, err, conflict)
			}
			alarm, err := svc.KTAlarm(ctx)
			if tc.cause != nil {
				checkReadFailure("KTAlarm", err)
			} else if err != nil {
				t.Fatal("KTAlarm:", err)
			}
			if alarm != tc.alarm {
				t.Fatalf("KTAlarm = %q, want %q", alarm, tc.alarm)
			}
		})
	}
}

func TestKTSyncMarkerRead(t *testing.T) {
	ctx := context.Background()
	signingKey := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	leaf := kt.LeafOf(devlog.Genesis("test-account", 1, "test-device", signingKey.Public().(ed25519.PublicKey))).Marshal()
	head := kt.Sign(signingKey, 1, kt.LeafHash(leaf))
	for _, tc := range []struct {
		name      string
		marker    []byte
		readError error
		wantError error
	}{
		{name: "absent"},
		{name: "empty", marker: []byte{}},
		{name: "present", marker: []byte("present"), wantError: ErrTransparency},
		{name: "read error", readError: fmt.Errorf("injected read failure: %w", io.ErrUnexpectedEOF), wantError: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := &ktTestStorage{data: map[string][]byte{}}
			if tc.marker != nil {
				storage.data[ktEvidKey] = tc.marker
			}
			storage.readError = func(key string, _ bool) error {
				if key == ktEvidKey {
					return tc.readError
				}
				return nil
			}
			svc := &Service{st: storage, ktKey: signingKey.Public().(ed25519.PublicKey)}
			fetches := 0
			err := svc.KTSync(ctx, head, func(context.Context, uint64, int) ([][]byte, error) {
				fetches++
				return [][]byte{leaf}, nil
			})
			if !errors.Is(err, tc.wantError) {
				t.Fatalf("KTSync: error = %v, want %v", err, tc.wantError)
			}
			if tc.wantError != nil {
				if fetches != 0 || storage.updateCalls != 0 || storage.lastRead != ktEvidKey {
					t.Fatalf("continued after evidence check: %d fetches, %d updates, last read %q",
						fetches, storage.updateCalls, storage.lastRead)
				}
			} else if fetches != 1 || storage.updateCalls != 1 {
				t.Fatalf("normal sync: %d fetches, %d updates", fetches, storage.updateCalls)
			}
		})
	}
}

func TestKTSyncMarkerReadDuringUpdateRollsBack(t *testing.T) {
	ctx := context.Background()
	signingKey := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	record := kt.LeafOf(devlog.Genesis("test-account", 1, "test-device", signingKey.Public().(ed25519.PublicKey)))
	leaf := record.Marshal()
	for _, tc := range []struct {
		name, key string
		head      kt.Head
		data      map[string][]byte
	}{
		{name: "contradiction", key: ktEvidKey, head: kt.Sign(signingKey, 0, make([]byte, 32)), data: map[string][]byte{}},
		{
			name: "duplicate", key: ktDupKey(record.Account), head: kt.Sign(signingKey, 1, kt.LeafHash(leaf)),
			data: map[string][]byte{
				ktPosKey(record.Account, record.Gen, record.Seq): []byte("other entry"),
				ktDupKey(record.Account):                         []byte("original evidence"),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := &ktTestStorage{data: maps.Clone(tc.data), readError: func(key string, writing bool) error {
				if key == tc.key && writing {
					return io.ErrUnexpectedEOF
				}
				return nil
			}}
			svc := &Service{st: storage, ktKey: signingKey.Public().(ed25519.PublicKey)}
			err := svc.KTSync(ctx, tc.head, func(context.Context, uint64, int) ([][]byte, error) { return [][]byte{leaf}, nil })
			if !errors.Is(err, io.ErrUnexpectedEOF) || storage.updateCalls != 1 || storage.lastRead != tc.key {
				t.Fatalf("KTSync: error = %v, updates = %d, last read = %q", err, storage.updateCalls, storage.lastRead)
			}
			if !reflect.DeepEqual(storage.data, tc.data) {
				t.Fatal("failed synchronization changed stored data")
			}
		})
	}
}
