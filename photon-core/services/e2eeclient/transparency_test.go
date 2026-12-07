package e2eeclient

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	"github.com/wiloris/photon/photon-core/services/e2ee/kt"
)

type trustTestStorage struct {
	ports.Storage
	values    map[string][]byte
	readError func(key string) error
}

type trustTestTx struct {
	ports.WriteTx
	storage *trustTestStorage
	read    bool
}

func (s *trustTestStorage) View(_ context.Context, fn func(ports.ReadTx) error) error {
	return fn(&trustTestTx{storage: s, read: true})
}

func (s *trustTestStorage) Update(_ context.Context, fn func(ports.WriteTx) error) error {
	return fn(&trustTestTx{storage: s})
}

func (tx *trustTestTx) Get(_ string, key []byte) ([]byte, error) {
	if tx.read && tx.storage.readError != nil {
		if err := tx.storage.readError(string(key)); err != nil {
			return nil, err
		}
	}
	value, found := tx.storage.values[string(key)]
	if !found {
		return nil, ports.ErrNotFound
	}
	return value, nil
}

func (tx *trustTestTx) Put(_ string, key, value []byte) error {
	tx.storage.values[string(key)] = value
	return nil
}

func (tx *trustTestTx) ForEachPrefix(string, []byte, func([]byte, []byte) error) error {
	// Only used for the fresh E2EE state before the fixture writes any keys.
	return nil
}

type trustTestEngine struct{ e2ee.Engine }

type trustTestCaller func(action int32) (json.RawMessage, error)

func (call trustTestCaller) Call(_ context.Context, action int32, _ []byte) (bool, string, json.RawMessage, error) {
	response, err := call(action)
	return err == nil, "", response, err
}

func TestClientTrustKTMarkerRead(t *testing.T) {
	ctx := context.Background()
	signingKey := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	publicKey := signingKey.Public().(ed25519.PublicKey)
	entry, err := devlog.Sign(devlog.Genesis("peer", 1, "device", publicKey), func(b []byte) ([]byte, error) {
		return ed25519.Sign(signingKey, b), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	leaf := kt.LeafOf(entry).Marshal()
	head := kt.Sign(signingKey, 1, kt.LeafHash(leaf))
	headJSON, err := json.Marshal(head)
	if err != nil {
		t.Fatal(err)
	}
	journalJSON, err := json.Marshal(map[string][]json.RawMessage{"entries": {entry.Marshal()}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		marker     bool
		network    bool
		faultKey   string
		failReadAt int
	}{
		{name: "absent"},
		{name: "present", marker: true},
		{name: "network error uses existing local proof", network: true},
		{name: "transient sync read error", failReadAt: 1},
		{name: "pending heads read error", faultKey: "kt/g", failReadAt: 1},
		{name: "transient unproven read error", failReadAt: 2},
		{name: "trust read error", failReadAt: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := &trustTestStorage{values: map[string][]byte{}}
			svc, err := e2ee.New(ctx, e2ee.Config{
				Storage: storage, Crypto: aesgcm.New(), Key: make([]byte, 32), Engine: trustTestEngine{}, KTKey: publicKey,
			})
			if err != nil {
				t.Fatal(err)
			}
			// A valid proof is already stored. A repeated read would be able to
			// report Trusted if the first, transient failure was discarded.
			if err := svc.KTSync(ctx, head, func(context.Context, uint64, int) ([][]byte, error) {
				return [][]byte{leaf}, nil
			}); err != nil {
				t.Fatal(err)
			}
			if tc.marker {
				storage.values["kt/x"] = []byte("present")
			}
			reads := 0
			faultKey := tc.faultKey
			if faultKey == "" {
				faultKey = "kt/x"
			}
			storage.readError = func(key string) error {
				if key != faultKey {
					return nil
				}
				reads++
				if reads == tc.failReadAt {
					return fmt.Errorf("injected local read failure: %w", io.ErrUnexpectedEOF)
				}
				return nil
			}
			client, err := New(svc, trustTestCaller(func(action int32) (json.RawMessage, error) {
				switch action {
				case actDevlogGet:
					return journalJSON, nil
				case actKTHead:
					if tc.network {
						return nil, io.ErrUnexpectedEOF // same cause as a local failure
					}
					return headJSON, nil
				default:
					t.Fatalf("unexpected action %d", action)
					return nil, nil
				}
			}), "local", "device")
			if err != nil {
				t.Fatal(err)
			}
			trust, err := client.Trust(ctx, "peer")
			if tc.failReadAt > 0 {
				if !errors.Is(err, io.ErrUnexpectedEOF) || trust != (e2ee.AccountTrust{}) || reads != tc.failReadAt {
					t.Fatalf("Trust = %+v, %v, read count for %q = %d", trust, err, faultKey, reads)
				}
			} else if err != nil || trust.Conflict != tc.marker || trust.Trusted == tc.marker {
				t.Fatalf("Trust = %+v, %v, conflict expected = %t", trust, err, tc.marker)
			}
		})
	}
}
