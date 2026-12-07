package e2eeclient

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	bboltadapter "github.com/wiloris/photon/photon-core/adapters/bbolt"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	bolt "go.etcd.io/bbolt"
)

type replayPages []string

func (p *replayPages) Call(_ context.Context, action int32, _ []byte) (bool, string, json.RawMessage, error) {
	if action != actSync || len(*p) == 0 {
		return false, "", nil, errors.New("unexpected feed request")
	}
	data := (*p)[0]
	*p = (*p)[1:]
	return true, "", json.RawMessage(data), nil
}

func TestFeedReplayDoesNotReplaceSameOrigin(t *testing.T) {
	const first = `{"delivery_mode":"legacy_verified","items":[{"kind":"message","mls_type":"application","mls_seq":3,"mls":"YQ=="}],"next_cursor":"p1"}`
	t.Run("changed payload", func(t *testing.T) {
		pages := replayPages{first, `{"delivery_mode":"legacy_verified","items":[{"kind":"message","mls_type":"application","mls_seq":3,"mls":"Yg=="}],"next_cursor":"p2","at_end":true}`}
		c := Client{call: &pages}
		items, cursor, _, err := c.feedFrom(context.Background(), "conv", nil)
		if !errors.Is(err, e2ee.ErrEventConflict) || len(items) != 0 || cursor != "" {
			t.Fatalf("changed payload escaped to apply: %v %q %v", items, cursor, err)
		}
	})
	t.Run("tombstone dominates an older page", func(t *testing.T) {
		pages := replayPages{
			`{"delivery_mode":"legacy_verified","items":[{"kind":"message","mls_type":"application","mls_seq":3,"deleted":true}],"next_cursor":"p1"}`,
			`{"delivery_mode":"legacy_verified","items":[{"kind":"message","mls_type":"application","mls_seq":3,"mls":"YQ=="}],"next_cursor":"p2","at_end":true}`,
		}
		c := Client{call: &pages}
		items, cursor, _, err := c.feedFrom(context.Background(), "conv", nil)
		if err != nil || len(items) != 1 || !items[0].Deleted || cursor != "p2" {
			t.Fatalf("tombstone was lost: %v %q %v", items, cursor, err)
		}
	})
	t.Run("cursor cycle", func(t *testing.T) {
		pages := replayPages{first, first}
		c := Client{call: &pages}
		if items, cursor, _, err := c.feedFrom(context.Background(), "conv", nil); err == nil || len(items) != 0 || cursor != "" {
			t.Fatalf("cursor cycle advanced the feed: %v %q %v", items, cursor, err)
		}
	})
}

// Тот же код, что devices.Code сервера (photon/devices): значение из его вычисления для pending_id "p-1" и ключа из
// 32 байт 0x01 — сверено с сервером (TestEnrollmentCodeMatchesServer в photon/e2emls).
func TestEnrollmentCodeDeterministic(t *testing.T) {
	k := make([]byte, 32)
	for i := range k {
		k[i] = 1
	}
	a, b := EnrollmentCode("p-1", k), EnrollmentCode("p-1", k)
	if a != b || len(a) != 6 || EnrollmentCode("p-2", k) == a {
		t.Fatalf("%s %s", a, b)
	}
}

func TestFeedContinuationAndRetry(t *testing.T) {
	const empty = `{"delivery_mode":"legacy_verified","items":[],"next_cursor":"one","at_end":false}`
	const more = `{"delivery_mode":"legacy_verified","items":[],"next_cursor":"two","at_end":false}`
	const item = `{"delivery_mode":"legacy_verified","items":[{"kind":"message","mls_seq":1}],"next_cursor":"three","at_end":true}`
	for _, tc := range []struct {
		name  string
		pages replayPages
		end   string
		count int
		fail  bool
	}{
		{"empty first page", replayPages{empty, item}, "three", 1, false},
		{"several empty pages", replayPages{empty, more, item}, "three", 1, false},
		{"confirmed empty feed", replayPages{`{"delivery_mode":"legacy_verified","items":[],"at_end":true}`}, "", 0, false},
		{"missing continuation", replayPages{`{"delivery_mode":"legacy_verified","items":[],"at_end":false}`}, "", 0, true},
		{"repeated empty page", replayPages{empty, empty}, "", 0, true},
		{"transport failure before next page", replayPages{empty}, "", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			client := Client{call: &tc.pages}
			items, cursor, _, err := client.feedFrom(ctx, "c", nil)
			if (err != nil) != tc.fail || len(items) != tc.count || cursor != tc.end {
				t.Fatalf("items=%d cursor=%q err=%v", len(items), cursor, err)
			}
			if tc.fail {
				// No partial cursor survived. A newly opened reader starts
				// at the original position and can finish the same pagination.
				retry := replayPages{empty, more, item}
				client = Client{call: &retry}
				items, cursor, _, err = client.feedFrom(ctx, "c", nil)
				if err != nil || len(items) != 1 || cursor != "three" {
					t.Fatalf("items=%d cursor=%q err=%v", len(items), cursor, err)
				}
			}
		})
	}
}

func TestFeedRejectsDeliveryCapabilityMismatch(t *testing.T) {
	for _, tc := range []struct {
		name, realm, response string
	}{
		{"historical response on cold store", "", `{"items":[{"kind":"message","mls_seq":1,"mls":"YWJj"}],"at_end":true}`},
		{"missing negotiation", "local", `{"at_end":true}`},
		{"explicit legacy after pin", "local", `{"delivery_mode":"legacy_verified","at_end":true}`},
		{"different realm", "local", `{"delivery_version":2,"delivery_realm":"other","at_end":true}`},
		{"different version", "local", `{"delivery_version":3,"delivery_realm":"local","at_end":true}`},
		{"protected origin without negotiation", "", `{"items":[{"kind":"message","durable_delivery":true,"mls_seq":1}],"at_end":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pages := replayPages{tc.response}
			c := Client{call: &pages, durableRealm: tc.realm}
			items, cursor, _, err := c.feedFrom(context.Background(), "conv", nil)
			if !errors.Is(err, e2ee.ErrDeliveryCapability) || len(items) != 0 || cursor != "" {
				t.Fatalf("unsafe feed returned: %v %q %v", items, cursor, err)
			}
		})
	}
}

type deliveryTestCaller func(int32, []byte) (bool, string, json.RawMessage, error)

func (f deliveryTestCaller) Call(_ context.Context, action int32, data []byte) (bool, string, json.RawMessage, error) {
	return f(action, data)
}

type unopenedDeliveryEngine struct{ e2ee.Engine }

func TestPendingSendNegotiatesAfterWriterActivation(t *testing.T) {
	ctx := context.Background()
	st, err := bboltadapter.New(filepath.Join(t.TempDir(), "e2ee.db"), []bboltadapter.Migration{{Version: 1, Up: func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(e2ee.Namespace))
		return err
	}}})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close(ctx)
	if err := st.Migrate(ctx, 1); err != nil {
		t.Fatal(err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	crypto := aesgcm.New()
	key, err := crypto.GenerateKey(ctx)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := e2ee.New(ctx, e2ee.Config{Storage: st, Crypto: crypto, Key: key, Engine: unopenedDeliveryEngine{},
		Device: &e2ee.Device{Account: "p", ID: "d", PublicKey: pub, Sign: func(_ context.Context, message []byte) ([]byte, error) {
			return ed25519.Sign(priv, message), nil
		}}})
	if err != nil {
		t.Fatal(err)
	}
	var actions []int32
	var prior map[string]json.RawMessage
	c, err := New(svc, deliveryTestCaller(func(action int32, data []byte) (bool, string, json.RawMessage, error) {
		actions = append(actions, action)
		if action == actSync {
			if prior == nil {
				return true, "", json.RawMessage(`{"delivery_mode":"legacy_verified"}`), nil
			}
			return true, "", json.RawMessage(`{"delivery_version":2,"delivery_realm":"local"}`), nil
		}
		var req map[string]json.RawMessage
		if err := json.Unmarshal(data, &req); err != nil {
			t.Fatal(err)
		}
		if prior == nil {
			if _, pinned := req["delivery_realm"]; pinned {
				t.Fatal("sent a realm before negotiation")
			}
			prior = req
			return false, "delivery_capability_required", nil, nil
		}
		if string(req["delivery_realm"]) != `"local"` || svc.DeliveryRealm() != "local" {
			t.Fatal("retry without the persisted realm")
		}
		delete(req, "delivery_realm")
		if !reflect.DeepEqual(prior, req) {
			t.Fatal("retry changed send intent")
		}
		return true, "", nil, nil
	}), "p", "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.sendOrdinary(ctx, "g", e2ee.PendingSend{Key: "existing", Ciphertext: []byte("ciphertext")}, nil); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(actions, []int32{actSync, actSend, actSync, actSend}) {
		t.Fatalf("unexpected negotiation: %v", actions)
	}
}
