package e2ee

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"reflect"
	"testing"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	"github.com/wiloris/photon/photon-core/services/e2ee/kt"
)

func channelFixture(t *testing.T) (*Service, ChannelAttestation) {
	t.Helper()
	ctx := context.Background()
	s, _ := newTestService(t, &writingEngine{})
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	s.dev = &Device{Account: "alice", ID: "device", PublicKey: pub, Sign: func(_ context.Context, b []byte) ([]byte, error) { return ed25519.Sign(priv, b), nil }}
	kp, ks, _ := ed25519.GenerateKey(rand.Reader)
	s.ktKey = kp
	s.channelTrustDomain = "test-servertrust-domain"
	e, err := s.NewJournal(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.IngestJournal(ctx, []devlog.Entry{e}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CreateChannelAttestation(ctx, "request"); err == nil {
		t.Fatal("accepted journal without KT inclusion")
	}
	leaf := kt.LeafOf(e).Marshal()
	head := kt.Sign(ks, 1, kt.LeafHash(leaf))
	if err = s.KTSync(ctx, head, func(context.Context, uint64, int) ([][]byte, error) { return [][]byte{leaf}, nil }); err != nil {
		t.Fatal(err)
	}
	a, err := s.CreateChannelAttestation(ctx, "request")
	if err != nil {
		t.Fatal(err)
	}
	return s, a
}
func TestChannelAttestationVerifiedJournalAndIdempotence(t *testing.T) {
	s, a := channelFixture(t)
	ctx := context.Background()
	if err := s.VerifyChannelAttestation(ctx, a.Conversation, a); err != nil {
		t.Fatal(err)
	}
	// A verifier with no signing device can check the persisted public journal:
	// neither the author's private key nor its online presence is required.
	reader := &Service{st: s.st, ktKey: s.ktKey, channelTrustDomain: s.channelTrustDomain}
	if err := reader.VerifyChannelAttestation(ctx, a.Conversation, a); err != nil {
		t.Fatal("reader without signing device:", err)
	}
	// The persisted result, not a newly signed packet, is returned after recreation
	// of the service wrapper. No in-memory certificate cache is involved.
	next := &Service{st: s.st, crypto: s.crypto, key: s.key, engine: s.engine, dev: s.dev, ktKey: s.ktKey, channelTrustDomain: s.channelTrustDomain}
	b, err := next.CreateChannelAttestation(ctx, "request")
	if err != nil || !reflect.DeepEqual(a, b) {
		t.Fatalf("repeat: %v", err)
	}
	for _, change := range []func(*ChannelAttestation){
		func(x *ChannelAttestation) { x.Server += "x" }, func(x *ChannelAttestation) { x.Creator = "bob" },
		func(x *ChannelAttestation) { x.Conversation += "x" }, func(x *ChannelAttestation) { x.Request += "x" },
		func(x *ChannelAttestation) { x.Device = "other" }, func(x *ChannelAttestation) { x.Kind = "group" },
		func(x *ChannelAttestation) { x.Generation++ }, func(x *ChannelAttestation) { x.Purpose = "legacy_confirmation" },
		func(x *ChannelAttestation) { x.Version++ }, func(x *ChannelAttestation) { x.Signature = []byte("fake") },
		func(x *ChannelAttestation) { x.Head = make([]byte, 32) },
	} {
		b := a
		change(&b)
		if err = s.VerifyChannelAttestation(ctx, a.Conversation, b); err == nil {
			t.Fatal("tamper accepted")
		}
	}
	if err = s.VerifyChannelAttestation(ctx, "another", a); err == nil {
		t.Fatal("wrong target accepted")
	}
	s.ktKey = nil
	if err = s.VerifyChannelAttestation(ctx, a.Conversation, a); err == nil {
		t.Fatal("KT disabled accepted")
	}
}
func TestChannelAttestationRejectsRevocationAndLocalMLS(t *testing.T) {
	for _, mode := range []string{"revoked", "conflict", "mls", "kt-fork"} {
		t.Run(mode, func(t *testing.T) {
			s, a := channelFixture(t)
			ctx := context.Background()
			err := s.st.Update(ctx, func(tx ports.WriteTx) error {
				switch mode {
				case "mls":
					return writeConv(tx, a.Conversation, ConvState{})
				case "kt-fork":
					return tx.Put(Namespace, []byte(ktEvidKey), []byte("evidence"))
				default:
					g, _, e := readGlobal(tx, a.Creator)
					if e != nil {
						return e
					}
					if mode == "revoked" {
						d := g.State.Devices[a.Device]
						d.Active = false
						g.State.Devices[a.Device] = d
					} else {
						g.PinnedGen++
						s.dev = nil
					}
					return putJSON(tx, globalPrefix+a.Creator, g)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			if err = s.VerifyChannelAttestation(ctx, a.Conversation, a); err == nil {
				t.Fatal("unsafe evidence accepted")
			}
		})
	}
}

func TestChannelAttestationRequiresSameTrustDomain(t *testing.T) {
	s, a := channelFixture(t)
	for _, domain := range []string{"", "another-domain"} {
		s.channelTrustDomain = domain
		if err := s.VerifyChannelAttestation(context.Background(), a.Conversation, a); err == nil {
			t.Fatal("cross-domain accepted")
		}
		if _, err := s.CreateChannelAttestation(context.Background(), "another-request"); domain == "" && err == nil {
			t.Fatal("missing domain signed")
		}
	}
}
