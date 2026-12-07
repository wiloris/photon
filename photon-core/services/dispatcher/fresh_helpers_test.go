package dispatcher

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/servertrust"
)

// Свежесть статуса в испытаниях диспетчера (ADR-135). У тестовой PKI — ключ свежести F и делегирование v1,
// подписанное R1 и R2; фальшивые серверы отдают делегирование и утверждение свежести о статусе, который
// отдают сами (bundleFor). Испытания, сервер которых статуса не отдаёт вовсе, получают свежесть freshen —
// прямым применением тех же документов к состоянию инстанса.

type freshPKI struct {
	F          *ecdsa.PrivateKey
	FK         servertrust.FreshKey
	Delegation []byte
}

func newFreshPKI(t *testing.T, p *tpki) *freshPKI {
	t.Helper()
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	now := time.Now()
	fk, err := servertrust.NewFreshKey(&k.PublicKey, now.Add(-24*time.Hour), now.Add(300*24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	d := servertrust.EncodeDelegation(servertrust.Delegation{Version: 1, IssuedAt: now.Add(-time.Hour), Keys: []servertrust.FreshKey{fk}})
	env, err := servertrust.SignEnvelope(servertrust.DelegationType, d, p.R1.key, p.R2.key)
	if err != nil {
		t.Fatal(err)
	}
	return &freshPKI{F: k, FK: fk, Delegation: env}
}

// fresh — ключ свежести тестовой PKI (создаётся при первом обращении).
func (p *tpki) fresh(t *testing.T) *freshPKI {
	if p.fp == nil {
		p.fp = newFreshPKI(t, p)
	}
	return p.fp
}

// freshnessFor — утверждение свежести о статусе status (конверт), выпущенное сейчас на ttl; nil — статус не
// разбирается (испытание негодных статусов: сервер «утверждает» только о годном).
func (p *tpki) freshnessFor(t *testing.T, status []byte, ttl time.Duration) []byte {
	t.Helper()
	v, h, err := servertrust.StatusOf(status)
	if err != nil {
		return nil
	}
	return p.freshnessRaw(t, v, h, p.dver(), time.Now().Add(-time.Second), ttl)
}

func (p *tpki) freshnessRaw(t *testing.T, version uint64, hash string, dver uint64, issued time.Time, ttl time.Duration) []byte {
	t.Helper()
	issued = issued.UTC().Truncate(time.Second)
	f := servertrust.EncodeFreshness(servertrust.Freshness{StatusVersion: version, StatusSHA256: hash, DelegationVersion: dver,
		IssuedAt: issued, ExpiresAt: issued.Add(ttl)})
	env, err := servertrust.SignEnvelope(servertrust.FreshnessType, f, p.fresh(t).F)
	if err != nil {
		t.Fatal(err)
	}
	return env
}

// freshen — статус v1 (если у инстанса статуса нет) и свежесть о текущем статусе — прямо в состояние инстанса.
func freshen(t *testing.T, d *Dispatcher, p *tpki) {
	t.Helper()
	freshenGuard(t, d.guard, p)
}

func freshenGuard(t *testing.T, g *trustGuard, p *tpki) {
	t.Helper()
	if g.state().Version == 0 {
		env := signedStatus(t, 1, time.Now().Add(-time.Hour), nil, p.R1, p.R2)
		if res, _ := g.applyStatus(env, time.Now().Add(-time.Hour)); res.Outcome != servertrust.Applied {
			t.Fatalf("freshen: статус: %v", res)
		}
	}
	st := g.state()
	issued := time.Now().Add(-time.Minute).Truncate(time.Second)
	g.mu.Lock()
	if g.fs.FreshEnv != nil && !issued.After(g.fs.Fresh.IssuedAt) {
		issued = g.fs.Fresh.IssuedAt.Add(time.Second) // утверждение обязано быть новее принятого
	}
	g.mu.Unlock()
	f := p.freshnessRaw(t, st.Version, servertrust.StatusHash(st.Payload), 1, issued, 2*24*time.Hour)
	if _, fres := g.applyFresh(p.fresh(t).Delegation, f); fres.Outcome != servertrust.Accepted {
		t.Fatalf("freshen: утверждение: %v", fres)
	}
}

// startTrustBridgeP, startTCPBridgeP — фальшивые серверы, отдающие свежесть тестовой PKI p.
func startTrustBridgeP(t *testing.T, p *tpki, cert tls.Certificate) (*trustBridge, string) {
	b, addr := startTrustBridge(t, cert)
	b.set(func(b *trustBridge) { b.p, b.t = p, t })
	return b, addr
}

func startTCPBridgeP(t *testing.T, p *tpki, cert tls.Certificate) *tcpBridge {
	b := startTCPBridge(t, cert)
	b.set(func(b *trustBridge) { b.p, b.t = p, t })
	return b
}

// dver — версия делегирования, которую отдают серверы.
func (p *tpki) dver() uint64 {
	if d, _ := p.freshDocs(); d != nil {
		if v, err := servertrust.DelegationVersionOf(d); err == nil {
			return v
		}
	}
	return 1
}
