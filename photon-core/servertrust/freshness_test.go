package servertrust

import (
	"crypto/ecdsa"
	"crypto/x509"
	"strings"
	"testing"
	"time"
)

// Свежесть статуса — docs/server-trust-freshness.md. Корни и ключи создаются здесь же: векторы ADR-133 не
// меняются, а документы свежести — отдельный формат.

type freshRig struct {
	t     *testing.T
	roots []*node
	v     *Verifier
	st    State // состояние со статусом версии 3
	now   time.Time
}

func newFreshRig(t *testing.T) *freshRig {
	r := &freshRig{t: t, now: t0.Add(10 * day)}
	for i := 0; i < 3; i++ {
		r.roots = append(r.roots, mk(t, spec{cn: "root", ca: true, pathLen: -1, nb: t0.Add(-365 * day), na: t0.Add(3650 * day)}, nil))
	}
	certs := []*node{}
	certs = append(certs, r.roots...)
	v, err := NewVerifier(nodeCerts(certs))
	if err != nil {
		t.Fatal(err)
	}
	r.v = v
	env := r.status(3)
	res, st := v.ApplyBaseline(State{}, env, r.now)
	if res.Outcome != Applied {
		t.Fatalf("базовый статус: %v", res)
	}
	r.st = st
	return r
}

func nodeCerts(ns []*node) (out []*x509.Certificate) {
	for _, n := range ns {
		out = append(out, n.cert)
	}
	return out
}

func (r *freshRig) rootKey(i int) *ecdsa.PrivateKey { return r.roots[i].key.(*ecdsa.PrivateKey) }

func (r *freshRig) status(version uint64) []byte {
	p := payloadJSON(version, r.now.Add(-day), nil, nil, nil)
	env, err := SignEnvelope(PayloadType, []byte(p), r.rootKey(0), r.rootKey(1))
	if err != nil {
		r.t.Fatal(err)
	}
	return env
}

func (r *freshRig) fkey(nb, na time.Time) (*ecdsa.PrivateKey, FreshKey) {
	k := newECKey(r.t)
	fk, err := NewFreshKey(&k.PublicKey, nb, na)
	if err != nil {
		r.t.Fatal(err)
	}
	return k, fk
}

func (r *freshRig) delegation(version uint64, keys []FreshKey, revoked []string, signers ...*ecdsa.PrivateKey) []byte {
	p := EncodeDelegation(Delegation{Version: version, IssuedAt: r.now.Add(-hour), Keys: keys, RevokedKeys: revoked})
	if len(signers) == 0 {
		signers = []*ecdsa.PrivateKey{r.rootKey(0), r.rootKey(2)}
	}
	env, err := SignEnvelope(DelegationType, p, signers...)
	if err != nil {
		r.t.Fatal(err)
	}
	return env
}

func (r *freshRig) freshness(k *ecdsa.PrivateKey, st State, dver uint64, issued time.Time, ttl time.Duration) []byte {
	p := EncodeFreshness(Freshness{StatusVersion: st.Version, StatusSHA256: StatusHash(st.Payload), DelegationVersion: dver,
		IssuedAt: issued, ExpiresAt: issued.Add(ttl)})
	env, err := SignEnvelope(FreshnessType, p, k)
	if err != nil {
		r.t.Fatal(err)
	}
	return env
}

func (r *freshRig) applyD(fs FreshState, env []byte, want Outcome) FreshState {
	r.t.Helper()
	res, out := r.v.ApplyDelegation(r.st, fs, env, r.now)
	if res.Outcome != want {
		r.t.Fatalf("делегирование: %s (%v), want %s", res.Outcome, res.Err, want)
	}
	return out
}

func (r *freshRig) applyF(fs FreshState, env []byte, want Outcome) FreshState {
	r.t.Helper()
	res, out := r.v.ApplyFreshness(r.st, fs, env, r.now)
	if res.Outcome != want {
		r.t.Fatalf("утверждение: %s (%v), want %s", res.Outcome, res.Err, want)
	}
	return out
}

func TestDelegation_Rules(t *testing.T) {
	r := newFreshRig(t)
	fk, f := r.fkey(r.now.Add(-day), r.now.Add(300*day))
	_ = fk
	d1 := r.delegation(1, []FreshKey{f}, nil)
	fs := r.applyD(FreshState{}, d1, Applied)
	if fs.DVersion != 1 {
		t.Fatalf("версия %d", fs.DVersion)
	}
	r.applyD(fs, d1, Replay)
	r.applyD(fs, r.delegation(1, nil, nil), Conflict)
	fs2 := r.applyD(fs, r.delegation(2, nil, []string{f.KeyID}), Applied)
	r.applyD(fs2, d1, Stale)
	if !fs2.Revoked[f.KeyID] {
		t.Fatal("revoked_keys не применён")
	}
	// Один корень, ключ F вместо корня, корень в distrusted — подписавших меньше двух.
	r.applyD(FreshState{}, r.delegation(1, []FreshKey{f}, nil, r.rootKey(1)), DelegationRejected5)
	r.applyD(FreshState{}, r.delegation(1, []FreshKey{f}, nil, r.rootKey(1), r.rootKey(1)), DelegationRejected5)
	r.applyD(FreshState{}, r.delegation(1, []FreshKey{f}, nil, fk, r.rootKey(1)), DelegationRejected5)
	dist := r.st.Clone()
	dist.Distrusted[KeyID(r.roots[0].cert)] = true
	if res, _ := r.v.ApplyDelegation(dist, FreshState{}, d1, r.now); res.Outcome != DelegationRejected5 {
		t.Fatalf("корень в distrusted подписал делегирование: %v", res)
	}
	// Тип конверта: статус как делегирование не проходит.
	r.applyD(FreshState{}, r.status(4), DelegationRejected1)
	// Дата из будущего.
	fut, _ := SignEnvelope(DelegationType, EncodeDelegation(Delegation{Version: 1, IssuedAt: r.now.Add(25 * hour)}), r.rootKey(0), r.rootKey(1))
	r.applyD(FreshState{}, fut, DelegationRejected3)
}

func TestDelegation_PayloadRejects(t *testing.T) {
	r := newFreshRig(t)
	_, f := r.fkey(r.now.Add(-day), r.now.Add(300*day))
	_, long := r.fkey(r.now, r.now.Add(401*day))
	_, back := r.fkey(r.now, r.now.Add(-time.Second))
	ok := string(EncodeDelegation(Delegation{Version: 1, IssuedAt: r.now, Keys: []FreshKey{f}}))
	many := []FreshKey{}
	for i := 0; i < MaxFreshKeys+1; i++ {
		_, k := r.fkey(r.now, r.now.Add(day))
		many = append(many, k)
	}
	other := f
	_, o2 := r.fkey(r.now, r.now.Add(day))
	other.SPKI = o2.SPKI
	cases := map[string]string{
		"неизвестное поле":    strings.Replace(ok, `"revoked_keys"`, `"x":1,"revoked_keys"`, 1),
		"нет keys":            strings.Replace(ok, `"keys":`, `"k":`, 1),
		"срок больше 400 сут": string(EncodeDelegation(Delegation{Version: 1, IssuedAt: r.now, Keys: []FreshKey{long}})),
		"срок назад":          string(EncodeDelegation(Delegation{Version: 1, IssuedAt: r.now, Keys: []FreshKey{back}})),
		"повтор ключа":        string(EncodeDelegation(Delegation{Version: 1, IssuedAt: r.now, Keys: []FreshKey{f, f}})),
		"ключ и в отзыве":     string(EncodeDelegation(Delegation{Version: 1, IssuedAt: r.now, Keys: []FreshKey{f}, RevokedKeys: []string{f.KeyID}})),
		"больше 4 ключей":     string(EncodeDelegation(Delegation{Version: 1, IssuedAt: r.now, Keys: many})),
		"key_id не от spki":   string(EncodeDelegation(Delegation{Version: 1, IssuedAt: r.now, Keys: []FreshKey{other}})),
		"version 0":           strings.Replace(ok, `"version":1`, `"version":0`, 1),
	}
	for name, p := range cases {
		env, _ := SignEnvelope(DelegationType, []byte(p), r.rootKey(0), r.rootKey(1))
		if res, _ := r.v.ApplyDelegation(r.st, FreshState{}, env, r.now); res.Outcome != DelegationRejected2 {
			t.Errorf("%s: %s (%v), want delegation:2", name, res.Outcome, res.Err)
		}
	}
	env, _ := SignEnvelope(DelegationType, []byte(ok), r.rootKey(0), r.rootKey(1))
	if res, _ := r.v.ApplyDelegation(r.st, FreshState{}, env, r.now); res.Outcome != Applied {
		t.Fatalf("исходный документ отвергнут: %v", res)
	}
}

func TestFreshness_Rules(t *testing.T) {
	r := newFreshRig(t)
	fk, f := r.fkey(r.now.Add(-day), r.now.Add(300*day))
	stranger, _ := r.fkey(r.now.Add(-day), r.now.Add(300*day))
	fs := r.applyD(FreshState{}, r.delegation(1, []FreshKey{f}, nil), Applied)

	// Нет делегирования — утверждение не к чему отнести.
	r.applyF(FreshState{}, r.freshness(fk, r.st, 1, r.now.Add(-hour), day), FreshnessRejected4)
	// Чужой ключ, корень вместо F.
	r.applyF(fs, r.freshness(stranger, r.st, 1, r.now.Add(-hour), day), FreshnessRejected5)
	r.applyF(fs, r.freshness(r.rootKey(0), r.st, 1, r.now.Add(-hour), day), FreshnessRejected5)
	// Не тот статус: версия и содержимое.
	other := r.st.Clone()
	other.Version = 2
	r.applyF(fs, r.freshness(fk, other, 1, r.now.Add(-hour), day), FreshnessRejected6)
	other = r.st.Clone()
	other.Payload = append(other.Payload, ' ')
	r.applyF(fs, r.freshness(fk, other, 1, r.now.Add(-hour), day), FreshnessRejected6)
	// Срок больше 15 сут, дата из будущего.
	r.applyF(fs, r.freshness(fk, r.st, 1, r.now.Add(-hour), MaxAge+time.Second), FreshnessRejected2)
	r.applyF(fs, r.freshness(fk, r.st, 1, r.now.Add(25*hour), day), FreshnessRejected3)
	// Тип конверта.
	r.applyF(fs, r.delegation(1, []FreshKey{f}, nil), FreshnessRejected1)

	ok := r.applyF(fs, r.freshness(fk, r.st, 1, r.now.Add(-hour), 2*day), Accepted)
	if err := Fresh(r.st, ok, r.now); err != nil {
		t.Fatalf("свежо сразу после принятия: %v", err)
	}
	// Не новее принятого — stale, состояние прежнее.
	r.applyF(ok, r.freshness(fk, r.st, 1, r.now.Add(-2*hour), 2*day), Stale)
	if err := Fresh(r.st, ok, r.now.Add(2*day)); err == nil {
		t.Fatal("свежо после expires_at")
	}
}

// 15 суток — предел возраста при любом expires_at и ключе: утверждение, выпущенное давно, не свежо.
func TestFreshness_MaxAgeAndKeyExpiry(t *testing.T) {
	r := newFreshRig(t)
	fk, f := r.fkey(r.now.Add(-30*day), r.now.Add(5*day))
	fs := r.applyD(FreshState{}, r.delegation(1, []FreshKey{f}, nil), Applied)
	ok := r.applyF(fs, r.freshness(fk, r.st, 1, r.now.Add(-hour), MaxAge), Accepted)
	if err := Fresh(r.st, ok, r.now.Add(4*day)); err != nil {
		t.Fatalf("до срока ключа: %v", err)
	}
	if err := Fresh(r.st, ok, r.now.Add(5*day+time.Second)); err == nil {
		t.Fatal("свежо после not_after ключа F")
	}
	// Утверждение от ключа, который в момент T уже истёк, не принимается.
	late := *r
	late.now = r.now.Add(6 * day)
	if res, _ := r.v.ApplyFreshness(r.st, fs, r.freshness(fk, r.st, 1, r.now.Add(4*day), day), late.now); res.Outcome != FreshnessRejected5 {
		t.Fatalf("ключ истёк к T: %v", res)
	}
	// Часы назад не продлевают: T = max(C, t_floor).
	floor := r.st.Clone()
	floor.TFloor = r.now.Add(20 * day)
	if err := Fresh(floor, ok, r.now); err == nil {
		t.Fatal("t_floor не учтён: свежо при T за пределом")
	}
}

// Свежесть теряется, как только статус продвинулся, сменилось делегирование или ключ выпал.
func TestFreshness_LostOnStateChange(t *testing.T) {
	r := newFreshRig(t)
	f1k, f1 := r.fkey(r.now.Add(-day), r.now.Add(300*day))
	f2k, f2 := r.fkey(r.now.Add(-day), r.now.Add(300*day))
	fs := r.applyD(FreshState{}, r.delegation(1, []FreshKey{f1}, nil), Applied)
	fs = r.applyF(fs, r.freshness(f1k, r.st, 1, r.now.Add(-hour), 2*day), Accepted)

	res, st4 := r.v.ApplyStatus(r.st, r.status(4), r.now, r.now)
	if res.Outcome != Applied {
		t.Fatal(res)
	}
	if err := Fresh(st4, fs, r.now); err == nil {
		t.Fatal("свежо для статуса, о котором утверждения нет")
	}

	// Ротация: v2 {F1, F2} — утверждение v1 больше не годится, F2 подписывает для v2.
	fs2 := r.applyD(fs, r.delegation(2, []FreshKey{f1, f2}, nil), Applied)
	if err := Fresh(r.st, fs2, r.now); err == nil {
		t.Fatal("утверждение прежнего делегирования свежо")
	}
	r.applyF(fs2, r.freshness(f1k, r.st, 1, r.now.Add(-30*time.Minute), 2*day), FreshnessRejected4)
	fs2 = r.applyF(fs2, r.freshness(f2k, r.st, 2, r.now.Add(-30*time.Minute), 2*day), Accepted)
	if err := Fresh(r.st, fs2, r.now); err != nil {
		t.Fatalf("после ротации: %v", err)
	}

	// Отзыв F2 (компрометация): v3 {F1}, F2 в revoked — новые утверждения F2 не принимаются даже с v3.
	fs3 := r.applyD(fs2, r.delegation(3, []FreshKey{f1}, []string{f2.KeyID}), Applied)
	r.applyF(fs3, r.freshness(f2k, r.st, 3, r.now.Add(-10*time.Minute), 2*day), FreshnessRejected5)
	// Отозванный ключ не возвращается и старым делегированием.
	r.applyD(fs3, r.delegation(2, []FreshKey{f1, f2}, nil), Stale)
	if !fs3.Revoked[f2.KeyID] {
		t.Fatal("отзыв F2 потерян")
	}
	// Приостановка: пустой набор ключей.
	fs4 := r.applyD(fs3, r.delegation(4, nil, nil), Applied)
	r.applyF(fs4, r.freshness(f1k, r.st, 4, r.now.Add(-5*time.Minute), 2*day), FreshnessRejected5)
}

// Отзыв только растёт: ключ, отозванный прежним делегированием, не возвращается новым — ни для новых
// утверждений, ни для уже принятого.
func TestFreshness_RevokedKeyCannotReturn(t *testing.T) {
	r := newFreshRig(t)
	f1k, f1 := r.fkey(r.now.Add(-day), r.now.Add(300*day))
	_, f2 := r.fkey(r.now.Add(-day), r.now.Add(300*day))
	fs := r.applyD(FreshState{}, r.delegation(1, []FreshKey{f1}, nil), Applied)
	fs = r.applyD(fs, r.delegation(2, []FreshKey{f2}, []string{f1.KeyID}), Applied)
	fs = r.applyD(fs, r.delegation(3, []FreshKey{f1, f2}, nil), Applied)
	r.applyF(fs, r.freshness(f1k, r.st, 3, r.now.Add(-hour), day), FreshnessRejected5)

	// Принятое утверждение теряет силу, если его ключ отозван позже (вне keys новой версии оно и так не
	// годится; здесь — отзыв без смены версии в утверждении невозможен, проверяем FreshUntil напрямую).
	g := r.applyD(FreshState{}, r.delegation(1, []FreshKey{f1}, nil), Applied)
	g = r.applyF(g, r.freshness(f1k, r.st, 1, r.now.Add(-hour), day), Accepted)
	g.Revoked[f1.KeyID] = true
	if err := Fresh(r.st, g, r.now); err == nil {
		t.Fatal("утверждение отозванного ключа свежо")
	}
}
