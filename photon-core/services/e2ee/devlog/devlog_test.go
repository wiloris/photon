package devlog

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"testing"
)

type dev struct {
	id   string
	priv ed25519.PrivateKey
	pub  ed25519.PublicKey
}

func newDev(id string) dev {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	return dev{id: id, priv: priv, pub: pub}
}

func (d dev) sign(e Entry) Entry {
	e, _ = Sign(e, func(b []byte) ([]byte, error) { return ed25519.Sign(d.priv, b), nil })
	return e
}

func mlsKey(t *testing.T) []byte {
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	der, err := x509.MarshalPKIXPublicKey(&k.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func must(t *testing.T, s State, e Entry) State {
	t.Helper()
	n, _, err := s.Apply(e)
	if err != nil {
		t.Fatalf("%s %s: %v", e.Op, e.Device, err)
	}
	return n
}

// chain — genesis d1, add d2, mls d1, mls d2.
func chain(t *testing.T) (State, dev, dev, []Entry) {
	d1, d2 := newDev("d1"), newDev("d2")
	var es []Entry
	var s State
	g := d1.sign(Genesis("alice", 1, "d1", d1.pub))
	s = must(t, s, g)
	es = append(es, g)
	add := s.Next(OpAdd, "d2", "d1")
	add.Key = d2.pub
	add = d1.sign(add)
	s = must(t, s, add)
	es = append(es, add)
	for _, d := range []dev{d1, d2} {
		m := s.Next(OpMLS, d.id, d.id)
		m.MLS = mlsKey(t)
		m = d.sign(m)
		s = must(t, s, m)
		es = append(es, m)
	}
	return s, d1, d2, es
}

func TestChainAndReplay(t *testing.T) {
	s, _, _, es := chain(t)
	if s.Seq != 3 || len(s.Log) != 4 {
		t.Fatalf("seq %d log %d", s.Seq, len(s.Log))
	}
	for _, id := range []string{"d1", "d2"} {
		if d, ok := s.Active(id); !ok || len(d.MLS) == 0 {
			t.Fatalf("%s: %+v", id, d)
		}
	}
	// Повтор любой записи — ErrDuplicate, состояние то же.
	for _, e := range es {
		if n, _, err := s.Apply(e); !errors.Is(err, ErrDuplicate) || n.Seq != s.Seq {
			t.Fatalf("повтор %s: %v", e.Op, err)
		}
	}
	// Свёртка той же цепочки с нуля даёт тот же хеш.
	var r State
	for _, e := range es {
		r = must(t, r, e)
	}
	if string(r.Digest()) != string(s.Digest()) {
		t.Fatal("свёртка недетерминирована")
	}
	// Проводное представление.
	for _, e := range es {
		back, err := Unmarshal(e.Marshal())
		if err != nil || string(back.Hash()) != string(e.Hash()) {
			t.Fatalf("Marshal/Unmarshal: %v", err)
		}
	}
}

func TestTamperingIsRejected(t *testing.T) {
	s, d1, d2, _ := chain(t)
	evil := newDev("evil")
	next := func() Entry { e := s.Next(OpAdd, "d3", "d1"); e.Key = newDev("d3").pub; return e }
	cases := map[string]Entry{
		"подпись не того ключа":                      evil.sign(next()),
		"подпись чужим устройством под своим именем": func() Entry { e := next(); e.Signer = "d2"; return d1.sign(e) }(),
		"неизвестный подписант":                      func() Entry { e := next(); e.Signer = "evil"; return evil.sign(e) }(),
		"пропуск seq":      func() Entry { e := next(); e.Seq++; return d1.sign(e) }(),
		"чужой prev":       func() Entry { e := next(); e.Prev = make([]byte, 32); return d1.sign(e) }(),
		"другое поколение": func() Entry { e := next(); e.Gen = 2; return d1.sign(e) }(),
		"чужой аккаунт":    func() Entry { e := next(); e.Account = "bob"; return d1.sign(e) }(),
		"изменено после подписи": func() Entry {
			e := d1.sign(next())
			e.Key = newDev("x").pub
			return e
		}(),
		"ключ MLS привязан чужим устройством": func() Entry { e := s.Next(OpMLS, "d2", "d1"); e.MLS = mlsKey(t); return d1.sign(e) }(),
		"ключ MLS не P-256":             func() Entry { e := s.Next(OpMLS, "d1", "d1"); e.MLS = []byte("x"); return d1.sign(e) }(),
		"повторный id устройства":       func() Entry { e := s.Next(OpAdd, "d2", "d1"); e.Key = newDev("y").pub; return d1.sign(e) }(),
		"ключ уже у другого устройства": func() Entry { e := s.Next(OpAdd, "d4", "d1"); e.Key = d2.pub; return d1.sign(e) }(),
		"отзыв неизвестного":            d1.sign(s.Next(OpRevoke, "nobody", "d1")),
	}
	for name, e := range cases {
		if n, _, err := s.Apply(e); err == nil || n.Seq != s.Seq {
			t.Errorf("%s: принято (%v)", name, err)
		}
	}
}

func TestRevokeAndRevokedDevice(t *testing.T) {
	s, d1, d2, _ := chain(t)
	s = must(t, s, d1.sign(s.Next(OpRevoke, "d2", "d1")))
	if _, ok := s.Active("d2"); ok {
		t.Fatal("отозванное действует")
	}
	// Отозванное больше ничего не подписывает.
	e := s.Next(OpAdd, "d9", "d2")
	e.Key = newDev("d9").pub
	if _, _, err := s.Apply(d2.sign(e)); !errors.Is(err, ErrSigner) {
		t.Fatalf("запись отозванного: %v", err)
	}
	if _, _, err := s.Apply(d2.sign(s.Next(OpRevoke, "d1", "d2"))); !errors.Is(err, ErrSigner) {
		t.Fatalf("отзыв отозванным: %v", err)
	}
	// Последнее действующее не отзывается.
	if _, _, err := s.Apply(d1.sign(s.Next(OpRevoke, "d1", "d1"))); !errors.Is(err, ErrLastDevice) {
		t.Fatalf("отзыв последнего: %v", err)
	}
	// Отозванный id не возвращается.
	re := s.Next(OpAdd, "d2", "d1")
	re.Key = newDev("d2b").pub
	if _, _, err := s.Apply(d1.sign(re)); !errors.Is(err, ErrDevice) {
		t.Fatalf("повторное добавление отозванного id: %v", err)
	}
}

// Раздвоение: две разные записи с верной подписью на одном месте — ErrConflict, а не «повтор» и не «пропуск».
func TestForkIsEvidence(t *testing.T) {
	s, d1, d2, _ := chain(t)
	base := s
	a := base.Next(OpRevoke, "d2", "d1")
	b := base.Next(OpRevoke, "d1", "d2")
	ea, eb := d1.sign(a), d2.sign(b)
	s = must(t, s, ea)
	if _, _, err := s.Apply(eb); !errors.Is(err, ErrConflict) {
		t.Fatalf("раздвоение: %v", err)
	}
	// Мусор на занятом месте — не доказательство.
	junk := base.Next(OpRevoke, "d1", "d2")
	junk.Sig = make([]byte, 64)
	if _, _, err := s.Apply(junk); errors.Is(err, ErrConflict) {
		t.Fatal("неподписанное принято за раздвоение")
	}
	// Другой genesis того же поколения — раздвоение.
	g2 := d2.sign(Genesis("alice", 1, "d2", d2.pub))
	if _, _, err := s.Apply(g2); !errors.Is(err, ErrConflict) {
		t.Fatalf("второй genesis поколения: %v", err)
	}
}

// Откат и сброс: старое поколение не принимается; новое — принимается, отмечено как сброс, прежние устройства
// не действуют.
func TestResetAndRollback(t *testing.T) {
	s, d1, _, es := chain(t)
	r := newDev("r1")
	g2 := r.sign(Genesis("alice", 2, "r1", r.pub))
	n, res, err := s.Apply(g2)
	if err != nil || !res.Reset || n.Gen != 2 {
		t.Fatalf("сброс: %v %+v", err, res)
	}
	if _, ok := n.Active("d1"); ok {
		t.Fatal("устройство прежнего поколения действует после сброса")
	}
	if n.SafetyCode() == s.SafetyCode() {
		t.Fatal("код безопасности не изменился при сбросе")
	}
	for _, e := range es {
		if _, _, err := n.Apply(e); !errors.Is(err, ErrStale) {
			t.Fatalf("откат на прежнее поколение (%s): %v", e.Op, err)
		}
	}
	old := d1.sign(Genesis("alice", 1, "d1", d1.pub))
	if _, _, err := n.Apply(old); !errors.Is(err, ErrStale) {
		t.Fatalf("откат genesis: %v", err)
	}
}

// ADR-149 §2: новое поколение связано, только если его genesis подписан ключом восстановления предыдущего
// поколения и ссылается на его genesis. Всё остальное — новое поколение без связи (решают клиенты).
func TestRecoveryLink(t *testing.T) {
	d1 := newDev("d1")
	arkPub, arkPriv, _ := ed25519.GenerateKey(rand.Reader)
	var s State
	g1 := d1.sign(GenesisWithRecovery("alice", 1, "d1", d1.pub, arkPub, nil))
	s = must(t, s, g1)
	if string(s.Recovery) != string(arkPub) {
		t.Fatal("ключ восстановления поколения не сохранён")
	}
	r := newDev("r1")
	newGen := func(link []byte, sign ed25519.PrivateKey) Entry {
		e := r.sign(GenesisWithRecovery("alice", 2, "r1", r.pub, arkPub, link))
		if sign != nil {
			e.LinkSig = ed25519.Sign(sign, e.LinkInput())
		}
		return e
	}
	_, otherARK, _ := ed25519.GenerateKey(rand.Reader)
	for name, c := range map[string]struct {
		e      Entry
		linked bool
	}{
		"связано ключом восстановления": {newGen(s.Genesis, arkPriv), true},
		"без связи (ключ утрачен)":      {newGen(nil, nil), false},
		"чужой ключ восстановления":     {newGen(s.Genesis, otherARK), false},
		"ссылка не на прежний genesis":  {newGen(make([]byte, 32), arkPriv), false},
	} {
		_, res, err := s.Apply(c.e)
		if err != nil || !res.Reset || res.Linked != c.linked {
			t.Fatalf("%s: %v %+v", name, err, res)
		}
	}
	// Подпись связи от другой записи (повтор) не подходит.
	a := newGen(s.Genesis, arkPriv)
	b := r.sign(GenesisWithRecovery("alice", 2, "r1", newDev("x").pub, arkPub, s.Genesis))
	b.LinkSig = a.LinkSig
	if _, res, err := s.Apply(b); err == nil && res.Linked {
		t.Fatal("подпись связи чужой записи принята")
	}
	// Изменение ключа восстановления после подписи ломает подпись устройства.
	c := newGen(s.Genesis, arkPriv)
	c.Recovery = otherARK.Public().(ed25519.PublicKey)
	if _, _, err := s.Apply(c); !errors.Is(err, ErrSignature) {
		t.Fatalf("подмена ключа восстановления: %v", err)
	}
	// Поколение через одно связью не принимается (связь только с непосредственно предыдущим).
	g3 := r.sign(GenesisWithRecovery("alice", 3, "r1", r.pub, arkPub, s.Genesis))
	g3.LinkSig = ed25519.Sign(arkPriv, g3.LinkInput())
	if _, res, _ := s.Apply(g3); res.Linked {
		t.Fatal("связь через поколение")
	}
}
