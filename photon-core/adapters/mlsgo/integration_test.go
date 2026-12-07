package mlsgo

// Интеграция services/e2ee + этот движок + настоящие mls-go, bbolt и AES-GCM.
// «Сервер» здесь — журнал разговора, раздающий seq; доставку он не шифрует и не
// проверяет, как и настоящий недоверенный DS.

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	bboltadapter "github.com/wiloris/photon/photon-core/adapters/bbolt"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	bolt "go.etcd.io/bbolt"
)

// ── устройство ─────────────────────────────────────────────────────────

// device — устройство своего аккаунта: ключ устройства Ed25519 (подписывает журнал), движок, сервис.
type device struct {
	t    *testing.T
	name string
	acct string
	id   []byte
	path string
	key  ports.SymmetricKey // в Photon — из Keystore устройства
	pub  ed25519.PublicKey
	priv ed25519.PrivateKey

	st  *bboltadapter.Storage
	eng *Engine
	svc *e2ee.Service
}

func migrations() []bboltadapter.Migration {
	return []bboltadapter.Migration{{Version: 1, Up: func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(e2ee.Namespace))
		return err
	}}}
}

// newDevice — первое устройство нового аккаунта: genesis и ключ MLS в журнале srv.
func newDevice(t *testing.T, srv *server, name string) *device {
	t.Helper()
	d := bareDevice(t, name, "acct-"+name)
	g, err := d.svc.NewJournal(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	srv.post(t, d, g)
	srv.post(t, d, d.bind())
	return d
}

// newDeviceOf — ещё одно устройство аккаунта owner: owner подтверждает его ключ, устройство привязывает свой
// ключ MLS.
func newDeviceOf(t *testing.T, srv *server, owner *device, name string) *device {
	t.Helper()
	d := bareDevice(t, name, owner.acct)
	if err := d.svc.IngestJournal(context.Background(), srv.journals[owner.acct]); err != nil {
		t.Fatal(err)
	}
	e, err := owner.svc.ApproveDevice(context.Background(), name, d.pub)
	if err != nil {
		t.Fatal(err)
	}
	srv.post(t, owner, e)
	// Своя следующая запись — от головы журнала сервера: без этого запись легла бы на занятое место.
	if err := d.svc.IngestJournal(context.Background(), srv.journals[owner.acct]); err != nil {
		t.Fatal(err)
	}
	srv.post(t, d, d.bind())
	return d
}

func bareDevice(t *testing.T, name, acct string) *device {
	t.Helper()
	key, err := aesgcm.New().GenerateKey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	d := &device{t: t, name: name, acct: acct, id: e2ee.Identity(acct, name), path: filepath.Join(t.TempDir(), name+".db"), key: key, pub: pub, priv: priv}
	d.open()
	t.Cleanup(d.close)
	return d
}

func (d *device) bind() devlog.Entry {
	d.t.Helper()
	e, err := d.svc.BindMLSKey(context.Background())
	if err != nil {
		d.t.Fatalf("%s: BindMLSKey: %v", d.name, err)
	}
	return e
}

// open — запуск устройства: хранилище, движок и сервис создаются заново.
func (d *device) open() {
	d.t.Helper()
	ctx := context.Background()
	st, err := bboltadapter.New(d.path, migrations())
	if err != nil {
		d.t.Fatal(err)
	}
	if err := st.Migrate(ctx, 1); err != nil {
		d.t.Fatal(err)
	}
	eng, err := New(Config{Identity: d.id, Directory: e2ee.ContextDirectory{}})
	if err != nil {
		d.t.Fatal(err)
	}
	priv := d.priv
	dev := &e2ee.Device{Account: d.acct, ID: d.name, PublicKey: d.pub,
		Sign: func(_ context.Context, b []byte) ([]byte, error) { return ed25519.Sign(priv, b), nil }}
	svc, err := e2ee.New(ctx, e2ee.Config{Storage: st, Crypto: aesgcm.New(), Key: d.key, Engine: eng, Device: dev})
	if err != nil {
		d.t.Fatal(err)
	}
	d.st, d.eng, d.svc = st, eng, svc
}

func (d *device) close() {
	if d.st != nil {
		_ = d.st.Close(context.Background())
		d.st = nil
	}
}

// restart — процесс завершился и запустился снова: в памяти не остаётся ничего.
func (d *device) restart() {
	d.close()
	d.open()
}

// keyPackage — свежий KeyPackage устройства.
func (d *device) keyPackage() []byte {
	d.t.Helper()
	kp, err := d.svc.KeyPackage(context.Background())
	if err != nil {
		d.t.Fatalf("%s: KeyPackage: %v", d.name, err)
	}
	return kp
}

func TestBoundIdentityIsNotRecreatedAfterStorageDamage(t *testing.T) {
	for _, missing := range [][]string{{keySigning}, {keyCert}, {keySigning, keyCert}} {
		t.Run(strings.Join(missing, "+"), func(t *testing.T) {
			ctx := context.Background()
			d := newDevice(t, newServer(), "device")
			if err := d.st.Update(ctx, func(tx ports.WriteTx) error {
				for _, key := range missing {
					if err := tx.Delete(e2ee.Namespace, []byte("m/"+key)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			snapshot := func() map[string][]byte {
				t.Helper()
				rows := map[string][]byte{}
				if err := d.st.View(ctx, func(tx ports.ReadTx) error {
					return tx.ForEachPrefix(e2ee.Namespace, nil, func(key, value []byte) error {
						rows[string(key)] = bytes.Clone(value)
						return nil
					})
				}); err != nil {
					t.Fatal(err)
				}
				return rows
			}
			before := snapshot()
			for attempt := 0; attempt < 2; attempt++ {
				if _, err := d.svc.MLSKey(ctx); err == nil {
					t.Fatal("opened a damaged identity")
				}
				if _, err := d.svc.BindMLSKey(ctx); err == nil {
					t.Fatal("issued a replacement for a bound key")
				}
				d.restart()
			}
			after := snapshot()
			if len(before) != len(after) {
				t.Fatal("the number of saved records changed")
			}
			for key, value := range before {
				if !bytes.Equal(value, after[key]) {
					t.Fatalf("changed saved record %s", key)
				}
			}
		})
	}
}

func (d *device) epoch(conv string) uint64 {
	d.t.Helper()
	e, err := d.svc.Epoch(context.Background(), conv)
	if err != nil {
		d.t.Fatalf("%s: Epoch: %v", d.name, err)
	}
	return e
}

func (d *device) seq(conv string) uint64 {
	d.t.Helper()
	c, err := d.svc.State(context.Background(), conv)
	if err != nil {
		d.t.Fatalf("%s: State: %v", d.name, err)
	}
	return c.Seq
}

// ── сервер ─────────────────────────────────────────────────────────────

type item struct {
	kind string // mls | dir | cp
	data []byte
}

// server — поток разговора (каждое принятое получает следующий seq) и журналы аккаунтов.
type server struct {
	log      []item
	journals map[string][]devlog.Entry
}

func newServer() *server { return &server{journals: map[string][]devlog.Entry{}} }

func (s *server) put(kind string, b []byte) uint64 {
	s.log = append(s.log, item{kind, append([]byte(nil), b...)})
	return uint64(len(s.log))
}

func (s *server) submit(msg []byte) uint64 { return s.put("mls", msg) }

func (s *server) at(seq uint64) []byte { return s.log[seq-1].data }

// post — запись журнала аккаунта (сервер проверяет цепочку той же devlog); автор узнаёт о ней из ответа.
func (s *server) post(t *testing.T, author *device, e devlog.Entry) {
	t.Helper()
	var st devlog.State
	for _, x := range s.journals[e.Account] {
		st, _, _ = st.Apply(x)
	}
	if _, _, err := st.Apply(e); err != nil {
		t.Fatalf("журнал %s: %v", e.Account, err)
	}
	s.journals[e.Account] = append(s.journals[e.Account], e)
	if err := author.svc.IngestJournal(context.Background(), []devlog.Entry{e}); err != nil {
		t.Fatal(err)
	}
}

// relay — журналы аккаунтов в поток группы.
func (s *server) relay(accts ...string) {
	for _, a := range accts {
		for _, e := range s.journals[a] {
			s.put("dir", e.Marshal())
		}
	}
}

// dirBefore — записи журнала в потоке до места seq (для Join).
func (s *server) dirBefore(seq uint64) [][]byte {
	var out [][]byte
	for _, it := range s.log[:seq-1] {
		if it.kind == "dir" {
			out = append(out, it.data)
		}
	}
	return out
}

// flush — свои контрольные точки устройства в поток.
func (s *server) flush(t *testing.T, d *device) {
	t.Helper()
	cps, err := d.svc.PendingCheckpoints(context.Background(), conv)
	if err != nil {
		t.Fatal(err)
	}
	for _, cp := range cps {
		seq := s.put("cp", cp)
		if err := d.svc.AckSent(context.Background(), conv, seq); err != nil {
			t.Fatalf("%s: своя точка %d: %v", d.name, seq, err)
		}
	}
	if err := d.svc.CheckpointsSent(context.Background(), conv, len(cps)); err != nil {
		t.Fatal(err)
	}
}

// sync — d применяет всё, что есть в потоке. Отвергнутое занимает своё место. Затем d подтверждает коды
// безопасности увиденных аккаунтов — так, как это делает пользователь, сверив их (ADR-148 §4); отказ отправки без
// подтверждения проверяют сквозные испытания photon/e2emls.
func (s *server) sync(t *testing.T, d *device) {
	t.Helper()
	ctx := context.Background()
	for seq := d.seq(conv) + 1; seq <= uint64(len(s.log)); seq++ {
		if err := s.deliver(d, seq); err != nil && !errors.Is(err, e2ee.ErrRejected) {
			t.Fatalf("%s: место %d (%s): %v", d.name, seq, s.log[seq-1].kind, err)
		}
	}
	for acct := range s.journals {
		if tr, err := d.svc.Trust(ctx, acct); err == nil && tr.Code != "" && !tr.Verified && !tr.Conflict {
			if err := d.svc.VerifyAccount(ctx, acct, tr.Code); err != nil {
				t.Fatalf("%s: VerifyAccount %s: %v", d.name, acct, err)
			}
		}
	}
}

func (s *server) deliver(d *device, seq uint64) error {
	ctx := context.Background()
	it := s.log[seq-1]
	switch it.kind {
	case "dir":
		return d.svc.ReceiveDir(ctx, conv, seq, it.data)
	case "cp":
		return d.svc.ReceiveCheckpoint(ctx, conv, seq, it.data)
	}
	_, err := d.svc.Receive(ctx, conv, seq, it.data)
	return err
}

// ── сценарии ───────────────────────────────────────────────────────────

const conv = "conv-1"

// setup: A создаёт группу, журналы A и B — в потоке, B вступает через KeyPackage и Welcome и подтверждается
// контрольной точкой A. Оба на конце потока.
func setup(t *testing.T) (a, b *device, srv *server) {
	t.Helper()
	ctx := context.Background()
	srv = newServer()
	a, b = newDevice(t, srv, "A"), newDevice(t, srv, "B")
	kpB := b.keyPackage()
	if _, err := a.svc.CreateGroup(ctx, conv); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	srv.relay(a.acct, b.acct)
	srv.sync(t, a)
	op, err := a.svc.PrepareAdd(ctx, conv, kpB)
	if err != nil {
		t.Fatalf("PrepareAdd: %v", err)
	}
	seq := srv.submit(op.Commit)
	if err := a.svc.CommitAccepted(ctx, conv, op.ID, seq); err != nil {
		t.Fatalf("CommitAccepted: %v", err)
	}
	if len(op.Welcome) == 0 {
		t.Fatal("Welcome пуст после добавления участника")
	}
	srv.flush(t, a)
	if err := b.svc.Join(ctx, conv, op.Welcome, seq, srv.dirBefore(seq)); err != nil {
		t.Fatalf("Join: %v", err)
	}
	srv.sync(t, b)
	if h, _ := b.svc.Health(ctx, conv); !h.Confirmed {
		t.Fatalf("B не подтверждён точкой A: %+v", h)
	}
	srv.flush(t, b)
	srv.sync(t, a)
	return a, b, srv
}

// join — d вступает по Welcome места seq и догоняет поток.
func join(t *testing.T, srv *server, d *device, welcome []byte, seq uint64) {
	t.Helper()
	if err := d.svc.Join(context.Background(), conv, welcome, seq, srv.dirBefore(seq)); err != nil {
		t.Fatalf("%s: Join: %v", d.name, err)
	}
	srv.sync(t, d)
}

// send — d шифрует, сервер ставит в порядок, d отмечает своё место.
func send(t *testing.T, d *device, srv *server, text string) uint64 {
	t.Helper()
	ctx := context.Background()
	ct, err := d.svc.Encrypt(ctx, conv, []byte(text))
	if err != nil {
		t.Fatalf("%s: Encrypt: %v", d.name, err)
	}
	seq := srv.submit(ct)
	if err := d.svc.AckSent(ctx, conv, seq); err != nil {
		t.Fatalf("%s: AckSent(%d): %v", d.name, seq, err)
	}
	return seq
}

func recv(t *testing.T, d *device, srv *server, seq uint64) e2ee.Received {
	t.Helper()
	r, err := d.svc.Receive(context.Background(), conv, seq, srv.at(seq))
	if err != nil {
		t.Fatalf("%s: Receive(%d): %v", d.name, seq, err)
	}
	return r
}

// Создание группы, добавление участника, обмен в обе стороны.
func TestGroupAddAndExchange(t *testing.T) {
	a, b, srv := setup(t)
	if ea, eb := a.epoch(conv), b.epoch(conv); ea != 1 || eb != 1 {
		t.Fatalf("эпохи после добавления: A=%d B=%d, ожидалось 1", ea, eb)
	}
	ms, err := b.svc.Members(context.Background(), conv)
	if err != nil || len(ms) != 2 {
		t.Fatalf("участники у B: %d, %v", len(ms), err)
	}

	s1 := send(t, a, srv, "привет от A")
	r := recv(t, b, srv, s1)
	if r.Kind != e2ee.KindApplication || string(r.Plaintext) != "привет от A" || !bytes.Equal(r.Sender, a.id) {
		t.Fatalf("B получил %v от %q", r, r.Sender)
	}
	s2 := send(t, b, srv, "ответ B")
	if _, err := a.svc.Receive(context.Background(), conv, s1, srv.at(s1)); !errors.Is(err, e2ee.ErrDuplicate) {
		t.Fatalf("A: своё сообщение повторно: %v, ожидался ErrDuplicate", err)
	}
	r = recv(t, a, srv, s2)
	if string(r.Plaintext) != "ответ B" || !bytes.Equal(r.Sender, b.id) {
		t.Fatalf("A получил %v", r)
	}
	if a.seq(conv) != s2 || b.seq(conv) != s2 {
		t.Fatalf("применённый seq: A=%d B=%d, ожидался %d", a.seq(conv), b.seq(conv), s2)
	}
}

// Порядок сервера: пропуск и повтор отвергаются, состояние не меняется.
func TestStrictServerOrder(t *testing.T) {
	a, b, srv := setup(t)
	ctx := context.Background()
	s1 := send(t, a, srv, "первое")
	s2 := send(t, a, srv, "второе")

	if _, err := b.svc.Receive(ctx, conv, s2, srv.at(s2)); !errors.Is(err, e2ee.ErrSequenceGap) {
		t.Fatalf("seq %d раньше %d: %v, ожидался ErrSequenceGap", s2, s1, err)
	}
	if b.seq(conv) != s1-1 {
		t.Fatalf("после отказа по пропуску seq B = %d, ожидался %d", b.seq(conv), s1-1)
	}
	if r := recv(t, b, srv, s1); string(r.Plaintext) != "первое" {
		t.Fatalf("первое: %v", r)
	}
	if _, err := b.svc.Receive(ctx, conv, s1, srv.at(s1)); !errors.Is(err, e2ee.ErrDuplicate) {
		t.Fatalf("повтор seq %d: %v, ожидался ErrDuplicate", s1, err)
	}
	if r := recv(t, b, srv, s2); string(r.Plaintext) != "второе" {
		t.Fatalf("второе после повтора: %v", r)
	}
	// Повтор того же шифротекста под новым номером — повтор поколения MLS.
	s3 := srv.submit(srv.at(s1))
	if _, err := b.svc.Receive(ctx, conv, s3, srv.at(s3)); !errors.Is(err, e2ee.ErrRejected) {
		t.Fatalf("повтор шифротекста под seq %d: %v, ожидался ErrRejected", s3, err)
	}
	if b.seq(conv) != s3 {
		t.Fatalf("отвергнутое сообщение не заняло своё место: seq %d", b.seq(conv))
	}
}

// Сообщение не той эпохи (сервер поставил сообщение новой эпохи раньше Commit,
// который её открыл) отвергается и не меняет состояние; Commit на своём месте
// применяется.
func TestWrongEpochRejected(t *testing.T) {
	a, b, srv := setup(t)
	ctx := context.Background()
	c := newDevice(t, srv, "C")
	kpC := c.keyPackage()
	srv.relay(c.acct)
	srv.sync(t, a)
	srv.sync(t, b)

	op, err := a.svc.PrepareAdd(ctx, conv, kpC)
	if err != nil {
		t.Fatal(err)
	}
	commit := op.Commit
	// Сервер ведёт себя неправильно: сначала сообщение A эпохи 2, потом Commit.
	// A подтверждает Commit, зная его будущий номер.
	sMsgSlot := uint64(len(srv.log) + 1)
	if err := a.svc.CommitAccepted(ctx, conv, op.ID, sMsgSlot); err != nil {
		t.Fatal(err)
	}
	ct, err := a.svc.Encrypt(ctx, conv, []byte("эпоха 2"))
	if err != nil {
		t.Fatal(err)
	}
	sMsg := srv.submit(ct)
	sCommit := srv.submit(commit)

	before := b.epoch(conv)
	_, err = b.svc.Receive(ctx, conv, sMsg, srv.at(sMsg))
	if !errors.Is(err, e2ee.ErrRejected) || !errors.Is(err, e2ee.ErrWrongEpoch) {
		t.Fatalf("сообщение эпохи 2 у B в эпохе 1: %v, ожидался ErrRejected+ErrWrongEpoch", err)
	}
	if b.epoch(conv) != before {
		t.Fatalf("отвергнутое сообщение изменило эпоху B: %d → %d", before, b.epoch(conv))
	}
	// Будущая эпоха различается (ErrFutureEpoch) и считается сигналом Ahead — неподписанным, не доказательством.
	if st, _ := b.svc.State(ctx, conv); !errors.Is(err, e2ee.ErrFutureEpoch) || st.Ahead != 1 {
		t.Fatalf("сигнал будущей эпохи: %v, Ahead %d", err, st.Ahead)
	}
	if r := recv(t, b, srv, sCommit); r.Kind != e2ee.KindCommit || r.Epoch != 2 {
		t.Fatalf("Commit после отказа: %v", r)
	}
}

// Отвергнутый Commit не меняет состояние: повреждённый; и Commit, применимость которого изменилась к его месту
// в потоке. Справочник группы — из потока, поэтому решение у всех одно: добавляемое устройство C2 отозвано
// записью, стоящей в потоке РАНЬШЕ Commit, — Commit отвергают и B, и сам автор A, хотя готовил его, когда C2
// ещё действовало (ADR-147 §3).
func TestRejectedCommitLeavesStateUnchanged(t *testing.T) {
	a, b, srv := setup(t)
	ctx := context.Background()
	c1 := newDevice(t, srv, "C1")
	c2 := newDeviceOf(t, srv, c1, "C2")
	kpC2 := c2.keyPackage()
	// Без журнала C в потоке Commit не готовится вовсе.
	if _, err := a.svc.PrepareAdd(ctx, conv, kpC2); !errors.Is(err, e2ee.ErrDirectoryBehind) {
		t.Fatalf("Commit с устройством вне справочника группы: %v", err)
	}
	srv.relay(c1.acct)
	srv.sync(t, a)
	srv.sync(t, b)
	op, err := a.svc.PrepareAdd(ctx, conv, kpC2)
	if err != nil {
		t.Fatal(err)
	}
	// Сначала — тот же Commit с испорченным байтом.
	bad := append([]byte(nil), op.Commit...)
	bad[len(bad)-10] ^= 0xff
	sBad := srv.submit(bad)
	for _, x := range []*device{a, b} {
		if err := srv.deliver(x, sBad); !errors.Is(err, e2ee.ErrRejected) {
			t.Fatalf("%s: повреждённый Commit: %v, ожидался ErrRejected", x.name, err)
		}
		if x.epoch(conv) != 1 {
			t.Fatalf("%s: повреждённый Commit изменил эпоху: %d", x.name, x.epoch(conv))
		}
	}
	// C1 отзывает C2; запись отзыва в потоке — до Commit A.
	if err := c1.svc.IngestJournal(ctx, srv.journals[c1.acct]); err != nil {
		t.Fatal(err)
	}
	rv, err := c1.svc.RevokeDevice(ctx, "C2")
	if err != nil {
		t.Fatal(err)
	}
	srv.post(t, c1, rv)
	srv.put("dir", rv.Marshal())
	s := srv.submit(op.Commit)
	srv.sync(t, a)
	srv.sync(t, b)
	for _, x := range []*device{a, b} {
		if x.epoch(conv) != 1 || x.seq(conv) != s {
			t.Fatalf("%s: Commit с отозванным устройством применён: эпоха %d, seq %d", x.name, x.epoch(conv), x.seq(conv))
		}
		ms, _ := x.svc.Members(ctx, conv)
		if len(ms) != 2 {
			t.Fatalf("%s: состав изменился: %d", x.name, len(ms))
		}
	}
	if _, found, _ := a.svc.Pending(ctx, conv); found {
		t.Fatal("A: неприменимая своя операция не снята")
	}
	send(t, a, srv, "после отказа")
	srv.sync(t, b)
}

// Commit не применяется до решения сервера; отвергнутый не оставляет следов.
func TestPreparedCommitAppliedOnlyAfterAcceptance(t *testing.T) {
	a, b, srv := setup(t)
	ctx := context.Background()
	c, d := newDevice(t, srv, "C"), newDevice(t, srv, "D")
	kpC, kpD := c.keyPackage(), d.keyPackage()
	srv.relay(c.acct, d.acct)
	srv.sync(t, a)
	srv.sync(t, b)

	opC, err := a.svc.PrepareAdd(ctx, conv, kpC)
	if err != nil {
		t.Fatal(err)
	}
	if a.epoch(conv) != 1 {
		t.Fatalf("Commit применён до решения сервера: эпоха %d", a.epoch(conv))
	}
	if _, err := a.svc.Encrypt(ctx, conv, []byte("x")); !errors.Is(err, e2ee.ErrPendingCommit) {
		t.Fatalf("шифрование при неподтверждённом Commit: %v", err)
	}
	if _, err := a.svc.PrepareAdd(ctx, conv, kpD); !errors.Is(err, e2ee.ErrPendingCommit) {
		t.Fatalf("второй Commit поверх неподтверждённого: %v", err)
	}
	if err := a.svc.CommitRejected(ctx, conv, opC.ID); err != nil { // сервер отверг
		t.Fatal(err)
	}
	if a.epoch(conv) != 1 {
		t.Fatalf("после отмены эпоха %d", a.epoch(conv))
	}
	// Следующий Commit не уносит отменённое добавление C.
	opD, err := a.svc.PrepareAdd(ctx, conv, kpD)
	if err != nil {
		t.Fatal(err)
	}
	s := srv.submit(opD.Commit)
	if err := a.svc.CommitAccepted(ctx, conv, opD.ID, s); err != nil {
		t.Fatal(err)
	}
	if r := recv(t, b, srv, s); r.Epoch != 2 {
		t.Fatalf("B после Commit: %v", r)
	}
	ms, _ := b.svc.Members(ctx, conv)
	ids := map[string]bool{}
	for _, m := range ms {
		ids[string(m)] = true
	}
	if len(ms) != 3 || ids[string(c.id)] || !ids[string(d.id)] {
		t.Fatalf("состав после отмены и нового Commit: %q", ms)
	}
}

// Перезапуск: состояние, ключ подписи и неиспользованный KeyPackage переживают
// его; поколение храповика отправителя не используется повторно.
func TestRestart(t *testing.T) {
	ctx := context.Background()
	srv := newServer()
	a, b := newDevice(t, srv, "A"), newDevice(t, srv, "B")
	kpB := b.keyPackage()
	b.restart() // KeyPackage опубликован до перезапуска — Welcome после него
	if _, err := a.svc.CreateGroup(ctx, conv); err != nil {
		t.Fatal(err)
	}
	srv.relay(a.acct, b.acct)
	srv.sync(t, a)
	op, err := a.svc.PrepareAdd(ctx, conv, kpB)
	if err != nil {
		t.Fatal(err)
	}
	s := srv.submit(op.Commit)
	if err := a.svc.CommitAccepted(ctx, conv, op.ID, s); err != nil {
		t.Fatal(err)
	}
	welcome := op.Welcome
	srv.flush(t, a)
	if err := b.svc.Join(ctx, conv, welcome, s, srv.dirBefore(s)); err != nil {
		t.Fatalf("Join после перезапуска B: %v", err)
	}
	srv.sync(t, b)
	srv.flush(t, b)
	srv.sync(t, a)

	// A шифрует, перезапускается до отметки — и шифрует снова. Если бы
	// продвижение храповика не было сохранено, второе сообщение повторило бы
	// поколение первого и B отверг бы его как повтор.
	ct1, err := a.svc.Encrypt(ctx, conv, []byte("до перезапуска"))
	if err != nil {
		t.Fatal(err)
	}
	s1 := srv.submit(ct1)
	a.restart()
	if err := a.svc.AckSent(ctx, conv, s1); err != nil {
		t.Fatal(err)
	}
	s2 := send(t, a, srv, "после перезапуска")

	b.restart()
	if r := recv(t, b, srv, s1); string(r.Plaintext) != "до перезапуска" {
		t.Fatalf("первое: %v", r)
	}
	if r := recv(t, b, srv, s2); string(r.Plaintext) != "после перезапуска" || !bytes.Equal(r.Sender, a.id) {
		t.Fatalf("второе (подписано ключом A после перезапуска): %v", r)
	}
	// B после перезапуска пишет, A читает.
	s3 := send(t, b, srv, "B после перезапуска")
	a.restart()
	if r := recv(t, a, srv, s3); string(r.Plaintext) != "B после перезапуска" {
		t.Fatalf("A после перезапуска: %v", r)
	}
	if a.epoch(conv) != 1 || b.epoch(conv) != 1 || a.seq(conv) != s3 || b.seq(conv) != s3 {
		t.Fatalf("после перезапусков: эпохи %d/%d, seq %d/%d", a.epoch(conv), b.epoch(conv), a.seq(conv), b.seq(conv))
	}
	// KeyPackage одноразовый: тот же Welcome второй раз не принимается.
	if err := b.svc.Join(ctx, "conv-2", welcome, s, srv.dirBefore(s)); err == nil {
		t.Fatal("Welcome принят повторно")
	}
}

// Отложенный Commit переживает перезапуск: решение сервера, полученное ответом
// после перезапуска, применяет его (ADR-146 §4).
func TestPendingCommitAcceptedAfterRestart(t *testing.T) {
	a, b, srv := setup(t)
	ctx := context.Background()
	c := newDevice(t, srv, "C")
	kpC := c.keyPackage()
	srv.relay(c.acct)
	srv.sync(t, a)
	srv.sync(t, b)
	op, err := a.svc.PrepareAdd(ctx, conv, kpC)
	if err != nil {
		t.Fatal(err)
	}
	s := srv.submit(op.Commit) // сервер принял; ответ до A не дошёл
	a.restart()
	again, found, err := a.svc.Pending(ctx, conv)
	if err != nil || !found || again.ID != op.ID || !bytes.Equal(again.Commit, op.Commit) || !bytes.Equal(again.Welcome, op.Welcome) {
		t.Fatalf("отложенная операция после перезапуска: %v %v %v", again, found, err)
	}
	if a.epoch(conv) != 1 {
		t.Fatalf("до решения сервера эпоха %d", a.epoch(conv))
	}
	if err := a.svc.CommitAccepted(ctx, conv, op.ID, s); err != nil {
		t.Fatal(err)
	}
	if a.epoch(conv) != 2 {
		t.Fatalf("после принятия эпоха %d", a.epoch(conv))
	}
	if _, found, _ := a.svc.Pending(ctx, conv); found {
		t.Fatal("операция осталась после принятия")
	}
	if r := recv(t, b, srv, s); r.Epoch != 2 {
		t.Fatalf("B: %v", r)
	}
	srv.flush(t, a)
	srv.sync(t, b)
	srv.flush(t, b)
	join(t, srv, c, op.Welcome, s)
	if h, _ := c.svc.Health(ctx, conv); !h.Confirmed {
		t.Fatalf("C не подтверждён точками A и B: %+v", h)
	}
	srv.sync(t, a)
	s2 := send(t, a, srv, "в эпохе 2")
	if r := recv(t, c, srv, s2); string(r.Plaintext) != "в эпохе 2" {
		t.Fatalf("C: %v", r)
	}
	// Свой Commit, пришедший потом в потоке, — повтор: уже применён.
	if _, err := a.svc.Receive(ctx, conv, s, srv.at(s)); !errors.Is(err, e2ee.ErrDuplicate) {
		t.Fatalf("свой Commit в потоке после принятия: %v", err)
	}
}

// Ответ сервера потерян, процесс перезапущен — решение приходит из потока: свой
// Commit на своём месте применяет отложенную операцию.
func TestPendingCommitRecoveredFromStream(t *testing.T) {
	a, b, srv := setup(t)
	ctx := context.Background()
	c := newDevice(t, srv, "C")
	kpC := c.keyPackage()
	srv.relay(c.acct)
	srv.sync(t, a)
	srv.sync(t, b)
	op, err := a.svc.PrepareAdd(ctx, conv, kpC)
	if err != nil {
		t.Fatal(err)
	}
	sB := send(t, b, srv, "B до Commit") // сервер поставил это раньше Commit A
	s := srv.submit(op.Commit)
	a.restart()
	if r := recv(t, a, srv, sB); string(r.Plaintext) != "B до Commit" {
		t.Fatalf("A: %v", r)
	}
	r, err := a.svc.Receive(ctx, conv, s, srv.at(s))
	if err != nil || r.Kind != e2ee.KindCommit || !r.Own || r.Epoch != 2 {
		t.Fatalf("свой Commit из потока: %v %v", r, err)
	}
	if a.epoch(conv) != 2 || a.seq(conv) != s {
		t.Fatalf("после восстановления: эпоха %d, seq %d", a.epoch(conv), a.seq(conv))
	}
	if r := recv(t, b, srv, s); r.Epoch != 2 {
		t.Fatalf("B: %v", r)
	}
	s3 := send(t, a, srv, "после восстановления")
	if r := recv(t, b, srv, s3); string(r.Plaintext) != "после восстановления" {
		t.Fatalf("B после восстановления A: %v", r)
	}
}

// Конкурирующие Commit: сервер принял чужой первым. Свой отложенный снимается,
// как только чужой применён, — и после перезапуска тоже; клиент не остаётся в
// старой эпохе и не применяет проигравший Commit.
func TestPendingCommitLosesRace(t *testing.T) {
	a, b, srv := setup(t)
	ctx := context.Background()
	c, d := newDevice(t, srv, "C"), newDevice(t, srv, "D")
	kpC, kpD := c.keyPackage(), d.keyPackage()
	srv.relay(c.acct, d.acct)
	srv.sync(t, a)
	srv.sync(t, b)
	opA, err := a.svc.PrepareAdd(ctx, conv, kpC)
	if err != nil {
		t.Fatal(err)
	}
	opB, err := b.svc.PrepareAdd(ctx, conv, kpD)
	if err != nil {
		t.Fatal(err)
	}
	s := srv.submit(opB.Commit) // сервер принял B; Commit A той же эпохи он отвергнет
	if err := b.svc.CommitAccepted(ctx, conv, opB.ID, s); err != nil {
		t.Fatal(err)
	}
	a.restart()
	r, err := a.svc.Receive(ctx, conv, s, srv.at(s))
	if err != nil || r.Own || r.Epoch != 2 {
		t.Fatalf("чужой Commit: %v %v", r, err)
	}
	if _, found, _ := a.svc.Pending(ctx, conv); found {
		t.Fatal("проигравшая операция не снята")
	}
	if err := a.svc.CommitAccepted(ctx, conv, opA.ID, s+1); !errors.Is(err, e2ee.ErrNoPendingCommit) {
		t.Fatalf("проигравший Commit применён: %v", err)
	}
	ms, _ := a.svc.Members(ctx, conv)
	ids := map[string]bool{}
	for _, m := range ms {
		ids[string(m)] = true
	}
	if !ids[string(d.id)] || ids[string(c.id)] {
		t.Fatalf("состав после гонки: %q", ms)
	}
	s2 := send(t, a, srv, "после гонки")
	if r := recv(t, b, srv, s2); string(r.Plaintext) != "после гонки" {
		t.Fatalf("B: %v", r)
	}
}

// Секреты и открытый текст не видны в файле хранилища и в выводе fmt.
func TestNoSecretLeak(t *testing.T) {
	a, b, srv := setup(t)
	secret := "секретный-текст-" + strings.Repeat("Z", 16)
	s := send(t, a, srv, secret)
	r := recv(t, b, srv, s)

	for _, d := range []*device{a, b} {
		d.close() // сбросить файл на диск
		raw, err := os.ReadFile(d.path)
		if err != nil {
			t.Fatal(err)
		}
		for _, marker := range []string{secret, "my_leaf_encryption_key", "epoch_secrets", "secret_tree", "init_secret", `"init"`, `"enc"`} {
			if bytes.Contains(raw, []byte(marker)) {
				t.Errorf("%s: в файле хранилища открыто %q", d.name, marker)
			}
		}
		d.open()
	}
	out := fmt.Sprintf("%v %+v %#v %v %+v %#v %v %s", a.svc, a.svc, a.svc, a.eng, a.eng, a.eng, r, r)
	c := newDevice(t, srv, "C")
	kpC := c.keyPackage()
	srv.relay(c.acct)
	srv.sync(t, a)
	op, err := a.svc.PrepareAdd(context.Background(), conv, kpC)
	if err != nil {
		t.Fatal(err)
	}
	opOut := fmt.Sprintf("%v %+v %#v %s", op, op, op, op)
	if strings.Contains(opOut, fmt.Sprint(op.Welcome[:8])) || strings.Contains(opOut, fmt.Sprintf("%x", op.Welcome[:8])) {
		t.Errorf("Welcome в выводе fmt операции: %s", opOut)
	}
	if strings.Contains(out, secret) {
		t.Errorf("открытый текст в выводе fmt: %s", out)
	}
	if _, err := b.svc.Receive(context.Background(), conv, b.seq(conv)+1, []byte("мусор")); err == nil || strings.Contains(err.Error(), "мусор") {
		t.Errorf("ошибка отказа содержит входные данные или отказа нет: %v", err)
	}
}

// Без справочника устройств движок не создаётся: проверка участников не
// отключается.
func TestEngineRequiresDirectory(t *testing.T) {
	if _, err := New(Config{Identity: []byte("x")}); err == nil {
		t.Fatal("движок создан без Directory")
	}
}
