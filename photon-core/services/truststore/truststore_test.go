package truststore

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"

	bboltadapter "github.com/wiloris/photon/photon-core/adapters/bbolt"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/servertrust"
)

// ADR «Доверие к серверу» §4.7 на обоих бэкендах (ports.Storage/bbolt и файл).

type key struct {
	cert *x509.Certificate
	k    *ecdsa.PrivateKey
}

func root(t *testing.T, cn string) key {
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: "TEST ONLY " + cn},
		NotBefore: time.Now().Add(-48 * time.Hour), NotAfter: time.Now().Add(365 * 24 * time.Hour), BasicConstraintsValid: true, IsCA: true,
		KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := x509.ParseCertificate(der)
	return key{c, k}
}

// fakeID — синтаксически верный key_id (43 символа base64url).
func fakeID(n int) string {
	s := sha256.Sum256([]byte(fmt.Sprint(n)))
	return base64.RawURLEncoding.EncodeToString(s[:])
}

type kit struct {
	r       []key
	v       *servertrust.Verifier
	issued  time.Time
	revoked []string
}

func newKit(t *testing.T) *kit {
	r := []key{root(t, "R1"), root(t, "R2"), root(t, "R3")}
	v, err := servertrust.NewVerifier([]*x509.Certificate{r[0].cert, r[1].cert, r[2].cert})
	if err != nil {
		t.Fatal(err)
	}
	return &kit{r: r, v: v, issued: time.Now().Add(-24 * time.Hour).UTC().Truncate(time.Second)}
}

func (k *kit) status(t *testing.T, version int, revoked ...string) []byte {
	sort.Strings(revoked)
	rb, _ := json.Marshal(append([]string{}, revoked...))
	payload := []byte(fmt.Sprintf(`{"version":%d,"issued_at":%q,"revoked_intermediates":%s,"distrusted_roots":[]}`, version, k.issued.Format(time.RFC3339), rb))
	d := sha256.Sum256(servertrust.PAE(servertrust.PayloadType, payload))
	var sigs []map[string]string
	for _, r := range k.r[:2] {
		s, _ := ecdsa.SignASN1(rand.Reader, r.k, d[:])
		sigs = append(sigs, map[string]string{"sig": base64.StdEncoding.EncodeToString(s)})
	}
	env, _ := json.Marshal(map[string]any{"payloadType": servertrust.PayloadType, "payload": base64.StdEncoding.EncodeToString(payload), "signatures": sigs})
	return env
}

// backends — оба бэкенда; reopen возвращает тот же носитель после «перезапуска».
type backendKit struct {
	name    string
	open    func() Backend
	corrupt func(data []byte)
	drop    func()
}

func backends(t *testing.T) []backendKit {
	dir := t.TempDir()
	path := filepath.Join(dir, "server-trust-state.json")
	dbPath := filepath.Join(dir, "photon.db")
	var st *bboltadapter.Storage
	openDB := func() Backend {
		if st != nil {
			st.Close(context.Background())
		}
		s, err := bboltadapter.New(dbPath, []bboltadapter.Migration{{Version: 1, Up: func(tx *bolt.Tx) error {
			_, e := tx.CreateBucketIfNotExists([]byte(Namespace))
			return e
		}}})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Migrate(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		st = s
		return StorageBackend{St: s}
	}
	t.Cleanup(func() {
		if st != nil {
			st.Close(context.Background())
		}
	})
	return []backendKit{
		{"файл", func() Backend { return FileBackend{Path: path} },
			func(d []byte) { os.WriteFile(path, d, 0o600) }, func() { os.Remove(path) }},
		{"ports.Storage", openDB,
			func(d []byte) { StorageBackend{St: st}.Save(d) },
			func() {
				st.Update(context.Background(), func(tx ports.WriteTx) error { return tx.Delete(Namespace, keyState) })
			}},
	}
}

func eachBackend(t *testing.T, f func(t *testing.T, k *kit, b backendKit)) {
	for _, b := range backends(t) {
		b := b
		t.Run(b.name, func(t *testing.T) { f(t, newKit(t), b) })
	}
}

func TestFirstStartAppliesBaseline(t *testing.T) {
	eachBackend(t, func(t *testing.T, k *kit, b backendKit) {
		base := k.status(t, 1, fakeID(1))
		_, l, err := Open(b.open(), k.v, base, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if l.State.Version != 1 || !l.State.Revoked[fakeID(1)] || l.ResetPending || l.ResetReason != "" {
			t.Fatalf("первый запуск: %+v", l)
		}
		// U базового = issued_at: t_floor = issued_at.
		if !l.State.TFloor.Equal(k.issued) {
			t.Fatalf("t_floor %v, ожидалось issued_at %v", l.State.TFloor, k.issued)
		}
	})
}

// Перезапуск сохраняет всё, в том числе полученные позже отзывы; старый базовый их не уменьшает.
func TestRestartKeepsStateAndRevocations(t *testing.T) {
	eachBackend(t, func(t *testing.T, k *kit, b backendKit) {
		base := k.status(t, 1)
		s, l, err := Open(b.open(), k.v, base, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		res, ns := k.v.ApplyStatus(l.State, k.status(t, 3, fakeID(7), fakeID(8)), time.Now(), time.Now().Add(24*time.Hour))
		if res.Outcome != servertrust.Applied {
			t.Fatal(res)
		}
		ns.TFloor = ns.TFloor.Add(time.Hour).Truncate(time.Second)
		if err := s.Commit(ns, true); err != nil {
			t.Fatal(err)
		}
		_, l2, err := Open(b.open(), k.v, base, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if !l2.State.Equal(ns) || l2.ResetPending {
			t.Fatalf("после перезапуска:\n%+v\nожидалось\n%+v", l2.State, ns)
		}
	})
}

// Повреждение — карантин прежней записи, сброс к базовому, reset_pending; затем статус снимает признак.
func TestCorruptionResetsToBaseline(t *testing.T) {
	for _, bad := range []string{"повреждено\n", `{"format":"engram-server-trust-state/1"}`,
		// консистентность: отзыв из payload не накоплен
		""} {
		eachBackend(t, func(t *testing.T, k *kit, b backendKit) {
			base := k.status(t, 1, fakeID(1))
			if _, _, err := Open(b.open(), k.v, base, time.Now()); err != nil {
				t.Fatal(err)
			}
			data := []byte(bad)
			if bad == "" {
				st := servertrust.State{Version: 2, Payload: mustPayload(t, k.status(t, 2, fakeID(5)))}
				data = Encode(st, false) // payload отзывает fakeID(5), а revoked пуст
			}
			b.corrupt(data)
			s, l, err := Open(b.open(), k.v, base, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if !l.ResetPending || l.ResetReason == "" || l.State.Version != 1 || !l.State.Revoked[fakeID(1)] {
				t.Fatalf("сброс: %+v", l)
			}
			// Статус replay по проверенному соединению снимает признак, состояние не меняется.
			if err := s.Commit(l.State, true); err != nil || s.ResetPending() {
				t.Fatalf("признак не снят: %v", err)
			}
			_, l3, _ := Open(b.open(), k.v, base, time.Now())
			if l3.ResetPending {
				t.Fatal("снятый признак не сохранился")
			}
		})
	}
}

func mustPayload(t *testing.T, env []byte) []byte {
	var e struct {
		Payload string `json:"payload"`
	}
	json.Unmarshal(env, &e)
	p, _ := base64.StdEncoding.DecodeString(e.Payload)
	return p
}

// Пропажа записи при наличии маркера — не «первый запуск», а сброс (R-OFFLINE виден).
func TestMissingWithMarkerIsReset(t *testing.T) {
	eachBackend(t, func(t *testing.T, k *kit, b backendKit) {
		if _, _, err := Open(b.open(), k.v, nil, time.Now()); err != nil {
			t.Fatal(err)
		}
		b.drop()
		_, l, err := Open(b.open(), k.v, nil, time.Now())
		if err != nil || !l.ResetPending || !strings.Contains(l.ResetReason, "маркер") {
			t.Fatalf("пропажа при маркере: %+v %v", l, err)
		}
	})
}

// Немонотонная запись отвергается: ни отзыв, ни t_floor, ни версия назад.
func TestCommitRejectsNonMonotone(t *testing.T) {
	eachBackend(t, func(t *testing.T, k *kit, b backendKit) {
		s, l, err := Open(b.open(), k.v, k.status(t, 2, fakeID(1)), time.Now())
		if err != nil {
			t.Fatal(err)
		}
		for name, mut := range map[string]func(*servertrust.State){
			"отзыв снят":          func(s *servertrust.State) { s.Revoked = map[string]bool{} },
			"t_floor назад":       func(s *servertrust.State) { s.TFloor = s.TFloor.Add(-time.Hour) },
			"t_floor снят":        func(s *servertrust.State) { s.TFloor = time.Time{} },
			"версия назад":        func(s *servertrust.State) { s.Version = 1 },
			"та же, другие байты": func(s *servertrust.State) { s.Payload = append([]byte{}, 'x') },
		} {
			st := l.State.Clone()
			mut(&st)
			if err := s.Commit(st, false); err != ErrNotMonotone {
				t.Fatalf("%s: %v", name, err)
			}
		}
		_, again, _ := Open(b.open(), k.v, nil, time.Now())
		if !again.State.Equal(l.State) {
			t.Fatal("отвергнутая запись изменила хранимое")
		}
	})
}

// Обновление сборки: базовый новее — применяется при открытии; старше — нет; накопленное не уменьшается.
func TestBaselineOnUpdate(t *testing.T) {
	eachBackend(t, func(t *testing.T, k *kit, b backendKit) {
		if _, _, err := Open(b.open(), k.v, k.status(t, 2, fakeID(1)), time.Now()); err != nil {
			t.Fatal(err)
		}
		_, older, _ := Open(b.open(), k.v, k.status(t, 1), time.Now())
		if older.State.Version != 2 || !older.State.Revoked[fakeID(1)] {
			t.Fatalf("старый базовый уменьшил состояние: %+v", older.State)
		}
		_, newer, _ := Open(b.open(), k.v, k.status(t, 5, fakeID(1), fakeID(2)), time.Now())
		if newer.State.Version != 5 || !newer.State.Revoked[fakeID(2)] || !newer.State.Revoked[fakeID(1)] {
			t.Fatalf("новый базовый не применён: %+v", newer.State)
		}
	})
}

// Файл: недописанная временная запись прошлого сбоя не читается и не мешает.
func TestFileIgnoresTmp(t *testing.T) {
	k := newKit(t)
	path := filepath.Join(t.TempDir(), "s.json")
	if _, _, err := Open(FileBackend{path}, k.v, k.status(t, 1), time.Now()); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(path+".tmp", []byte("half"), 0o600)
	_, l, err := Open(FileBackend{path}, k.v, nil, time.Now())
	if err != nil || l.ResetPending || l.State.Version != 1 {
		t.Fatalf("%+v %v", l, err)
	}
	if _, err := os.Stat(path + ".tmp"); err == nil {
		t.Fatal("tmp не убран")
	}
}

// Кодек совпадает с форматом Android (TrustStore.encode): одна строка, поля в том же порядке; имя формата —
// Photon (ADR-141).
func TestEncodeMatchesAndroidLayout(t *testing.T) {
	st := servertrust.State{Revoked: map[string]bool{fakeID(2): true, fakeID(1): true}, TFloor: time.Date(2026, 10, 12, 1, 2, 3, 0, time.UTC)}
	got := string(Encode(st, true))
	ids := []string{fakeID(1), fakeID(2)}
	sort.Strings(ids)
	want := `{"format":"photon-server-trust-state/1","version":0,"payload_b64":"","revoked":["` + ids[0] + `","` + ids[1] + `"],"distrusted":[],"min_leaf_not_before":null,"t_floor":"2026-10-12T01:02:03Z","reset_pending":true}` + "\n"
	if got != want {
		t.Fatalf("\n%s\n%s", got, want)
	}
	back, rp, err := Decode([]byte(got))
	if err != nil || !rp || !back.Equal(st) {
		t.Fatalf("обратно: %v %+v", err, back)
	}
}

// ADR-141, переходный этап: запись в прежнем формате (сделанная до перехода или реализацией, ещё не
// перешедшей) читается без потерь, а сохраняется уже в формате Photon. Чужой формат — по-прежнему отказ.
func TestDecodeLegacyFormat(t *testing.T) {
	st := servertrust.State{Revoked: map[string]bool{fakeID(1): true}, TFloor: time.Date(2026, 10, 12, 1, 2, 3, 0, time.UTC)}
	cur := string(Encode(st, false))
	legacy := strings.Replace(cur, `"format":"`+Format+`"`, `"format":"`+LegacyFormat+`"`, 1)
	if legacy == cur {
		t.Fatal("подмена формата не удалась")
	}
	back, _, err := Decode([]byte(legacy))
	if err != nil || !back.Equal(st) {
		t.Fatalf("прежний формат: %v %+v", err, back)
	}
	if again := string(Encode(back, false)); again != cur {
		t.Fatalf("повторное сохранение не в формате Photon:\n%s", again)
	}
	for _, other := range []string{"photon-server-trust-state/2", "engram-server-trust-state/2", "server-trust-state/1", ""} {
		bad := strings.Replace(cur, `"format":"`+Format+`"`, `"format":"`+other+`"`, 1)
		if _, _, err := Decode([]byte(bad)); err == nil {
			t.Errorf("формат %q принят", other)
		}
	}
}
