package enrollment

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// jwt — токен вида JWT с claims nonce и exp (подпись не нужна: её проверяет сервер).
func jwt(nonce string, exp time.Time) string {
	p, _ := json.Marshal(map[string]any{"nonce": nonce, "exp": exp.Unix(), "sub": "s"})
	return "h." + base64.RawURLEncoding.EncodeToString(p) + ".s"
}

func TestCheckToken(t *testing.T) {
	now := time.Now()
	if err := checkToken(jwt("n", now.Add(time.Hour)), "n", now); err != nil {
		t.Fatal(err)
	}
	for name, tok := range map[string]string{
		"чужой nonce": jwt("x", now.Add(time.Hour)), "истёк": jwt("n", now.Add(-time.Second)), "не JWT": "abc",
	} {
		if err := checkToken(tok, "n", now); !errors.Is(err, ErrNonceMismatch) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// ADR-069: создание ключа явное, существующий не заменяется; права 0600.
func TestCreateDeviceKey(t *testing.T) {
	p := filepath.Join(t.TempDir(), "device.key")
	if _, err := CreateDeviceKey(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(p)
	if _, err := CreateDeviceKey(context.Background(), p); !errors.Is(err, ErrKeyExists) {
		t.Fatalf("повторное создание: %v", err)
	}
	after, _ := os.ReadFile(p)
	if string(before) != string(after) {
		t.Fatal("существующий ключ заменён")
	}
	if st, _ := os.Stat(p); st.Mode().Perm() != 0o600 {
		t.Fatalf("права %v", st.Mode().Perm())
	}
}

// fakeCore — инстанс: состояние регистрации и счётчик вызовов; lose830 — ответ 830 теряется после исполнения.
type fakeCore struct {
	mu      sync.Mutex
	status  string
	calls   map[int32]int
	lose830 bool
}

func (f *fakeCore) SendActionContext(_ context.Context, a int32, p []byte) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls = map[int32]int{}
	}
	f.calls[a]++
	ok := func(d any) ([]byte, error) {
		b, _ := json.Marshal(map[string]any{"ok": true, "data": d})
		return b, nil
	}
	switch a {
	case actionEnrollStatus:
		if f.status == StatusEnrolled {
			return ok(map[string]string{"status": f.status, "device_id": "d", "photon_id": "1"})
		}
		return ok(map[string]string{"status": f.status})
	case actionEnrollChallenge:
		return ok(map[string]string{"challenge": "Y2g=", "nonce": "N", "recovery_proof": "1", "recovery_finalize": "1"})
	case actionEnroll:
		var req struct{ IDToken, Challenge string }
		_ = json.Unmarshal(p, &req)
		if req.Challenge != "Y2g=" {
			b, _ := json.Marshal(map[string]any{"ok": false, "error": "challenge_invalid"})
			return b, nil
		}
		f.status = StatusEnrolled
		if f.lose830 {
			return nil, errors.New("connection lost")
		}
		return ok(map[string]string{"status": StatusEnrolled, "photon_id": "1", "device_id": "d"})
	}
	return nil, fmt.Errorf("неожиданное действие %d", a)
}

type idp struct {
	mu    sync.Mutex
	nonce string
	n     int
}

func (i *idp) IDToken(_ context.Context, nonce string) (string, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.n++
	if i.nonce != "" {
		nonce = i.nonce
	}
	return jwt(nonce, time.Now().Add(time.Hour)), nil
}

// Ответ 830 потерян после исполнения: исход выясняется 832 — повторной регистрации и второго входа у IdP нет.
func TestUncertainOutcomeResolvedByStatus(t *testing.T) {
	c := &fakeCore{status: StatusNone, lose830: true}
	i := &idp{}
	e := &Enroller{C: c, IDP: i, Name: "n"}
	st, err := e.Enroll(context.Background())
	if err != nil || st.Status != StatusEnrolled {
		t.Fatalf("Enroll: %+v %v", st, err)
	}
	if c.calls[actionEnroll] != 1 || c.calls[actionEnrollChallenge] != 1 || i.n != 1 {
		t.Fatalf("повтор вслепую: 830=%d 831=%d IdP=%d", c.calls[actionEnroll], c.calls[actionEnrollChallenge], i.n)
	}
	// Уже зарегистрирован — ни challenge, ни IdP.
	if st, _ := e.Recover(context.Background()); st.Status != StatusEnrolled || c.calls[actionEnrollChallenge] != 1 || i.n != 1 {
		t.Fatal("восстановление зарегистрированного ключа")
	}
}

// Не тот nonce от платформы — токен не уходит на сервер.
func TestWrongNonceNotSent(t *testing.T) {
	c := &fakeCore{status: StatusNone}
	e := &Enroller{C: c, IDP: &idp{nonce: "чужой"}}
	if _, err := e.Enroll(context.Background()); !errors.Is(err, ErrNonceMismatch) {
		t.Fatalf("Enroll: %v", err)
	}
	if c.calls[actionEnroll] != 0 {
		t.Fatal("токен с чужим nonce отправлен")
	}
}

// Параллельные Recover одного клиента — одно восстановление.
func TestParallelRecoverSingleFlight(t *testing.T) {
	c := &fakeCore{status: StatusNone}
	i := &idp{}
	e := &Enroller{C: c, IDP: i}
	var wg sync.WaitGroup
	for k := 0; k < 8; k++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = e.Recover(context.Background()) }()
	}
	wg.Wait()
	if c.calls[actionEnroll] != 1 || i.n != 1 {
		t.Fatalf("восстановлений: %d, входов у IdP: %d", c.calls[actionEnroll], i.n)
	}
}
