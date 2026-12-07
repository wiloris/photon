package dispatcher

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/wiloris/photon/photon-core/servertrust"
	"github.com/wiloris/photon/photon-core/services/session"
)

// Получение статуса доверия Core по QUIC-режиму trust_status (ADR ред. 11 §11.2; bridge-session.md §2.1)
// против фальшивого Bridge на настоящем QUIC с ServerTrust-листом. Статусы подписаны тестовыми корнями.

// ── статусы ─────────────────────────────────────────────────────────────

func signedStatus(t *testing.T, version int, issued time.Time, revoked []*tnode, signers ...*tnode) []byte {
	t.Helper()
	ids := []string{}
	for _, r := range revoked {
		ids = append(ids, servertrust.KeyID(r.cert))
	}
	sort.Strings(ids)
	rb, _ := json.Marshal(ids)
	payload := []byte(fmt.Sprintf(`{"version":%d,"issued_at":%q,"revoked_intermediates":%s,"distrusted_roots":[]}`,
		version, issued.UTC().Truncate(time.Second).Format(time.RFC3339), rb))
	digest := sha256.Sum256(servertrust.PAE(servertrust.PayloadType, payload))
	type sig struct {
		KeyID string `json:"keyid"`
		Sig   string `json:"sig"`
	}
	var sigs []sig
	for _, s := range signers {
		der, err := ecdsa.SignASN1(rand.Reader, s.key, digest[:])
		if err != nil {
			t.Fatal(err)
		}
		sigs = append(sigs, sig{servertrust.KeyID(s.cert), base64.StdEncoding.EncodeToString(der)})
	}
	env, _ := json.Marshal(map[string]any{"payloadType": servertrust.PayloadType, "payload": base64.StdEncoding.EncodeToString(payload), "signatures": sigs})
	return env
}

// ── фальшивый Bridge ────────────────────────────────────────────────────

type trustBridge struct {
	mu          sync.Mutex
	status      []byte // nil — trust_status_unavailable
	rawAnswer   []byte // не nil — ответ на trust_status как есть (испытание формы ответа)
	oldServer   bool   // поведение Bridge до trust_status: пустой токен — unauthorized
	trustCalls  int
	actionConns int
	// p — тестовая PKI: с ней ответ trust_status несёт делегирование и свежесть о статусе (ADR-135);
	// noFresh — сервер их не отдаёт (как Bridge).
	p       *tpki
	t       *testing.T
	noFresh bool
}

// trustData — data ответа trust_status: статус и, если сервер «знает» свежесть, делегирование и утверждение.
func (b *trustBridge) trustData(status []byte) map[string]string {
	data := map[string]string{"status": "trust_status", "status_dsse_b64": base64.StdEncoding.EncodeToString(status)}
	b.mu.Lock()
	p, t, no := b.p, b.t, b.noFresh
	b.mu.Unlock()
	if p != nil && !no {
		del, ttl := p.fresh(t).Delegation, 2*24*time.Hour
		if d, tt := p.freshDocs(); d != nil || tt > 0 {
			if d != nil {
				del = d
			}
			if tt > 0 {
				ttl = tt
			}
		}
		data["delegation_dsse_b64"] = base64.StdEncoding.EncodeToString(del)
		if f := p.freshnessFor(t, status, ttl); f != nil {
			data["freshness_dsse_b64"] = base64.StdEncoding.EncodeToString(f)
		}
	}
	return data
}

func (b *trustBridge) set(f func(*trustBridge)) { b.mu.Lock(); f(b); b.mu.Unlock() }
func (b *trustBridge) counts() (trust, action int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.trustCalls, b.actionConns
}

func startTrustBridge(t *testing.T, cert tls.Certificate) (*trustBridge, string) {
	return startTrustBridgeAt(t, cert, "127.0.0.1:0")
}

// startTrustBridgeAt — фальшивый Bridge на QUIC по адресу listen.
func startTrustBridgeAt(t *testing.T, cert tls.Certificate, listen string) (*trustBridge, string) {
	t.Helper()
	b := &trustBridge{}
	ln, err := quicgo.ListenAddr(listen, &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"photon-quic-v1"}, MinVersion: tls.VersionTLS13}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept(context.Background())
			if err != nil {
				return
			}
			go b.handle(c)
		}
	}()
	return b, ln.Addr().String()
}

func (b *trustBridge) handle(c quicgo.Connection) {
	st, err := c.AcceptStream(context.Background())
	if err != nil {
		return
	}
	dec := json.NewDecoder(st)
	var auth struct {
		Token string `json:"session_token"`
	}
	var mode struct {
		Mode string `json:"mode"`
	}
	if dec.Decode(&auth) != nil || dec.Decode(&mode) != nil {
		c.CloseWithError(0, "")
		return
	}
	enc := json.NewEncoder(st)
	b.mu.Lock()
	old, status, raw := b.oldServer, b.status, b.rawAnswer
	b.mu.Unlock()
	switch {
	case auth.Token == "" && mode.Mode == "trust_status" && !old:
		b.set(func(b *trustBridge) { b.trustCalls++ })
		switch {
		case raw != nil:
			_, _ = st.Write(raw)
		case status == nil:
			_ = enc.Encode(map[string]any{"ok": false, "error": "trust_status_unavailable"})
		default:
			_ = enc.Encode(map[string]any{"ok": true, "data": b.trustData(status)})
		}
		st.Close()
		select {
		case <-c.Context().Done():
		case <-time.After(time.Second):
		}
		c.CloseWithError(0, "")
	case auth.Token == "sid" && mode.Mode == "action":
		b.set(func(b *trustBridge) { b.actionConns++ })
		_ = enc.Encode(map[string]any{"ok": true, "data": map[string]string{"status": "ready"}})
		st.Close()
		for {
			s, err := c.AcceptStream(context.Background())
			if err != nil {
				return
			}
			go func() {
				d := json.NewDecoder(s)
				var h, p json.RawMessage
				if d.Decode(&h) == nil && d.Decode(&p) == nil {
					_ = json.NewEncoder(s).Encode(map[string]any{"ok": true, "data": map[string]string{}})
				}
				s.Close()
			}()
		}
	default:
		_ = enc.Encode(map[string]any{"ok": false, "error": "unauthorized"})
		st.Close()
		time.Sleep(200 * time.Millisecond)
		c.CloseWithError(0, "")
	}
}

// ── стенд Core ──────────────────────────────────────────────────────────

func trustDispatcher(t *testing.T, p *tpki, addr string) *Dispatcher {
	t.Helper()
	cfg, err := ParseConfig([]byte(`{"bridge":{"endpoint":"` + addr + `","session_token":"sid","connect_timeout_ms":3000,"call_timeout_ms":3000,"tls":{"trust":` + p.trustJSON() + `}}}`))
	if err != nil {
		t.Fatal(err)
	}
	cfg.TrustRefresh = time.Hour // в тестах — только получение после подключения и явные вызовы
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func waitVersion(t *testing.T, d *Dispatcher, v uint64) servertrust.State {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if st := d.guard.state(); st.Version == v {
			return st
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("версия статуса %d не достигнута: %+v", v, d.guard.state())
	return servertrust.State{}
}

func codeIn(err error) string {
	var ce *servertrust.ChainError
	if errors.As(err, &ce) {
		return ce.Code
	}
	if err != nil {
		for _, c := range []string{servertrust.CodeRevoked, servertrust.CodeUntrusted, servertrust.CodePolicy} {
			if strings.Contains(err.Error(), c) {
				return c
			}
		}
	}
	return fmt.Sprint(err)
}

// ── тесты ───────────────────────────────────────────────────────────────

// Восстановление: инстанс работает по статусу v1, затем приходит v2 (2 из 3), отзывающий ТЕКУЩИЙ
// промежуточный I_bridge: применён, открытое соединение прервано, переподключение отвергнуто revoked. (До
// ADR-135 первое соединение проверялось по пустому состоянию; теперь без свежего статуса соединения нет вовсе,
// поэтому v1 приходит до первого действия.) U — notBefore листа
// статусного рукопожатия + 24 ч: issued_at в будущем (≤ T+24 ч) даёт t_floor ровно U.
func TestTrustStatus_RecoveryRevokesCurrentIntermediate(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	nb := now.Add(-2 * time.Hour).Truncate(time.Second)
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, nb, now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = signedStatus(t, 1, now.Add(-time.Hour), nil, p.R1, p.R2) })
	d := trustDispatcher(t, p, addr)

	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("первое действие по статусу v1: %v", err)
	}
	b.set(func(b *trustBridge) { b.status = signedStatus(t, 2, now.Add(23*time.Hour), []*tnode{p.Ib}, p.R1, p.R2) })
	if _, err := d.refreshTrust(context.Background()); err != nil && codeIn(err) != servertrust.CodeRevoked {
		t.Fatal(err)
	}
	st := waitVersion(t, d, 2)
	if !st.Revoked[servertrust.KeyID(p.Ib.cert)] {
		t.Fatalf("отзыв не применён: %+v", st)
	}
	if want := nb.Add(24 * time.Hour); !st.TFloor.Equal(want) {
		t.Fatalf("t_floor = %v, ожидалось U = notBefore листа + 24 ч = %v", st.TFloor, want)
	}
	// Соединение прервано; переподключение — проверка по новому состоянию.
	deadline := time.Now().Add(5 * time.Second)
	var err error
	for time.Now().Before(deadline) {
		if _, err = d.SendAction(211, []byte(`{}`)); err != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if codeIn(err) != servertrust.CodeRevoked {
		t.Fatalf("после отзыва действие: %v, ожидался отказ revoked", err)
	}
	if _, action := b.counts(); action != 1 {
		t.Fatalf("action-соединений %d: после отзыва новое соединение не должно было установиться", action)
	}
}

// Отвергнутые статусы ни в одном поле состояние не меняют и соединения не рвут.
func TestTrustStatus_RejectedLeaveStateUnchanged(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	d := trustDispatcher(t, p, addr)
	freshen(t, d, p) // статуса на сервере нет: свежесть — из тестовой PKI
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // первое получение (статуса нет) завершилось
	before := d.guard.state()
	for _, c := range []struct {
		name string
		env  []byte
		want servertrust.Outcome
	}{
		{"один корень", signedStatus(t, 2, now, []*tnode{p.Ib}, p.R1), "status:5"},
		{"второй — чужой корень", signedStatus(t, 2, now, []*tnode{p.Ib}, p.R1, p.RF), "status:5"},
		{"дважды один корень", signedStatus(t, 2, now, []*tnode{p.Ib}, p.R2, p.R2), "status:5"},
		{"не конверт", []byte(`{"x":1}`), "status:1"},
		{"дата за T+24 ч", signedStatus(t, 2, now.Add(26*time.Hour), []*tnode{p.Ib}, p.R1, p.R2), "status:3"},
	} {
		t.Run(c.name, func(t *testing.T) {
			b.set(func(b *trustBridge) { b.status = c.env })
			res, err := d.refreshTrust(context.Background())
			if err != nil || res.Outcome != c.want {
				t.Fatalf("исход %q (%v), ожидался %q", res.Outcome, err, c.want)
			}
			if st := d.guard.state(); !st.Equal(before) || !st.TFloor.Equal(before.TFloor) {
				t.Fatalf("отвергнутый статус изменил состояние: %+v → %+v", before, st)
			}
		})
	}
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("соединение не должно было прерваться: %v", err)
	}
	if _, action := b.counts(); action != 1 {
		t.Fatalf("action-соединений %d — отвергнутые статусы прервали соединение", action)
	}
}

// replay, stale, conflict — §6 шаг 6: состояние не меняется, соединения не рвутся.
func TestTrustStatus_ReplayStaleConflict(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	v3 := signedStatus(t, 3, now.Add(-time.Hour), []*tnode{p.Ie}, p.R1, p.R2)
	b.set(func(b *trustBridge) { b.status = v3 })
	d := trustDispatcher(t, p, addr)
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	applied := waitVersion(t, d, 3)
	for _, c := range []struct {
		name string
		env  []byte
		want servertrust.Outcome
	}{
		{"replay", v3, servertrust.Replay},
		{"stale", signedStatus(t, 2, now.Add(-2*time.Hour), nil, p.R2, p.R3), servertrust.Stale},
		{"conflict", signedStatus(t, 3, now.Add(-time.Hour), nil, p.R2, p.R3), servertrust.Conflict},
	} {
		t.Run(c.name, func(t *testing.T) {
			b.set(func(b *trustBridge) { b.status = c.env })
			res, err := d.refreshTrust(context.Background())
			if err != nil || res.Outcome != c.want {
				t.Fatalf("исход %q (%v), ожидался %q", res.Outcome, err, c.want)
			}
			if st := d.guard.state(); !st.Equal(applied) {
				t.Fatalf("%s изменил состояние", c.name)
			}
		})
	}
	if _, action := b.counts(); action != 1 {
		t.Fatalf("action-соединений %d — повторы прервали соединение", action)
	}
}

// Статус не получен — состояние не меняется: статуса нет, старый Bridge, сеть недоступна, и — главное —
// статусное соединение под отозванным промежуточным отвергается ДО запроса (fail closed).
func TestTrustStatus_NotObtainedLeavesStateUnchanged(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	d := trustDispatcher(t, p, addr)

	_, err := d.refreshTrust(context.Background())
	if !errors.Is(err, session.ErrTrustStatusUnavailable) {
		t.Fatalf("статуса нет: %v", err)
	}
	b.set(func(b *trustBridge) { b.oldServer = true; b.status = signedStatus(t, 2, now, nil, p.R1, p.R2) })
	if _, err := d.refreshTrust(context.Background()); !errors.Is(err, session.ErrHandshakeRejected) {
		t.Fatalf("старый Bridge: %v", err)
	}
	if st := d.guard.state(); st.Version != 0 {
		t.Fatalf("состояние изменилось: %+v", st)
	}

	// Промежуточный текущего листа отозван в текущем состоянии: статусное соединение не устанавливается.
	b.set(func(b *trustBridge) { b.oldServer = false; b.trustCalls = 0 })
	st := d.guard.state()
	st.Revoked = map[string]bool{servertrust.KeyID(p.Ib.cert): true}
	d.guard.setState(st)
	_, err = d.refreshTrust(context.Background())
	if codeIn(err) != servertrust.CodeRevoked {
		t.Fatalf("статусное соединение под отозванным промежуточным: %v", err)
	}
	if trust, _ := b.counts(); trust != 0 {
		t.Fatalf("запрос статуса дошёл до сервера (%d) через отвергнутое соединение", trust)
	}

	// Сервера нет: ошибка сети, состояние не меняется.
	d2cfg := d.cfg
	d2cfg.Endpoint = "127.0.0.1:9"
	d2cfg.ConnectTimeout = 500 * time.Millisecond
	d2 := &Dispatcher{cfg: d2cfg, guard: newTrustGuard(d.cfg.TLS.Trust)}
	if _, err := d2.refreshTrust(context.Background()); err == nil {
		t.Fatal("сеть недоступна, а статус «получен»")
	}
	if d2.guard.state().Version != 0 {
		t.Fatal("сбой сети изменил состояние")
	}
}

// Форма ответа: подтверждение режима обязательно; base64 и размер — строго.
func TestTrustStatus_MalformedAnswers(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	d := trustDispatcher(t, p, addr)
	big := base64.StdEncoding.EncodeToString(make([]byte, session.MaxTrustStatusBytes+1))
	for _, c := range []struct {
		name, raw string
		want      error
	}{
		{"нет status", `{"ok":true,"data":{"status_dsse_b64":"eA=="}}`, session.ErrModeNotAccepted},
		{"status ready", `{"ok":true,"data":{"status":"ready","status_dsse_b64":"eA=="}}`, session.ErrModeNotAccepted},
		{"битый base64", `{"ok":true,"data":{"status":"trust_status","status_dsse_b64":"!!"}}`, session.ErrTrustStatusMalformed},
		{"пусто", `{"ok":true,"data":{"status":"trust_status","status_dsse_b64":""}}`, session.ErrTrustStatusMalformed},
		{"больше 64 КиБ", `{"ok":true,"data":{"status":"trust_status","status_dsse_b64":"` + big + `"}}`, session.ErrTrustStatusMalformed},
		{"data не объект", `{"ok":true,"data":[1]}`, session.ErrTrustStatusMalformed},
	} {
		t.Run(c.name, func(t *testing.T) {
			b.set(func(b *trustBridge) { b.rawAnswer = []byte(c.raw + "\n") })
			if _, err := d.refreshTrust(context.Background()); !errors.Is(err, c.want) {
				t.Fatalf("получено %v, ожидалось %v", err, c.want)
			}
			if d.guard.state().Version != 0 {
				t.Fatal("состояние изменилось")
			}
		})
	}
}

// Вход отвергнут (сессии нет), TLS проверен — статус всё равно получается: trust_status сессии не
// требует. Иначе клиент без входа никогда не узнал бы об отзыве.
func TestTrustStatus_ObtainedWithoutValidSession(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = signedStatus(t, 2, now.Add(-time.Hour), []*tnode{p.Ie}, p.R1, p.R3) })
	cfg, err := ParseConfig([]byte(`{"bridge":{"endpoint":"` + addr + `","session_token":"not-a-session","connect_timeout_ms":3000,"tls":{"trust":` + p.trustJSON() + `}}}`))
	if err != nil {
		t.Fatal(err)
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.SendAction(211, []byte(`{}`)); !errors.Is(err, session.ErrHandshakeRejected) {
		t.Fatalf("вход: %v", err)
	}
	if st := waitVersion(t, d, 2); !st.Revoked[servertrust.KeyID(p.Ie.cert)] {
		t.Fatalf("отзыв не применён: %+v", st)
	}
}
