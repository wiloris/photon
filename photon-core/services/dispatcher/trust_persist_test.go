package dispatcher

import (
	"context"
	"encoding/base64"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	bboltadapter "github.com/wiloris/photon/photon-core/adapters/bbolt"
	"github.com/wiloris/photon/photon-core/servertrust"
	"github.com/wiloris/photon/photon-core/services/truststore"
)

// Хранение состояния доверия Core через перезапуск инстанса (ADR «Доверие к серверу» §4.7) на настоящем
// QUIC против фальшивого Bridge с ServerTrust-листом.

// persistCfg — конфигурация с storage (bbolt) и необязательным базовым статусом.
func persistCfg(t *testing.T, p *tpki, addr, dbPath string, baseline []byte) Config {
	t.Helper()
	trust := strings.TrimSuffix(p.trustJSON(), "}")
	trust = trust[:strings.LastIndex(trust, `,"state_path"`)] // состояние — в storage
	if baseline != nil {
		trust += `,"baseline_status_b64":"` + base64.StdEncoding.EncodeToString(baseline) + `"`
	}
	trust += "}"
	cfg, err := ParseConfig([]byte(`{"storage":{"path":"` + dbPath + `"},"bridge":{"endpoint":"` + addr + `","session_token":"sid","connect_timeout_ms":2000,"call_timeout_ms":2000,"tls":{"trust":` + trust + `}}}`))
	if err != nil {
		t.Fatal(err)
	}
	cfg.TrustRefresh = time.Hour
	return cfg
}

func newInstance(t *testing.T, cfg Config) *Dispatcher {
	t.Helper()
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// corruptStored пишет мусор в запись состояния закрытого инстанса.
func corruptStored(t *testing.T, dbPath string) {
	t.Helper()
	st, err := bboltadapter.New(dbPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := (truststore.StorageBackend{St: st}).Save([]byte("повреждено\n")); err != nil {
		t.Fatal(err)
	}
	st.Close(context.Background())
}

// Отзыв переживает перезапуск: второй инстанс отвергает лист под отозванным I_bridge уже на первом
// рукопожатии, хотя статуса на сервере больше нет.
func TestTrustPersist_RevocationSurvivesRestart(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = signedStatus(t, 2, now.Add(-time.Hour), []*tnode{p.Ib}, p.R1, p.R2) })
	db := filepath.Join(t.TempDir(), "photon.db")

	d1 := newInstance(t, persistCfg(t, p, addr, db, nil))
	// Статус v2 приходит до первого рабочего соединения (ADR-135), поэтому первое действие уже отвергнуто.
	if _, err := d1.SendAction(211, []byte(`{}`)); codeIn(err) != servertrust.CodeRevoked {
		t.Fatalf("первое действие под отозванным промежуточным: %v", err)
	}
	waitVersion(t, d1, 2)
	d1.Close()

	b.set(func(b *trustBridge) { b.status = nil; b.actionConns = 0 })
	d2 := newInstance(t, persistCfg(t, p, addr, db, nil))
	defer d2.Close()
	if st := d2.guard.state(); st.Version != 2 || !st.Revoked[servertrust.KeyID(p.Ib.cert)] {
		t.Fatalf("после перезапуска: %+v", st)
	}
	_, err := d2.SendAction(211, []byte(`{}`))
	if codeIn(err) != servertrust.CodeRevoked {
		t.Fatalf("после перезапуска лист под отозванным промежуточным: %v", err)
	}
	if _, action := b.counts(); action != 0 {
		t.Fatal("после перезапуска соединение под отозванным промежуточным установилось")
	}
}

// Повторное применение после перезапуска: тот же статус — replay, состояние не меняется ни в одном поле.
func TestTrustPersist_ReplayAfterRestart(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	v2 := signedStatus(t, 2, now.Add(-time.Hour), []*tnode{p.Ie}, p.R1, p.R2)
	b.set(func(b *trustBridge) { b.status = v2 })
	db := filepath.Join(t.TempDir(), "photon.db")
	d1 := newInstance(t, persistCfg(t, p, addr, db, nil))
	d1.SendAction(211, []byte(`{}`))
	applied := waitVersion(t, d1, 2)
	d1.Close()

	d2 := newInstance(t, persistCfg(t, p, addr, db, nil))
	defer d2.Close()
	res, err := d2.refreshTrust(context.Background())
	if err != nil || res.Outcome != servertrust.Replay {
		t.Fatalf("повтор после перезапуска: %q %v", res.Outcome, err)
	}
	if st := d2.guard.state(); !st.Equal(applied) {
		t.Fatalf("replay изменил состояние:\n%+v\n%+v", st, applied)
	}
}

// Повреждение хранилища → сброс к базовому (его отзыв действует сразу), reset_pending; статус по
// проверенному соединению возвращает отзывы и снимает признак.
func TestTrustPersist_CorruptionResetThenRecover(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	baseline := signedStatus(t, 1, now.Add(-48*time.Hour), []*tnode{p.IF}, p.R1, p.R3)
	v3 := signedStatus(t, 3, now.Add(-time.Hour), []*tnode{p.IF, p.Ie}, p.R2, p.R3)
	b.set(func(b *trustBridge) { b.status = v3 })
	db := filepath.Join(t.TempDir(), "photon.db")
	d1 := newInstance(t, persistCfg(t, p, addr, db, baseline))
	d1.SendAction(211, []byte(`{}`))
	waitVersion(t, d1, 3)
	d1.Close()

	corruptStored(t, db)
	d2 := newInstance(t, persistCfg(t, p, addr, db, baseline))
	defer d2.Close()
	st := d2.guard.state()
	if st.Version != 1 || !st.Revoked[servertrust.KeyID(p.IF.cert)] || st.Revoked[servertrust.KeyID(p.Ie.cert)] || !d2.guard.store.ResetPending() {
		t.Fatalf("после повреждения ожидался базовый v1 и reset_pending: %+v pending=%v", st, d2.guard.store.ResetPending())
	}
	d2.SendAction(211, []byte(`{}`))
	if st := waitVersion(t, d2, 3); !st.Revoked[servertrust.KeyID(p.Ie.cert)] || d2.guard.store.ResetPending() {
		t.Fatalf("восстановление: %+v pending=%v", st, d2.guard.store.ResetPending())
	}
}

// Сеть недоступна при восстановлении: состояние = базовое, reset_pending остаётся (и переживает
// перезапуск), отзыв базового действует, ничего не «восстанавливается» из сети.
func TestTrustPersist_NetworkDownDuringRecovery(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	baseline := signedStatus(t, 1, now.Add(-48*time.Hour), []*tnode{p.Ie}, p.R1, p.R3)
	db := filepath.Join(t.TempDir(), "photon.db")
	d0 := newInstance(t, persistCfg(t, p, "127.0.0.1:9", db, baseline))
	d0.Close()
	corruptStored(t, db)

	cfg := persistCfg(t, p, "127.0.0.1:9", db, baseline)
	cfg.ConnectTimeout = 300 * time.Millisecond
	d := newInstance(t, cfg)
	if _, err := d.SendAction(211, []byte(`{}`)); err == nil {
		t.Fatal("сеть недоступна, а действие прошло")
	}
	if _, err := d.refreshTrust(context.Background()); err == nil {
		t.Fatal("сеть недоступна, а статус «получен»")
	}
	st := d.guard.state()
	if st.Version != 1 || !st.Revoked[servertrust.KeyID(p.Ie.cert)] || !d.guard.store.ResetPending() {
		t.Fatalf("при недоступной сети: %+v pending=%v", st, d.guard.store.ResetPending())
	}
	d.Close()
	d2 := newInstance(t, persistCfg(t, p, "127.0.0.1:9", db, baseline))
	defer d2.Close()
	if !d2.guard.store.ResetPending() {
		t.Fatal("reset_pending не пережил перезапуск")
	}
}

// Небезопасного отката нет: trust без места для состояния, неприменимый базовый, подставленное
// хранилище без namespace — ошибки, а не инстанс с состоянием в памяти.
func TestTrustPersist_NoUnsafeFallback(t *testing.T) {
	p := newPKI(t)
	noState := strings.TrimSuffix(p.trustJSON(), "}")
	noState = noState[:strings.LastIndex(noState, `,"state_path"`)] + "}"
	if _, err := ParseConfig([]byte(`{"bridge":{"endpoint":"127.0.0.1:4443","tls":{"trust":` + noState + `}}}`)); err == nil || !strings.Contains(err.Error(), "негде хранить") {
		t.Fatalf("trust без места для состояния: %v", err)
	}
	if _, err := ParseConfig([]byte(`{"storage":{"path":"/tmp/x.db"},"bridge":{"endpoint":"127.0.0.1:4443","tls":{"trust":` + p.trustJSON() + `}}}`)); err == nil || !strings.Contains(err.Error(), "неоднозначно") {
		t.Fatalf("storage и state_path вместе: %v", err)
	}
	one := signedStatus(t, 1, time.Now().Add(-time.Hour), nil, p.R1) // один корень
	bad := strings.TrimSuffix(p.trustJSON(), "}") + `,"baseline_status_b64":"` + base64.StdEncoding.EncodeToString(one) + `"}`
	if _, err := ParseConfig([]byte(`{"bridge":{"endpoint":"127.0.0.1:4443","tls":{"trust":` + bad + `}}}`)); err == nil || !strings.Contains(err.Error(), "не применим") {
		t.Fatalf("неприменимый базовый статус: %v", err)
	}
	notB64 := strings.TrimSuffix(p.trustJSON(), "}") + `,"baseline_status_b64":"!!"}`
	if _, err := ParseConfig([]byte(`{"bridge":{"endpoint":"127.0.0.1:4443","tls":{"trust":` + notB64 + `}}}`)); err == nil {
		t.Fatal("базовый статус не base64 принят")
	}
	rel := strings.Replace(p.trustJSON(), p.statePath, "state.json", 1)
	if _, err := ParseConfig([]byte(`{"bridge":{"endpoint":"127.0.0.1:4443","tls":{"trust":` + rel + `}}}`)); err == nil {
		t.Fatal("относительный state_path принят")
	}
	// Подставленное хранилище без namespace состояния — New отказывает.
	cfg, err := ParseConfig([]byte(`{"bridge":{"endpoint":"127.0.0.1:4443","tls":{"trust":` + p.trustJSON() + `}}}`))
	if err != nil {
		t.Fatal(err)
	}
	st, err := bboltadapter.New(filepath.Join(t.TempDir(), "x.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close(context.Background())
	cfg.Storage = st
	if _, err := New(cfg); err == nil {
		t.Fatal("хранилище без namespace принято")
	} else if !errors.Is(err, ErrStorageUnavailable) && !strings.Contains(err.Error(), "namespace") && !strings.Contains(err.Error(), "truststore") {
		t.Fatalf("ошибка без причины: %v", err)
	}
}

// После сброса сервер отдаёт тот же статус, что в сборке (replay): статус получен — признак снимается,
// состояние не меняется.
func TestTrustPersist_ReplayClearsResetPending(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	baseline := signedStatus(t, 1, now.Add(-48*time.Hour), []*tnode{p.IF}, p.R1, p.R3)
	db := filepath.Join(t.TempDir(), "photon.db")
	newInstance(t, persistCfg(t, p, addr, db, baseline)).Close()
	corruptStored(t, db)
	b.set(func(b *trustBridge) { b.status = baseline })
	d := newInstance(t, persistCfg(t, p, addr, db, baseline))
	defer d.Close()
	before := d.guard.state()
	if !d.guard.store.ResetPending() {
		t.Fatal("нет признака сброса")
	}
	res, err := d.refreshTrust(context.Background())
	if err != nil || res.Outcome != servertrust.Replay {
		t.Fatalf("%q %v", res.Outcome, err)
	}
	// Статусное соединение само поднимает t_floor до notBefore листа (§4.6) — законно; остальное — нет.
	after := d.guard.state()
	leafNB := now.Add(-time.Hour).Truncate(time.Second)
	sameRest := after.Version == before.Version && string(after.Payload) == string(before.Payload) &&
		len(after.Revoked) == len(before.Revoked) && after.Revoked[servertrust.KeyID(p.IF.cert)]
	if d.guard.store.ResetPending() || !sameRest || after.TFloor.Before(leafNB.Add(-time.Second)) {
		t.Fatalf("replay: pending=%v, %+v → %+v", d.guard.store.ResetPending(), before, after)
	}
}
