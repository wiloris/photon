package dispatcher

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/servertrust"
)

// Свежесть статуса на рабочем пути (ADR-135, docs/server-trust-freshness.md §6) — настоящие QUIC и TCP,
// фальшивые серверы с листами тестовой PKI.

func v1(t *testing.T, p *tpki) []byte {
	return signedStatus(t, 1, time.Now().Add(-time.Hour), nil, p.R1, p.R2)
}

// Сервер отдаёт статус без делегирования и утверждения (как Bridge): клиент с ServerTrust не подключается,
// класс — untrusted_server, рабочее соединение не устанавливается вовсе.
func TestFresh_ServerWithoutFreshnessRefused(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status, b.noFresh = v1(t, p), true })
	d := trustDispatcher(t, p, addr)
	_, err := d.SendAction(211, []byte(`{}`))
	if !errors.Is(err, ErrTrustStale) || Classify(err) != ClassUntrustedServer {
		t.Fatalf("действие: %v (класс %v), want ErrTrustStale/untrusted_server", err, Classify(err))
	}
	if trust, action := b.counts(); trust == 0 || action != 0 {
		t.Fatalf("trust_status %d, action-соединений %d: статус должен быть запрошен, рабочее соединение — нет", trust, action)
	}
	if d.guard.state().Version != 1 {
		t.Fatal("статус без свежести не применён: отказ свежести не должен терять сам статус")
	}
}

// Отказ свежести на QUIC не переводит на TCP — ни для получения статуса, ни для рабочего соединения.
func TestFresh_StaleOnQUICDoesNotFallToTCP(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	leaf := p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1")
	q, addr := startTrustBridgeP(t, p, leaf)
	q.set(func(b *trustBridge) { b.status, b.noFresh = v1(t, p), true })
	tcp := startTCPBridgeP(t, p, leaf)
	tcp.set(func(b *trustBridge) { b.status = v1(t, p) }) // TCP отдал бы свежесть
	raw := `{"bridge":{"endpoint":"` + addr + `","session_token":"sid","tcp_port":` + tcp.port +
		`,"connect_timeout_ms":3000,"call_timeout_ms":3000,"route_timeout_ms":500,"tls":{"trust":` + p.trustJSON() + `}}}`
	cfg, err := ParseConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	cfg.TrustRefresh = time.Hour
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.SendAction(211, []byte(`{}`)); !errors.Is(err, ErrTrustStale) {
		t.Fatalf("действие: %v, want ErrTrustStale", err)
	}
	if n := tcp.rawAccepts.Load(); n != 0 {
		t.Fatalf("после отказа свежести клиент подключался к TCP-ступени %d раз", n)
	}
}

// Сеть недоступна целиком: это не отказ доверия — класс not_connected, а не untrusted_server.
func TestFresh_NetworkDownIsNotConnected(t *testing.T) {
	p := newPKI(t)
	raw := `{"bridge":{"endpoint":"127.0.0.1:` + closedUDPPort(t) + `","session_token":"sid","connect_timeout_ms":1500,"call_timeout_ms":1500,"route_timeout_ms":300,"tls":{"trust":` + p.trustJSON() + `}}}`
	cfg, err := ParseConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	_, err = d.SendAction(211, []byte(`{}`))
	if err == nil || errors.Is(err, ErrTrustStale) || (Classify(err) != ClassNotConnected && Classify(err) != ClassTimeout) {
		t.Fatalf("действие без сети: %v (класс %v), want not_connected or exhausted deadline", err, Classify(err))
	}
}

// Свежесть истекла, а новое утверждение не приходит: открытое соединение закрывается, новое не
// устанавливается.
func TestFresh_ExpiryClosesLiveConnections(t *testing.T) {
	p := newPKI(t)
	p.freshTTL = 3 * time.Second
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = v1(t, p) })
	cfg, err := ParseConfig([]byte(`{"bridge":{"endpoint":"` + addr + `","session_token":"sid","connect_timeout_ms":3000,"call_timeout_ms":3000,"tls":{"trust":` + p.trustJSON() + `}}}`))
	if err != nil {
		t.Fatal(err)
	}
	cfg.TrustRefresh = time.Hour // пробуждение — по истечению свежести, не по таймеру
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("действие при свежем статусе: %v", err)
	}
	if d.guard.liveConns() == 0 {
		t.Fatal("соединение не учтено")
	}
	b.set(func(b *trustBridge) { b.noFresh = true }) // trust-ops «перестал» выпускать утверждения
	deadline := time.Now().Add(10 * time.Second)
	for d.guard.liveConns() != 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if n := d.guard.liveConns(); n != 0 {
		t.Fatalf("после истечения свежести открыто %d соединений", n)
	}
	if _, err := d.SendAction(211, []byte(`{}`)); !errors.Is(err, ErrTrustStale) {
		t.Fatalf("действие после истечения: %v, want ErrTrustStale", err)
	}
	if _, action := b.counts(); action != 1 {
		t.Fatalf("action-соединений %d: после истечения новое установилось", action)
	}
}

// Ключ F отозван новым делегированием: утверждения F не принимаются, клиент не подключается.
func TestFresh_RevokedFreshKeyRefused(t *testing.T) {
	p := newPKI(t)
	fp := p.fresh(t)
	d2 := servertrust.EncodeDelegation(servertrust.Delegation{Version: 2, IssuedAt: time.Now().Add(-time.Minute), RevokedKeys: []string{fp.FK.KeyID}})
	env, err := servertrust.SignEnvelope(servertrust.DelegationType, d2, p.R2.key, p.R3.key)
	if err != nil {
		t.Fatal(err)
	}
	p.delegation = env
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = v1(t, p) })
	d := trustDispatcher(t, p, addr)
	if _, err := d.SendAction(211, []byte(`{}`)); !errors.Is(err, ErrTrustStale) {
		t.Fatalf("действие с отозванным F: %v, want ErrTrustStale", err)
	}
	d.guard.mu.Lock()
	revoked := d.guard.fs.Revoked[fp.FK.KeyID]
	d.guard.mu.Unlock()
	if !revoked {
		t.Fatal("отзыв F не применён")
	}
}

// Свежесть и делегирование переживают перезапуск: инстанс без сети к trust_status подключается по записанному
// утверждению, пока оно свежо.
func TestFresh_SurvivesRestart(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = v1(t, p) })
	db := filepath.Join(t.TempDir(), "photon.db")
	d1 := newInstance(t, persistCfg(t, p, addr, db, nil))
	if _, err := d1.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	d1.Close()
	b.set(func(b *trustBridge) { b.status = nil }) // статус больше не отдаётся
	d2 := newInstance(t, persistCfg(t, p, addr, db, nil))
	defer d2.Close()
	if err := d2.guard.freshErr(); err != nil {
		t.Fatalf("после перезапуска не свежо: %v", err)
	}
	if _, err := d2.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatalf("действие после перезапуска: %v", err)
	}
	_ = context.Background
}

// Отзыв ключа F, пришедший во время работы, закрывает открытые соединения сразу, не дожидаясь истечения
// утверждения: статус перестал быть свежим в момент применения делегирования.
func TestFresh_FreshKeyRevokedDuringSessionCloses(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	b, addr := startTrustBridgeP(t, p, p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1"))
	b.set(func(b *trustBridge) { b.status = v1(t, p) })
	d := trustDispatcher(t, p, addr)
	if _, err := d.SendAction(211, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if d.guard.liveConns() == 0 {
		t.Fatal("соединение не учтено")
	}
	// Фоновое получение после подключения (startTrustRefresh) должно завершиться до смены делегирования:
	// иначе соединения закрыл бы цикл (expire), и проверялся бы не путь применения делегирования.
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if trust, _ := b.counts(); trust >= 2 {
			break
		}
	}
	time.Sleep(100 * time.Millisecond)
	fp := p.fresh(t)
	d2 := servertrust.EncodeDelegation(servertrust.Delegation{Version: 2, IssuedAt: time.Now().Add(-time.Minute), RevokedKeys: []string{fp.FK.KeyID}})
	env, err := servertrust.SignEnvelope(servertrust.DelegationType, d2, p.R1.key, p.R3.key)
	if err != nil {
		t.Fatal(err)
	}
	p.setFresh(func(p *tpki) { p.delegation = env })
	if _, err := d.refreshTrust(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := d.guard.liveConns(); n != 0 {
		t.Fatalf("после отзыва F открыто %d соединений", n)
	}
}

// R-6 (ADR-137 п. 2): отказ аутентификации на QUIC — не недоступность: TCP-ступень не пробуется, действие не
// повторяется автоматически.
func TestLadder_AuthRejectionDoesNotFallToTCP(t *testing.T) {
	p := newPKI(t)
	now := time.Now()
	leaf := p.leaf(t, p.Ib, tOIDBridge, now.Add(-time.Hour), now.Add(48*time.Hour), "127.0.0.1")
	q, addr := startTrustBridgeP(t, p, leaf)
	q.set(func(b *trustBridge) { b.status = v1(t, p) })
	tcp := startTCPBridgeP(t, p, leaf)
	raw := `{"bridge":{"endpoint":"` + addr + `","session_token":"wrong","tcp_port":` + tcp.port +
		`,"connect_timeout_ms":3000,"call_timeout_ms":3000,"route_timeout_ms":500,"tls":{"trust":` + p.trustJSON() + `}}}`
	cfg, err := ParseConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	cfg.TrustRefresh = time.Hour
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	_, err = d.SendAction(211, []byte(`{}`))
	if err == nil || Classify(err) == ClassUntrustedServer {
		t.Fatalf("действие с неверным входом: %v (класс %v)", err, Classify(err))
	}
	if n := tcp.rawAccepts.Load(); n != 0 {
		t.Fatalf("после отказа аутентификации клиент подключался к TCP %d раз", n)
	}
}
