package dispatcher

import (
	"testing"
	"time"
)

// Обнаружение мёртвого соединения подписки (вариант A, 2026-11-19): keep-alive 5 с, срок 15 с; QUIC объявляет срок
// простоя 15 с, TCP выставляет TCP_USER_TIMEOUT 10 с (неподтверждённый PING, отправленный через ≤5 с после
// зависания, обрывает соединение не позже 15 с).
func TestLivenessDefaultsReachTransports(t *testing.T) {
	cfg := Config{}.withDefaults()
	if cfg.KeepAlive != 5*time.Second || cfg.Liveness != 15*time.Second {
		t.Fatalf("умолчания: keep-alive %v, срок %v — ожидалось 5 с и 15 с", cfg.KeepAlive, cfg.Liveness)
	}
	q := quicConfig(cfg, nil, time.Second)
	if q.KeepAlivePeriod != 5*time.Second || q.MaxIdleTimeout != 15*time.Second {
		t.Fatalf("QUIC: keep-alive %v, срок простоя %v", q.KeepAlivePeriod, q.MaxIdleTimeout)
	}
	l := tcpLimits(cfg)
	if l.KeepAlive != 5*time.Second || l.UserTimeout != 10*time.Second {
		t.Fatalf("TCP: keep-alive %v, TCP_USER_TIMEOUT %v", l.KeepAlive, l.UserTimeout)
	}
}
