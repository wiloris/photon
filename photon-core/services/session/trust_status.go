package session

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// Режим trust_status (bridge-session.md §2.1, «Режим trust_status»; ADR «Доверие к серверу» ред. 11):
// подписанный status.dsse точки bridge по QUIC без сессии Mattermost. Отдельное соединение на запрос;
// TLS этого соединения проверяет транспорт вызывающего (ServerTrust) — здесь проверок доверия нет и быть
// не должно: подлинность статуса устанавливает servertrust.ApplyStatus (2 из 3 корней).

const (
	ModeTrustStatus   Mode = "trust_status"
	StatusTrustStatus      = "trust_status"

	// MaxTrustStatusBytes — предел файла статуса (как у Bridge и Android).
	MaxTrustStatusBytes = 64 * 1024
)

var (
	// ErrTrustStatusUnavailable — сервер ответил trust_status_unavailable: статуса нет.
	ErrTrustStatusUnavailable = errors.New("session: trust status unavailable")
	// ErrTrustStatusMalformed — ответ не по контракту (нет подтверждения режима, битый base64, размер).
	ErrTrustStatusMalformed = errors.New("session: malformed trust status answer")
)

// TrustBundle — ответ trust_status: статус и, если сервер их отдаёт, делегирование ключей свежести и
// утверждение свежести (ADR-134 п. 3, docs/server-trust-freshness.md §5). Отсутствующие поля — nil.
type TrustBundle struct {
	Status, Delegation, Freshness []byte
	// LeafNotBefore belongs to the TLS connection that returned these documents.
	LeafNotBefore time.Time
}

// FetchTrustStatus — FetchTrustBundle, только статус.
func FetchTrustStatus(ctx context.Context, tr ports.Transport, endpoint ports.Endpoint) ([]byte, error) {
	b, err := FetchTrustBundle(ctx, tr, endpoint)
	return b.Status, err
}

// FetchTrustBundle открывает соединение, запрашивает статус доверия и закрывает соединение. Возвращает
// байты документов как есть. Любая ошибка — «статус не получен»; решать по ней ничего нельзя. Подлинность
// документов устанавливает servertrust, не этот код.
func FetchTrustBundle(ctx context.Context, tr ports.Transport, endpoint ports.Endpoint) (TrustBundle, error) {
	return RetryExchange(ctx, func() (TrustBundle, bool, error) {
		bundle, err := fetchTrustBundle(ctx, tr, endpoint)
		return bundle, IsTransientExchange(err), err
	})
}

func fetchTrustBundle(ctx context.Context, tr ports.Transport, endpoint ports.Endpoint) (TrustBundle, error) {
	conn, err := tr.Connect(ctx, endpoint)
	if err != nil {
		return TrustBundle{}, fmt.Errorf("session: trust status: connect: %w", err)
	}
	defer conn.Close()
	// Порт не даёт дедлайнов на чтение: отмена ctx закрывает соединение и тем будит чтение.
	reply, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	defer context.AfterFunc(reply, func() { _ = conn.Close() })()
	failed := func(stage string, err error) (TrustBundle, error) {
		if reply.Err() != nil {
			err = reply.Err()
		}
		if ctx.Err() == nil && IsTransientExchange(err) {
			markRouteBroken(tr, endpoint, conn)
		}
		return TrustBundle{}, fmt.Errorf("session: trust status: %s: %w", stage, err)
	}

	st, err := conn.OpenStream(reply)
	if err != nil {
		return failed("open stream", err)
	}
	defer st.Close()
	var req bytes.Buffer
	enc := json.NewEncoder(&req)
	_ = enc.Encode(map[string]string{"session_token": ""})
	_ = enc.Encode(map[string]any{"mode": ModeTrustStatus, "protocol_version": ProtocolVersion})
	if _, err := st.Write(req.Bytes()); err != nil {
		return failed("write", err)
	}

	// base64 от 64 КиБ + обёртка JSON с запасом: превышение размера ловит проверка ниже (Malformed).
	var ack struct {
		OK    bool            `json:"ok"`
		Error string          `json:"error"`
		Data  json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(st, 3*(2*MaxTrustStatusBytes)+4096)).Decode(&ack); err != nil {
		return failed("read", err)
	}
	if !ack.OK {
		if ack.Error == "trust_status_unavailable" {
			return TrustBundle{}, ErrTrustStatusUnavailable
		}
		// Сервер до trust_status отвергает пустой токен: «unauthorized» — статус не получен.
		return TrustBundle{}, fmt.Errorf("%w: %s", ErrHandshakeRejected, ack.Error)
	}
	var data struct {
		Status     string `json:"status"`
		B64        string `json:"status_dsse_b64"`
		Delegation string `json:"delegation_dsse_b64"`
		Freshness  string `json:"freshness_dsse_b64"`
	}
	if err := json.Unmarshal(ack.Data, &data); err != nil {
		return TrustBundle{}, fmt.Errorf("%w: data: %v", ErrTrustStatusMalformed, err)
	}
	// В отличие от action/subscribe отсутствующее подтверждение — отказ: режим новый, старый сервер его
	// не знает, и молчание здесь не означает согласия.
	if data.Status != StatusTrustStatus {
		return TrustBundle{}, fmt.Errorf("%w: requested %q, server confirmed %q", ErrModeNotAccepted, ModeTrustStatus, data.Status)
	}
	var out TrustBundle
	if secured, ok := conn.(interface{ ConnectionState() tls.ConnectionState }); ok {
		if certs := secured.ConnectionState().PeerCertificates; len(certs) > 0 {
			out.LeafNotBefore = certs[0].NotBefore
		}
	}
	if out.Status, err = decodeDoc(data.B64, true); err != nil {
		return TrustBundle{}, fmt.Errorf("%w: status: %v", ErrTrustStatusMalformed, err)
	}
	if out.Delegation, err = decodeDoc(data.Delegation, false); err != nil {
		return TrustBundle{}, fmt.Errorf("%w: delegation: %v", ErrTrustStatusMalformed, err)
	}
	if out.Freshness, err = decodeDoc(data.Freshness, false); err != nil {
		return TrustBundle{}, fmt.Errorf("%w: freshness: %v", ErrTrustStatusMalformed, err)
	}
	return out, nil
}

// decodeDoc — base64 документа trust_status; пусто допустимо только для необязательного поля.
func decodeDoc(b64 string, required bool) ([]byte, error) {
	if b64 == "" && !required {
		return nil, nil
	}
	body, err := base64.StdEncoding.Strict().DecodeString(b64)
	if err != nil {
		return nil, fmt.Errorf("base64: %v", err)
	}
	if len(body) == 0 || len(body) > MaxTrustStatusBytes {
		return nil, fmt.Errorf("size %d", len(body))
	}
	return body, nil
}
