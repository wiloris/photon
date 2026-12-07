// Package quic реализует ports.Transport поверх QUIC (quic-go).
//
// Аудит границы (ADR-011): порт ports.Transport не знает слова "QUIC" —
// вся специфика протокола (TLS-конфигурация, ALPN, keep-alive,
// datagram-режим) инкапсулирована здесь. Порт заморожен (ADR-020),
// адаптер подстраивается под него, а не наоборот.
package quic

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/wiloris/photon/photon-core/internal/nettrace"
	"github.com/wiloris/photon/photon-core/ports"
)

// ALPN, объявляемый при handshake. Значение совпадает с тем, что уже
// использует photon-quic-bridge ("photon-quic-v1") — иначе клиент и
// сервер не договорятся о протоколе.
const defaultALPN = "photon-quic-v1"

// Config — параметры адаптера. Все поля опциональны: нулевой Config
// даёт рабочие значения по умолчанию.
type Config struct {
	// TLSConfig — если nil, используется минимальный конфиг с
	// defaultALPN. InsecureSkipVerify НЕ включается по умолчанию:
	// отключение проверки сертификата должно быть явным решением
	// вызывающего, а не тихим поведением адаптера.
	TLSConfig *tls.Config

	// HandshakeTimeout — предел на установление соединения.
	// 0 означает значение по умолчанию quic-go.
	HandshakeTimeout time.Duration

	// KeepAlivePeriod — период keep-alive пакетов. 0 отключает.
	KeepAlivePeriod time.Duration
	// MaxIdleTimeout — объявляемый срок простоя соединения (действует меньший из двух сторон). 0 — значение
	// quic-go по умолчанию (30 с).
	MaxIdleTimeout time.Duration
}

// Transport реализует ports.Transport поверх QUIC.
type Transport struct {
	tlsConf  *tls.Config
	quicConf *quicgo.Config

	mu     sync.Mutex
	closed bool
}

var _ ports.Transport = (*Transport)(nil)

// New создаёт QUIC-транспорт.
func New(cfg Config) *Transport {
	tlsConf := cfg.TLSConfig
	if tlsConf == nil {
		tlsConf = &tls.Config{NextProtos: []string{defaultALPN}}
	} else if len(tlsConf.NextProtos) == 0 {
		// Клонируем, чтобы не мутировать переданный вызывающим конфиг —
		// он может использоваться и в других местах.
		tlsConf = tlsConf.Clone()
		tlsConf.NextProtos = []string{defaultALPN}
	}

	quicConf := &quicgo.Config{
		HandshakeIdleTimeout: cfg.HandshakeTimeout,
		KeepAlivePeriod:      cfg.KeepAlivePeriod,
		MaxIdleTimeout:       cfg.MaxIdleTimeout,
		InitialPacketSize:    1200, // QUIC minimum; path MTU discovery still runs after the handshake.
	}

	return &Transport{tlsConf: tlsConf, quicConf: quicConf}
}

// Connect — см. ports.Transport.
func (t *Transport) Connect(ctx context.Context, endpoint ports.Endpoint) (ports.Connection, error) {
	t.mu.Lock()
	closed := t.closed
	t.mu.Unlock()
	if closed {
		return nil, errors.New("quic: transport is closed")
	}

	// Свой сокет и свой quic.Transport на каждое соединение — как DialAddr (сокет на соединение), но не
	// одноразовый транспорт DialAddr: тот работает с connection ID НУЛЕВОЙ длины (quic-go transport.go,
	// isSingleUse), и quic-go направляет пакет stateless reset в само соединение, не расшифровывает и
	// отбрасывает, не сверяя токен (отступление от RFC 9000 §10.3.1). Итог: после аварийного перезапуска
	// сервера вызов висел весь бюджет (30 с) вместо мгновенного отказа — найдено прогоном на AVD
	// (эксперимент exp/engram-photon). Длина задана явно, хотя многоразовый транспорт и так взял бы 4.
	addr, err := net.ResolveUDPAddr("udp", string(endpoint))
	if err != nil {
		return nil, fmt.Errorf("quic: connect %s: %w", endpoint, err)
	}
	network := "udp6"
	if addr.IP.To4() != nil {
		network = "udp4"
	}
	sock, err := net.ListenUDP(network, nil)
	if err != nil {
		return nil, fmt.Errorf("quic: connect %s: %w", endpoint, err)
	}
	tr := &quicgo.Transport{Conn: sock, ConnectionIDLength: clientConnIDLen}
	started := time.Now()
	conn, err := tr.Dial(ctx, addr, nettrace.ObserveTLS(ctx, t.tlsConf), t.quicConf)
	nettrace.Stage(ctx, "quic_tls", time.Since(started), err)
	if err != nil {
		tr.Close()
		sock.Close()
		switch {
		case isCryptoError(err):
			err = &TLSError{Err: err}
		case isLocalTransportFailure(err):
			err = &RouteError{Err: err}
		}
		return nil, fmt.Errorf("quic: connect %s: %w", endpoint, err)
	}
	// Сокет и транспорт живут ровно столько, сколько соединение, — кто бы его ни закрыл.
	go func() {
		<-conn.Context().Done()
		tr.Close()
		sock.Close()
	}()
	return &connection{conn: conn, endpoint: endpoint}, nil
}

// TLSError — отказ TLS внутри рукопожатия QUIC: сертификат, проверка
// вызывающего (ServerTrust), alert любой стороны, ALPN. SecurityFailure —
// сигнал лестнице (services/autodial): переход на другой маршрут не
// допускается.
type TLSError struct{ Err error }

func (e *TLSError) Error() string         { return "tls: " + e.Err.Error() }
func (e *TLSError) Unwrap() error         { return e.Err }
func (e *TLSError) SecurityFailure() bool { return true }

// isCryptoError — ошибка QUIC с кодом CRYPTO_ERROR (0x100–0x1ff, RFC 9001
// §4.8): TLS alert, отправленный любой стороной. Локальный отказ проверки
// (VerifyConnection) quic-go отдаёт так же и оборачивает исходную ошибку.
func isCryptoError(err error) bool {
	var te *quicgo.TransportError
	return errors.As(err, &te) && te.ErrorCode >= 0x100 && te.ErrorCode <= 0x1ff
}

// RouteError — маршрут непригоден на этой стороне: quic-go закрыл рукопожатие локальной ошибкой транспорта,
// не TLS (нет маршрута IPv6, отправка запрещена локальным фильтром, сеть недоступна — sendmsg: EPERM,
// ENETUNREACH). quic-go отдаёт такое как TransportError INTERNAL_ERROR, а не net.Error, и без этой обёртки
// лестница (services/autodial) остановилась бы на первой ступени вместо перехода к следующей: на устройстве в
// сети без IPv6 первая ступень IPv6 QUIC отключала бы IPv4 и TCP. net.Error — сигнал лестнице «можно дальше»;
// отказ TLS сюда не попадает (isCryptoError проверяется раньше).
type RouteError struct{ Err error }

func (e *RouteError) Error() string   { return e.Err.Error() }
func (e *RouteError) Unwrap() error   { return e.Err }
func (e *RouteError) Timeout() bool   { return false }
func (e *RouteError) Temporary() bool { return false }

var _ net.Error = (*RouteError)(nil)

// isLocalTransportFailure — локальная (не от сервера) ошибка транспорта QUIC, не CRYPTO_ERROR.
func isLocalTransportFailure(err error) bool {
	var te *quicgo.TransportError
	return errors.As(err, &te) && !te.Remote && !(te.ErrorCode >= 0x100 && te.ErrorCode <= 0x1ff)
}

// clientConnIDLen — длина connection ID клиента; ненулевая, чтобы stateless reset распознавался.
const clientConnIDLen = 4

// TransportName — имя транспорта для диагностики выбранного маршрута. Не часть ports.Transport.
func (t *Transport) TransportName() string { return "quic" }

// Close — см. ports.Transport. Освобождает только разделяемое
// состояние транспорта; уже установленные Connection не закрывает
// (по контракту порта — это делает Connection.Close).
//
// Для quic-go разделяемого состояния, требующего явного освобождения,
// нет (DialAddr создаёт сокет на соединение), поэтому Close только
// помечает транспорт закрытым, чтобы последующие Connect отказывали
// явной ошибкой вместо создания соединений на уже "закрытом" объекте.
func (t *Transport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	return nil
}

// ── Connection ──────────────────────────────────────────────────────

type connection struct {
	conn     quicgo.Connection
	endpoint ports.Endpoint
}

var _ ports.Connection = (*connection)(nil)

func (c *connection) ConnectionState() tls.ConnectionState {
	return c.conn.ConnectionState().TLS
}

func (c *connection) OpenStream(ctx context.Context) (ports.Stream, error) {
	s, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("quic: open stream: %w", err)
	}
	return newStream(s), nil
}

func (c *connection) AcceptStream(ctx context.Context) (ports.Stream, error) {
	s, err := c.conn.AcceptStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("quic: accept stream: %w", err)
	}
	return newStream(s), nil
}

func (c *connection) OpenUniStream(ctx context.Context) (ports.SendStream, error) {
	s, err := c.conn.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("quic: open uni stream: %w", err)
	}
	return &sendStream{sendHalf{s: s}}, nil
}

func (c *connection) AcceptUniStream(ctx context.Context) (ports.RecvStream, error) {
	s, err := c.conn.AcceptUniStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("quic: accept uni stream: %w", err)
	}
	return &recvStream{recvHalf{s: s}}, nil
}

func (c *connection) RemoteEndpoint() ports.Endpoint {
	// Возвращаем фактический адрес соединения, а не тот, что был
	// передан в Connect: после резолва DNS они могут отличаться, а для
	// логов/диагностики (единственное назначение по контракту порта)
	// полезнее фактический.
	if addr := c.conn.RemoteAddr(); addr != nil {
		return ports.Endpoint(addr.String())
	}
	return c.endpoint
}

// ExportKeyingMaterial — TLS exporter соединения (RFC 8446 §7.5; для QUIC — RFC 9001 §5). Привязка
// доказательства владения ключом устройства к этому соединению (docs/device-auth.md §1, ADR-136 п. 2).
// Необязательный интерфейс адаптера, не часть ports (ADR-020).
func (c *connection) ExportKeyingMaterial(label string, context []byte, length int) ([]byte, error) {
	cs := c.conn.ConnectionState().TLS
	if !cs.HandshakeComplete || cs.Version != tls.VersionTLS13 {
		return nil, errors.New("quic: exporter: рукопожатие TLS 1.3 не завершено")
	}
	return cs.ExportKeyingMaterial(label, context, length)
}

func (c *connection) Close() error {
	// Код 0 = штатное закрытие. quic-go требует код и строку для
	// CONNECTION_CLOSE фрейма — это деталь протокола, не порта.
	return c.conn.CloseWithError(0, "")
}

// ── Streams ─────────────────────────────────────────────────────────
//
// Завершение и прерывание потока — ADR-144, docs/stream-contract.md.
// Отображение на QUIC прямое: Close — FIN, Abort — RESET_STREAM
// (CancelWrite), StopReceiving — STOP_SENDING (CancelRead). Коды прерывания
// — деталь адаптера и протоколом не толкуются: пир различает прерывание по
// самому факту сброса, а не по коду.

const (
	// abortCode — код RESET_STREAM при Abort.
	abortCode quicgo.StreamErrorCode = 0x50
	// stopCode — код STOP_SENDING при StopReceiving.
	stopCode quicgo.StreamErrorCode = 0x51
)

// streamErr переводит ошибку quic-go в язык порта, сохраняя исходную в
// цепочке. Сброс потока (свой или чужой) — ErrStreamAborted; любая ошибка
// уровня соединения — у quic-go все они отвечают Is(net.ErrClosed) —
// ErrConnectionClosed. io.EOF не трогается: это штатный конец данных.
func streamErr(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	var se *quicgo.StreamError
	if errors.As(err, &se) {
		return fmt.Errorf("%w: %w", ports.ErrStreamAborted, err)
	}
	if errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("%w: %w", ports.ErrConnectionClosed, err)
	}
	return err
}

// sendHalf — пишущая половина. Мьютекс упорядочивает только Close и Abort:
// quic-go запрещает Close после CancelWrite, а порт обещает, что Close
// после Abort — пустая операция. Write под ним не идёт — Abort обязан
// прерывать идущий Write, и quic-go это допускает (CancelWrite будит Write).
type sendHalf struct {
	s quicgo.SendStream

	mu      sync.Mutex
	closed  bool
	aborted bool
}

func (h *sendHalf) Write(p []byte) (int, error) {
	n, err := h.s.Write(p)
	return n, streamErr(err)
}

// Close завершает отправку (half-close), не закрывая приём — ровно то, что
// обещает ports.SendStream.Close; в quic-go это Stream.Close.
func (h *sendHalf) Close() error {
	h.mu.Lock()
	if h.closed || h.aborted {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.mu.Unlock()
	return streamErr(h.s.Close())
}

// Abort — RESET_STREAM. Допустим и после Close: если FIN ещё не доставлен,
// quic-go заменяет его сбросом.
func (h *sendHalf) Abort() error {
	h.mu.Lock()
	if h.aborted {
		h.mu.Unlock()
		return nil
	}
	h.aborted = true
	h.mu.Unlock()
	h.s.CancelWrite(abortCode)
	return nil
}

// recvHalf — читающая половина.
type recvHalf struct {
	s quicgo.ReceiveStream
}

func (h *recvHalf) Read(p []byte) (int, error) {
	n, err := h.s.Read(p)
	return n, streamErr(err)
}

// StopReceiving — STOP_SENDING. quic-go идемпотентен сам: повторный
// CancelRead — пустая операция.
func (h *recvHalf) StopReceiving() error {
	h.s.CancelRead(stopCode)
	return nil
}

type stream struct {
	sendHalf
	recvHalf
}

var _ ports.Stream = (*stream)(nil)

func newStream(s quicgo.Stream) *stream {
	return &stream{sendHalf: sendHalf{s: s}, recvHalf: recvHalf{s: s}}
}

type sendStream struct{ sendHalf }

var _ ports.SendStream = (*sendStream)(nil)

type recvStream struct{ recvHalf }

var _ ports.RecvStream = (*recvStream)(nil)
