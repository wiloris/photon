// Package tcp реализует ports.Transport поверх TCP с TLS 1.3.
//
// TCP, в отличие от QUIC, не имеет мультиплексирования: это один
// непрерывный байтовый поток. Поэтому адаптер строит собственный
// мультиплексор поверх сокета (формат — см. WIRE_FORMAT.md,
// зафиксирован до написания кода).
//
// Открытого текста нет ни у клиента, ни у сервера: Connect без TLSConfig
// отказывает без сети, серверная сторона (Server) сама проводит
// TLS-рукопожатие. TCP — резервная ступень лестницы
// (docs/transport-trust.md §3), и переход на неё не должен снижать защиту
// относительно QUIC: TLS 1.3, свой ALPN, та же проверка сертификата, что
// передал вызывающий (VerifyConnection ServerTrust).
//
// Аудит границы (ADR-011/013): ports.Transport не знает ни о TCP, ни о
// кадрах, ни о stream_id. Порт заморожен (ADR-020) — адаптер
// подстраивается под него, включая построение того, чего в TCP нет.
package tcp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/wiloris/photon/photon-core/internal/nettrace"
	"github.com/wiloris/photon/photon-core/ports"
)

// ALPN — протокол провода Photon поверх TCP. Отдельный от photon-quic-v1:
// кадрирование другое, и клиент одного не должен договориться с сервером
// другого.
const ALPN = "photon-tcp-v1"

// Пределы по умолчанию (docs/transport-trust.md §3.1).
const (
	DefaultStreamBuffer     = 1 << 20
	DefaultMaxStreams       = 100
	DefaultIdleTimeout      = 30 * time.Second
	DefaultWriteTimeout     = 30 * time.Second
	DefaultKeepAlive        = 15 * time.Second
	DefaultHandshakeTimeout = 10 * time.Second
)

var (
	// ErrNoTLS — Connect без TLSConfig: открытого текста адаптер не допускает.
	ErrNoTLS = errors.New("tcp: TLS configuration is required")
	// ErrALPN — рукопожатие прошло, но протокол не согласован (сервер не того
	// провода или без ALPN). Отказ, а не молчаливое согласие.
	ErrALPN = errors.New("tcp: ALPN " + ALPN + " not negotiated")
	// ErrTLSVersion — согласована версия ниже TLS 1.3.
	ErrTLSVersion = errors.New("tcp: TLS 1.3 required")

	errIdle = errors.New("tcp: idle timeout")
	// Ошибки потока несут sentinel порта (ADR-144, docs/stream-contract.md §3).
	errStreamReset  = fmt.Errorf("tcp: stream reset by peer: %w", ports.ErrStreamAborted)
	errReadCanceled = fmt.Errorf("tcp: receiving stopped: %w", ports.ErrStreamAborted)
	errAborted      = fmt.Errorf("tcp: sending aborted: %w", ports.ErrStreamAborted)
	errPeerClosed   = errors.New("tcp: peer closed the connection")
)

// connErr — ошибка потока, вызванная смертью соединения. Всегда несёт
// ports.ErrConnectionClosed и никогда не io.EOF: чистый EOF сокета означает,
// что пир закрыл СОЕДИНЕНИЕ, а не что поток закончил данные — прежде он
// доходил до читателя потока как штатный конец, и обрыв выглядел целым
// ответом.
func connErr(cause error) error {
	switch {
	case cause == nil:
		return fmt.Errorf("%w: %w", ports.ErrConnectionClosed, net.ErrClosed)
	case errors.Is(cause, ports.ErrConnectionClosed):
		return cause
	case errors.Is(cause, io.EOF):
		return fmt.Errorf("%w: %w", ports.ErrConnectionClosed, errPeerClosed)
	default:
		return fmt.Errorf("%w: %w", ports.ErrConnectionClosed, cause)
	}
}

// Limits — пределы соединения. Ноль — значение по умолчанию; KeepAlive < 0
// отключает отправку PING.
type Limits struct {
	// StreamBuffer — приёмный буфер одного потока. Пока буфер полон, чтение
	// сокета приостанавливается: это настоящее обратное давление (блокирует
	// только это соединение), а не рост памяти по воле удалённой стороны.
	StreamBuffer int
	// MaxStreams — одновременных потоков, открытых удалённой стороной.
	// Лишний получает RESET.
	MaxStreams int
	// IdleTimeout — сколько можно не получать ни одного кадра.
	IdleTimeout time.Duration
	// WriteTimeout — предел записи одного кадра в сокет.
	WriteTimeout time.Duration
	// KeepAlive — период PING.
	KeepAlive time.Duration
	// UserTimeout — TCP_USER_TIMEOUT исходящего соединения: сколько отправленные данные могут оставаться без
	// подтверждения ядром удалённой стороны, прежде чем соединение будет оборвано. Вместе с KeepAlive обнаруживает
	// мёртвый путь, даже когда удалённая сторона сама кадров не шлёт. 0 — не выставлять (поведение ОС). Только
	// Linux и Android; на прочих ОС не действует.
	UserTimeout time.Duration
	// HandshakeTimeout — предел TLS-рукопожатия на серверной стороне.
	HandshakeTimeout time.Duration
}

func (l Limits) withDefaults() Limits {
	if l.StreamBuffer <= 0 {
		l.StreamBuffer = DefaultStreamBuffer
	}
	if l.StreamBuffer < maxFrameSize {
		l.StreamBuffer = maxFrameSize
	}
	if l.MaxStreams <= 0 {
		l.MaxStreams = DefaultMaxStreams
	}
	if l.IdleTimeout <= 0 {
		l.IdleTimeout = DefaultIdleTimeout
	}
	if l.WriteTimeout <= 0 {
		l.WriteTimeout = DefaultWriteTimeout
	}
	if l.KeepAlive == 0 {
		l.KeepAlive = DefaultKeepAlive
	}
	if l.HandshakeTimeout <= 0 {
		l.HandshakeTimeout = DefaultHandshakeTimeout
	}
	return l
}

// Config — параметры адаптера.
type Config struct {
	// TLSConfig — обязателен. Адаптер клонирует его, требует TLS 1.3 и
	// выставляет ALPN; проверку сертификата (в том числе VerifyConnection)
	// задаёт вызывающий, и адаптер её не ослабляет.
	TLSConfig *tls.Config
	// Dialer — если nil, используется net.Dialer по умолчанию.
	Dialer *net.Dialer
	Limits Limits
}

// Transport реализует ports.Transport поверх TCP+TLS.
type Transport struct {
	dialer *net.Dialer
	tls    *tls.Config
	lim    Limits

	mu     sync.Mutex
	closed bool
}

var _ ports.Transport = (*Transport)(nil)

func New(cfg Config) *Transport {
	d := cfg.Dialer
	if d == nil {
		d = &net.Dialer{}
	}
	t := &Transport{dialer: d, lim: cfg.Limits.withDefaults()}
	if t.lim.UserTimeout > 0 {
		t.dialer = withUserTimeout(d, t.lim.UserTimeout)
	}
	if cfg.TLSConfig != nil {
		t.tls = secureConfig(cfg.TLSConfig)
	}
	return t
}

// secureConfig — клон с TLS 1.3 и единственным ALPN. Ничего, кроме этих
// двух полей, не меняется: проверку сертификата задаёт вызывающий.
func secureConfig(c *tls.Config) *tls.Config {
	c = c.Clone()
	if c.MinVersion < tls.VersionTLS13 {
		c.MinVersion = tls.VersionTLS13
	}
	c.NextProtos = []string{ALPN}
	return c
}

func checkState(cs tls.ConnectionState) error {
	if cs.Version < tls.VersionTLS13 {
		return ErrTLSVersion
	}
	if cs.NegotiatedProtocol != ALPN {
		return ErrALPN
	}
	return nil
}

// Connect — см. ports.Transport.
func (t *Transport) Connect(ctx context.Context, endpoint ports.Endpoint) (ports.Connection, error) {
	t.mu.Lock()
	closed := t.closed
	t.mu.Unlock()
	if closed {
		return nil, errors.New("tcp: transport is closed")
	}
	if t.tls == nil {
		return nil, ErrNoTLS
	}

	// Установление TCP и рукопожатие TLS разделены: ошибка первого —
	// доступность (лестница идёт дальше), ошибка второго — как правило,
	// подлинность сервера (лестница останавливается). tls.Dialer их
	// смешивал бы.
	started := time.Now()
	raw, err := t.dialer.DialContext(ctx, "tcp", string(endpoint))
	nettrace.Stage(ctx, "tcp_dial", time.Since(started), err)
	if err != nil {
		return nil, fmt.Errorf("tcp: connect %s: %w", endpoint, err)
	}
	conf := t.tls
	if conf.ServerName == "" {
		// Как tls.Dialer: имя для проверки — хост адреса (для IP-литерала SNI
		// не отправляется, проверка идёт по IP в SAN).
		if host, _, err := net.SplitHostPort(string(endpoint)); err == nil {
			conf = conf.Clone()
			conf.ServerName = host
		}
	}
	tc := tls.Client(raw, nettrace.ObserveTLS(ctx, conf))
	started = time.Now()
	err = tc.HandshakeContext(ctx)
	nettrace.Stage(ctx, "tcp_tls", time.Since(started), err)
	if err != nil {
		tc.Close()
		return nil, fmt.Errorf("tcp: connect %s: %w", endpoint, handshakeError(err))
	}
	if err := checkState(tc.ConnectionState()); err != nil {
		tc.Close()
		return nil, fmt.Errorf("tcp: connect %s: %w", endpoint, &TLSError{Err: err})
	}
	// Сторона, инициировавшая соединение, использует чётные stream_id
	// (см. WIRE_FORMAT.md — разделение пространства ID по чётности,
	// иначе одновременные OpenStream с обеих сторон столкнулись бы).
	return newConn(tc, endpoint, true, t.lim), nil
}

// TLSError — отказ TLS-рукопожатия, относящийся к подлинности сервера:
// сертификат, проверка вызывающего (ServerTrust), alert, версия, ALPN,
// не-TLS ответ. SecurityFailure — сигнал лестнице (services/autodial):
// переход на другой маршрут не допускается.
type TLSError struct{ Err error }

func (e *TLSError) Error() string         { return "tls: " + e.Err.Error() }
func (e *TLSError) Unwrap() error         { return e.Err }
func (e *TLSError) SecurityFailure() bool { return true }

// handshakeError разделяет ошибку рукопожатия на доступность и отказ TLS.
//
// Удалённый alert crypto/tls отдаёт как *net.OpError{Op: "remote error"} —
// это net.Error, и без явной проверки лестница сочла бы отказ сервера в
// доверии недоступностью маршрута. Обрыв посреди рукопожатия (EOF, сброс,
// таймаут ввода-вывода) — доступность: так выглядит и блокировка TLS по
// пути. Всё прочее (проверка сертификата, VerifyConnection, мусор вместо
// TLS) — отказ TLS.
func handshakeError(err error) error {
	var oe *net.OpError
	if errors.As(err, &oe) && oe.Op == "remote error" {
		return &TLSError{Err: err}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return &net.OpError{Op: "read", Net: "tcp", Err: err}
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return err
	}
	return &TLSError{Err: err}
}

// TransportName — имя транспорта для диагностики выбранного маршрута. Не часть ports.Transport.
func (t *Transport) TransportName() string { return "tcp" }

// Close — см. ports.Transport. Помечает транспорт закрытым; уже
// установленные Connection не закрывает (контракт порта).
func (t *Transport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	return nil
}

// Server проводит TLS-рукопожатие на принятом сокете и возвращает
// соединение принимающей стороны.
//
// Не входит в ports.Transport (порт — только dial, ADR-012): это приём для
// серверов Photon. Конфигурация клонируется с TLS 1.3 и ALPN; рукопожатие
// ограничено lim.HandshakeTimeout и ctx. При любой ошибке сокет закрыт.
func Server(ctx context.Context, nc net.Conn, conf *tls.Config, lim Limits) (*Conn, error) {
	if conf == nil {
		nc.Close()
		return nil, ErrNoTLS
	}
	lim = lim.withDefaults()
	tc := tls.Server(nc, secureConfig(conf))
	hctx, cancel := context.WithTimeout(ctx, lim.HandshakeTimeout)
	defer cancel()
	if err := tc.HandshakeContext(hctx); err != nil {
		tc.Close()
		return nil, fmt.Errorf("tcp: handshake: %w", err)
	}
	if err := checkState(tc.ConnectionState()); err != nil {
		tc.Close()
		return nil, err
	}
	return newConn(tc, ports.Endpoint(nc.RemoteAddr().String()), false, lim), nil
}

// ── Connection: мультиплексор ───────────────────────────────────────

// Conn — соединение. Сверх ports.Connection даёт серверу то, что ему нужно
// от QUIC-соединения: Done и ConnectionState.
type Conn struct {
	conn     net.Conn
	endpoint ports.Endpoint
	lim      Limits

	// writeMu сериализует запись кадров в сокет. Без него два потока
	// могли бы перемешать заголовок одного кадра с телом другого.
	writeMu sync.Mutex

	mu          sync.Mutex
	streams     map[uint32]*Stream
	nextID      uint32
	peerStreams int // открытые удалённой стороной и ещё не удалённые
	closed      bool
	closeErr    error

	acceptBidi chan *Stream
	acceptUni  chan *Stream
	done       chan struct{}
}

var _ ports.Connection = (*Conn)(nil)

func newConn(nc net.Conn, endpoint ports.Endpoint, isInitiator bool, lim Limits) *Conn {
	// Инициатор — чётные ID, принимающая сторона — нечётные.
	var first uint32 = 1
	if isInitiator {
		first = 2
	}
	lim = lim.withDefaults()
	c := &Conn{
		conn:     nc,
		endpoint: endpoint,
		lim:      lim,
		streams:  make(map[uint32]*Stream),
		nextID:   first,
		// Очередь приёма вмещает предел потоков: handleOpen никогда не
		// блокирует чтение сокета на ожидании Accept.
		acceptBidi: make(chan *Stream, lim.MaxStreams),
		acceptUni:  make(chan *Stream, lim.MaxStreams),
		done:       make(chan struct{}),
	}
	go c.readLoop()
	if lim.KeepAlive > 0 {
		go c.keepAlive()
	}
	return c
}

// Done закрывается вместе с соединением.
func (c *Conn) Done() <-chan struct{} { return c.done }

// ConnectionState — состояние TLS соединения.
func (c *Conn) ConnectionState() tls.ConnectionState {
	if tc, ok := c.conn.(*tls.Conn); ok {
		return tc.ConnectionState()
	}
	return tls.ConnectionState{}
}

// ExportKeyingMaterial — TLS exporter соединения (RFC 8446 §7.5): привязка доказательства устройства к
// этому соединению (docs/device-auth.md §1, ADR-136 п. 2). Соединение без TLS 1.3 — ошибка.
func (c *Conn) ExportKeyingMaterial(label string, context []byte, length int) ([]byte, error) {
	tc, ok := c.conn.(*tls.Conn)
	if !ok {
		return nil, errors.New("tcp: exporter: соединение без TLS")
	}
	cs := tc.ConnectionState()
	if !cs.HandshakeComplete || cs.Version != tls.VersionTLS13 {
		return nil, errors.New("tcp: exporter: рукопожатие TLS 1.3 не завершено")
	}
	return cs.ExportKeyingMaterial(label, context, length)
}

// readLoop — единственный читатель сокета. Разбирает кадры и
// раскладывает их по логическим потокам.
func (c *Conn) readLoop() {
	for {
		// Простой: дедлайн обновляется перед каждым кадром, поэтому ожидание
		// места в буфере потока (обратное давление) простоем не считается.
		_ = c.conn.SetReadDeadline(time.Now().Add(c.lim.IdleTimeout))
		f, err := decodeFrame(c.conn)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				err = errIdle
			}
			// Протокольная ошибка означает некорректные/враждебные
			// данные — соединение закрывается. Ошибка ввода-вывода
			// (EOF, разрыв) — штатное завершение.
			c.closeWithError(err)
			return
		}
		if err := c.handleFrame(f); err != nil {
			c.closeWithError(err)
			return
		}
	}
}

func (c *Conn) keepAlive() {
	tk := time.NewTicker(c.lim.KeepAlive)
	defer tk.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-tk.C:
			if err := c.writeFrame(frame{typ: framePing}, time.Time{}); err != nil {
				return
			}
		}
	}
}

func (c *Conn) handleFrame(f frame) error {
	switch f.typ {
	case framePing:
		return nil
	case frameOpen:
		return c.handleOpen(f)
	case frameData:
		c.mu.Lock()
		s := c.streams[f.streamID]
		c.mu.Unlock()
		if s == nil {
			// Поток мог быть закрыт локально, пока кадр был в пути —
			// это гонка, а не ошибка протокола (см. WIRE_FORMAT.md).
			return nil
		}
		s.deliver(f.payload)
		return nil
	case frameFin:
		c.mu.Lock()
		s := c.streams[f.streamID]
		c.mu.Unlock()
		if s != nil {
			s.remoteFIN()
		}
		return nil
	case frameReset:
		c.mu.Lock()
		s := c.streams[f.streamID]
		c.mu.Unlock()
		if s != nil {
			c.removeStream(s.id)
			s.remoteReset()
		}
		return nil
	default:
		return fmt.Errorf("%w: %s", errBadType, f.typ)
	}
}

func (c *Conn) handleOpen(f frame) error {
	// Удалённая сторона обязана использовать своё пространство ID —
	// иначе это либо баг, либо попытка перехватить чужой поток.
	localEven := c.nextID%2 == 0
	remoteEven := f.streamID%2 == 0
	if localEven == remoteEven {
		return fmt.Errorf("tcp: peer opened stream %d from our ID space", f.streamID)
	}

	c.mu.Lock()
	if _, exists := c.streams[f.streamID]; exists {
		c.mu.Unlock()
		return fmt.Errorf("tcp: duplicate OPEN for stream %d", f.streamID)
	}
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	if c.peerStreams >= c.lim.MaxStreams {
		c.mu.Unlock()
		// Отказ потоку, а не соединению. Запись — не из readLoop: при
		// заполненном окне TCP обе стороны, пишущие из своих читателей,
		// ждали бы друг друга вечно.
		go func() { _ = c.writeFrame(frame{typ: frameReset, streamID: f.streamID}, time.Time{}) }()
		return nil
	}
	uni := f.flags&flagUni != 0
	s := newStream(c, f.streamID, uni)
	if uni {
		// Uni-поток от удалённой стороны: читаем, но не пишем.
		s.localClosed = true
	}
	c.streams[f.streamID] = s
	c.peerStreams++
	c.mu.Unlock()

	ch := c.acceptBidi
	if uni {
		ch = c.acceptUni
	}
	select {
	case ch <- s:
	default:
		// Недостижимо при peerStreams ≤ MaxStreams = ёмкость очереди; на
		// случай ошибки счёта — отказ потоку, а не блокировка чтения.
		c.removeStream(s.id)
		go func() { _ = c.writeFrame(frame{typ: frameReset, streamID: f.streamID}, time.Time{}) }()
	}
	return nil
}

// writeFrame пишет кадр с дедлайном min(WriteTimeout, deadline). Запись,
// оборванная по времени, портит поток кадров — соединение закрывается.
func (c *Conn) writeFrame(f frame, deadline time.Time) error {
	c.mu.Lock()
	if c.closed {
		err := c.closeErr
		c.mu.Unlock()
		if err == nil {
			err = net.ErrClosed
		}
		return err
	}
	c.mu.Unlock()

	c.writeMu.Lock()
	dl := time.Now().Add(c.lim.WriteTimeout)
	if !deadline.IsZero() && deadline.Before(dl) {
		dl = deadline
	}
	_ = c.conn.SetWriteDeadline(dl)
	err := encodeFrame(c.conn, f)
	c.writeMu.Unlock()
	if err != nil {
		c.closeWithError(err)
	}
	return err
}

func (c *Conn) openStream(ctx context.Context, uni bool) (*Stream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.closed {
		err := c.closeErr
		c.mu.Unlock()
		if err == nil {
			err = net.ErrClosed
		}
		return nil, err
	}
	id := c.nextID
	c.nextID += 2 // сохраняем чётность своего пространства ID
	s := newStream(c, id, uni)
	if uni {
		// Наш uni-поток: пишем, но не читаем. Read при remoteClosed сразу
		// отдаёт EOF и канала не ждёт, поэтому readable НЕ закрывается:
		// connClosed/remoteReset будят читателей отправкой в него, и
		// закрытый канал давал панику при закрытии соединения с открытым
		// собственным uni-потоком (TestCloseConnWithOpenOwnUniStream).
		s.remoteClosed = true
	}
	c.streams[id] = s
	c.mu.Unlock()

	var flags uint8
	if uni {
		flags = flagUni
	}
	if err := c.writeFrame(frame{typ: frameOpen, flags: flags, streamID: id}, time.Time{}); err != nil {
		c.removeStream(id)
		return nil, err
	}
	return s, nil
}

func (c *Conn) OpenStream(ctx context.Context) (ports.Stream, error) {
	return c.openStream(ctx, false)
}

func (c *Conn) OpenUniStream(ctx context.Context) (ports.SendStream, error) {
	return c.openStream(ctx, true)
}

func (c *Conn) AcceptStream(ctx context.Context) (ports.Stream, error) {
	select {
	case s := <-c.acceptBidi:
		return s, nil
	case <-c.done:
		return nil, c.errAfterClose()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Conn) AcceptUniStream(ctx context.Context) (ports.RecvStream, error) {
	select {
	case s := <-c.acceptUni:
		return s, nil
	case <-c.done:
		return nil, c.errAfterClose()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Conn) RemoteEndpoint() ports.Endpoint {
	if addr := c.conn.RemoteAddr(); addr != nil {
		return ports.Endpoint(addr.String())
	}
	return c.endpoint
}

func (c *Conn) Close() error {
	return c.closeWithError(nil)
}

func (c *Conn) closeWithError(cause error) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.closeErr = cause
	streams := make([]*Stream, 0, len(c.streams))
	for _, s := range c.streams {
		streams = append(streams, s)
	}
	c.streams = make(map[uint32]*Stream)
	c.mu.Unlock()

	close(c.done)
	err := c.conn.Close()

	// Разбудить всех, кто ждёт Read на логических потоках — иначе
	// закрытие TCP оставило бы их висеть навсегда.
	for _, s := range streams {
		s.connClosed(cause)
	}
	return err
}

func (c *Conn) errAfterClose() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closeErr != nil {
		return c.closeErr
	}
	return net.ErrClosed
}

// removeStream убирает поток из таблицы; поток удалённой стороны
// возвращает место в пределе MaxStreams.
func (c *Conn) removeStream(id uint32) {
	c.mu.Lock()
	if _, ok := c.streams[id]; ok {
		delete(c.streams, id)
		if (id%2 == 0) != (c.nextID%2 == 0) {
			c.peerStreams--
		}
	}
	c.mu.Unlock()
}

// openStreams — потоков в таблице (испытания: утечка записей).
func (c *Conn) openStreams() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.streams)
}

// ── Logical stream ──────────────────────────────────────────────────

// Stream — логический поток. Сверх ports.Stream — CancelRead и дедлайны,
// как у потока QUIC: серверу они нужны, чтобы освобождать поток после
// ответа и не висеть на молчащем клиенте.
type Stream struct {
	conn *Conn
	id   uint32
	uni  bool

	mu            sync.Mutex
	buf           []byte
	localClosed   bool  // мы отправили FIN
	remoteClosed  bool  // получили FIN
	readCanceled  bool  // StopReceiving/CancelRead: входящие данные отбрасываются
	aborted       bool  // Abort: отправка прервана, RESET отправлен
	resetErr      error // RESET или закрытие соединения
	readDeadline  time.Time
	writeDeadline time.Time
	readable      chan struct{}
	drained       chan struct{} // читатель освободил место в буфере
}

var (
	_ ports.Stream     = (*Stream)(nil)
	_ ports.SendStream = (*Stream)(nil)
	_ ports.RecvStream = (*Stream)(nil)
)

func newStream(c *Conn, id uint32, uni bool) *Stream {
	return &Stream{
		conn:     c,
		id:       id,
		uni:      uni,
		readable: make(chan struct{}, 1),
		drained:  make(chan struct{}, 1),
	}
}

// deliver кладёт данные в буфер. Пока буфер полон, ждёт читателя — и вместе
// с ним ждёт чтение сокета: обратное давление вместо роста памяти.
func (s *Stream) deliver(data []byte) {
	for {
		s.mu.Lock()
		if s.resetErr != nil || s.readCanceled {
			s.mu.Unlock()
			return
		}
		if len(s.buf) == 0 || len(s.buf)+len(data) <= s.conn.lim.StreamBuffer {
			s.buf = append(s.buf, data...)
			s.mu.Unlock()
			signal(s.readable)
			return
		}
		s.mu.Unlock()
		select {
		case <-s.drained:
		case <-s.conn.done:
			return
		}
	}
}

func (s *Stream) remoteFIN() {
	s.mu.Lock()
	s.remoteClosed = true
	both := s.localClosed || s.readCanceled
	s.mu.Unlock()
	if both {
		// Обе стороны закончили: запись в таблице больше не нужна. Без этого
		// поток, закрытый локально раньше прихода FIN, оставался в таблице
		// навсегда — на сервере каждое действие.
		s.conn.removeStream(s.id)
	}
	signal(s.readable)
}

func (s *Stream) remoteReset() {
	s.mu.Lock()
	s.resetErr = errStreamReset
	s.mu.Unlock()
	signal(s.readable)
	signal(s.drained)
}

func (s *Stream) connClosed(cause error) {
	s.mu.Lock()
	if s.resetErr == nil {
		s.resetErr = connErr(cause)
	}
	s.mu.Unlock()
	signal(s.readable)
	signal(s.drained)
}

// signal будит ожидающего, не блокируясь, если сигнал уже в канале.
func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (s *Stream) Read(p []byte) (int, error) {
	for {
		s.mu.Lock()
		if len(s.buf) > 0 {
			n := copy(p, s.buf)
			s.buf = s.buf[n:]
			if len(s.buf) == 0 {
				s.buf = nil // отпустить массив
			}
			s.mu.Unlock()
			signal(s.drained)
			return n, nil
		}
		if s.readCanceled {
			s.mu.Unlock()
			return 0, errReadCanceled
		}
		if s.resetErr != nil {
			err := s.resetErr
			s.mu.Unlock()
			return 0, err
		}
		if s.remoteClosed {
			// Буфер пуст и удалённая сторона закончила — EOF, ровно как
			// требует io.Reader.
			s.mu.Unlock()
			return 0, io.EOF
		}
		dl := s.readDeadline
		s.mu.Unlock()

		if dl.IsZero() {
			<-s.readable
			continue
		}
		wait := time.Until(dl)
		if wait <= 0 {
			return 0, os.ErrDeadlineExceeded
		}
		tm := time.NewTimer(wait)
		select {
		case <-s.readable:
		case <-tm.C:
		}
		tm.Stop()
	}
}

// writable — можно ли начать следующий кадр DATA. Проверяется перед КАЖДЫМ
// кадром, а не один раз на вызов: прежде Write, начатый до Close или
// прерывания, дописывал остаток после FIN, и у пира Read возвращал данные
// после io.EOF (проба TestProbeTCP_CloseConcurrentWithWrite, 6 из 20).
func (s *Stream) writable() (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.aborted:
		return time.Time{}, errAborted
	case s.resetErr != nil:
		return time.Time{}, s.resetErr
	case s.localClosed:
		return time.Time{}, errors.New("tcp: write on a closed stream")
	}
	return s.writeDeadline, nil
}

func (s *Stream) Write(p []byte) (int, error) {
	// Крупная запись режется на кадры — иначе один писатель занимал бы
	// сокет надолго, блокируя все остальные потоки соединения
	// (см. WIRE_FORMAT.md, раздел Backpressure).
	written := 0
	for written < len(p) || len(p) == 0 {
		dl, err := s.writable()
		if err != nil || len(p) == 0 {
			return written, err
		}
		end := written + maxFrameSize
		if end > len(p) {
			end = len(p)
		}
		if err := s.conn.writeFrame(frame{
			typ:      frameData,
			streamID: s.id,
			payload:  p[written:end],
		}, dl); err != nil {
			return written, s.conn.streamWriteErr(err)
		}
		written = end
	}
	return written, nil
}

// streamWriteErr — ошибка записи кадра на языке порта: если соединение
// закрыто (сама эта ошибка его и закрывает, см. writeFrame), это
// ErrConnectionClosed.
func (c *Conn) streamWriteErr(err error) error {
	c.mu.Lock()
	closed, cause := c.closed, c.closeErr
	c.mu.Unlock()
	if !closed {
		return err
	}
	if cause == nil {
		cause = err
	}
	return connErr(cause)
}

// Close отправляет FIN: завершает передачу, приём остаётся открытым —
// half-close, как обещает ports.SendStream.Close. После Abort — пустая
// операция.
func (s *Stream) Close() error {
	s.mu.Lock()
	if s.localClosed || s.aborted {
		s.mu.Unlock()
		return nil // идемпотентно
	}
	s.localClosed = true
	bothDone := s.remoteClosed || s.readCanceled
	s.mu.Unlock()

	err := s.conn.writeFrame(frame{typ: frameFin, streamID: s.id}, time.Time{})
	if bothDone {
		s.conn.removeStream(s.id)
	}
	return err
}

// Abort прерывает поток (ADR-144). На проводе это кадр RESET, а RESET
// формата WIRE_FORMAT.md прерывает поток у пира В ОБЕ СТОРОНЫ: пир больше
// не пришлёт ни данных, ни FIN. Поэтому вместе с отправкой здесь
// завершается и собственный приём — иначе локальный Read ждал бы FIN, который
// не придёт (docs/stream-contract.md §6–§7).
//
// Сети не ждёт: RESET пишется отдельной горутиной — запись кадра может
// стоять за чужим кадром в сокете до WriteTimeout. Идущий Write возвращается
// перед следующим кадром.
func (s *Stream) Abort() error {
	s.mu.Lock()
	if s.aborted {
		s.mu.Unlock()
		return nil
	}
	s.aborted = true
	s.localClosed = true
	s.readCanceled = true
	s.buf = nil
	send := s.resetErr == nil // поток ещё жив у пира: сообщить
	s.mu.Unlock()
	s.conn.removeStream(s.id)
	signal(s.readable)
	signal(s.drained)
	if send {
		go func() { _ = s.conn.writeFrame(frame{typ: frameReset, streamID: s.id}, time.Time{}) }()
	}
	return nil
}

// StopReceiving отказывается от приёма (ADR-144): буфер отбрасывается,
// поступающие данные игнорируются, не задерживая чтение сокета, ждущий Read
// возвращает ErrStreamAborted.
//
// Пиру сообщается только тогда, когда собственная отправка уже закончена:
// кадр RESET тогда прекращает его передачу, ничего у нас не отнимая. Пока
// отправка открыта, RESET прервал бы и её, а отдельного кадра «прекрати
// слать» в формате нет — отказ остаётся локальным (stream-contract.md §7).
func (s *Stream) StopReceiving() error {
	s.mu.Lock()
	if s.readCanceled {
		s.mu.Unlock()
		return nil
	}
	s.readCanceled = true
	s.buf = nil
	sendDone := s.localClosed
	send := sendDone && !s.remoteClosed && s.resetErr == nil
	s.mu.Unlock()
	if sendDone {
		s.conn.removeStream(s.id)
	}
	signal(s.readable)
	signal(s.drained)
	if send {
		go func() { _ = s.conn.writeFrame(frame{typ: frameReset, streamID: s.id}, time.Time{}) }()
	}
	return nil
}

// CancelRead прекращает приём: буфер отбрасывается, дальнейшие данные
// потока игнорируются, ждущий Read возвращает ошибку. Удалённой стороне
// ничего не отправляется. Аналог CancelRead QUIC: сервер освобождает поток
// после ответа, не дожидаясь FIN клиента.
func (s *Stream) CancelRead() {
	s.mu.Lock()
	s.readCanceled = true
	s.buf = nil
	both := s.localClosed
	s.mu.Unlock()
	if both {
		s.conn.removeStream(s.id)
	}
	signal(s.readable)
	signal(s.drained)
}

// SetReadDeadline — дедлайн Read; нулевое время снимает его.
func (s *Stream) SetReadDeadline(t time.Time) error {
	s.mu.Lock()
	s.readDeadline = t
	s.mu.Unlock()
	signal(s.readable)
	return nil
}

// SetWriteDeadline — дедлайн Write. Истёкший посреди кадра закрывает
// соединение: поток кадров испорчен.
func (s *Stream) SetWriteDeadline(t time.Time) error {
	s.mu.Lock()
	s.writeDeadline = t
	s.mu.Unlock()
	return nil
}
