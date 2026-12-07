package session

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/diag"
)

// State — состояние сессии. См. диаграмму в bridge-session.md §6.
type State int

const (
	StateCreated State = iota
	StateConnecting
	StateReady
	StateFailed
	StateClosed
)

// Пределы кадров, читаемых от сервера. Подлинность сервера (ServerTrust) не делает размер его кадра
// разумным, а без ServerTrust сервер и вовсе не проверен: один бесконечный ответ исчерпал бы память
// клиента. Превышение — ErrMalformedFrame. Двоичный хвост потоковых ответов (DoStream) ограничивает
// вызывающий по body_length (media-transfer.md §3).
const (
	MaxAckBytes      = 1 << 20
	MaxResponseBytes = 32 << 20
	MaxPushBytes     = 4 << 20
)

func (s State) String() string {
	switch s {
	case StateCreated:
		return "created"
	case StateConnecting:
		return "connecting"
	case StateReady:
		return "ready"
	case StateFailed:
		return "failed"
	case StateClosed:
		return "closed"
	}
	return "unknown"
}

// Config — параметры сессии.
type Config struct {
	// Transport — замороженный порт (ADR-020). Сессия ходит через него, а не
	// через quic-go напрямую: прямая зависимость тест-клиента от quic-go
	// нормальна для клиента, проверяющего сервер, но не для кода ядра.
	Transport ports.Transport
	Endpoint  ports.Endpoint

	SessionToken string
	Mode         Mode

	// Device — вход устройства (Photon Server, ADR-136) вместо SessionToken: доказательство владения ключом,
	// привязанное к TLS exporter соединения. Вместе с SessionToken — ошибка New.
	Device DeviceSigner

	// Codec — nil означает JSONCodec (ADR-034: JSON — формат по умолчанию и
	// единственный сейчас).
	Codec Codec

	// HandshakeStall — сколько ждать ответа сервера на handshake после
	// установления соединения (docs/transport-trust.md §4). Молчание дольше —
	// ErrHandshakeStall, маршрут понижается (BrokenReporter), и Connect
	// повторяется в пределах того же ctx. 0 — отдельного предела нет, только
	// ctx вызывающего.
	HandshakeStall time.Duration

	// MaxStreamBody — предел тела, принимаемого DoStream в sink; 0 — DefaultMaxStreamBody. Длину тела
	// объявляет сервер, и без предела приёмника он мог бы записать в sink (файл) сколько угодно
	// (media-transfer.md §3: длина вне 1…max_media_bytes отвергается приёмником).
	MaxStreamBody int64

	// Diag — диагностика инстанса (ADR-130); nil — не наблюдается. DiagConn
	// — какое из соединений инстанса держит эта сессия. Переходы состояний
	// пишутся ПОСЛЕ снятия мьютекса сессии: запись не должна удлинять
	// критическую секцию, через которую идут все вызовы.
	Diag     *diag.Diag
	DiagConn diag.Conn
}

// DefaultMaxStreamBody — предел тела по умолчанию; равен MaxMediaBytes Bridge.
const DefaultMaxStreamBody int64 = 100 << 20

// limitWriter — sink с пределом: запись сверх left не выполняется вовсе.
type limitWriter struct {
	w    io.Writer
	left int64
}

func (l *limitWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > l.left {
		return 0, ErrBodyTooLarge
	}
	n, err := l.w.Write(p)
	l.left -= int64(n)
	return n, err
}

// BrokenReporter — необязательный интерфейс транспорта: понизить маршрут
// последнего соединения на endpoint, потому что оно установилось, но не
// работает. Реализует services/autodial.Dialer. Не часть ports (ADR-020).
type BrokenReporter interface {
	ReportBroken(endpoint ports.Endpoint)
}

// maxStallRetries — сколько раз Connect переподключается после
// ErrHandshakeStall. Без предела ctx без дедлайна крутил бы цикл вечно, если
// молчат все маршруты.
const maxStallRetries = 3

// silentLimit — сколько вызовов Do подряд, истёкших по времени без единого
// байта ответа, объявляют соединение сломанным (docs/transport-trust.md §4).
const silentLimit = 2

// Session — соединение с Bridge и его жизненный цикл.
//
// Своей политики реконнекта здесь НЕТ намеренно: при обрыве сессия переходит
// в StateFailed и сообщает об этом, а решает, восстанавливать ли связь,
// потребитель — у каждого соединения свой (bridge-session.md §6, п. 7):
// подписку восстанавливает насос services/dispatcher отдельной сессией с
// отменяемой паузой, action-соединение переподключается лениво, следующим
// вызовом (D-3 Phase 13.5). services/autodial владельцем этой политики не
// является: он выбирает маршрут в пределах одного Connect.
//
// Что принадлежит сессии — время жизни СВОЕГО соединения: повторный Connect
// закрывает прежнее ровно один раз (см. Connect).
type Session struct {
	mu    sync.Mutex
	cfg   Config
	codec Codec
	state State
	conn  ports.Connection

	// closeCh закрывается ровно один раз, в Close. Служит сигналом отмены
	// для идущего Connect: без него Close на подключающейся сессии ждал бы
	// завершения Connect. Прецедент прямой — вечное зависание host.Stop на
	// неотвечающем плагине (Phase 9), найденное не ревью, а тестом отказа.
	closeCh chan struct{}

	// lost различает две причины StateFailed: неудачный Connect и обрыв уже
	// установленной связи. Снаружи это ErrNotReady против ErrConnectionLost.
	lost bool

	// silent — вызовов Do подряд, истёкших без единого байта ответа на
	// текущем соединении.
	silent int
}

// New создаёт сессию. Сети не касается — соединение устанавливает Connect.
//
// Это же правило теперь записано в photon_core.h для Photon_Create: сетевой
// вызов внутри конструктора означал бы создание объекта, блокирующееся на
// неопределённое время и падающее от временной недоступности сети.
func New(cfg Config) (*Session, error) {
	if cfg.Transport == nil {
		return nil, errors.New("session: Transport is required")
	}
	if cfg.Endpoint == "" {
		return nil, errors.New("session: Endpoint is required")
	}
	switch cfg.Mode {
	case ModeAction, ModeSubscribe:
	default:
		return nil, fmt.Errorf("session: unknown mode %q", cfg.Mode)
	}

	if cfg.Device != nil && cfg.SessionToken != "" {
		return nil, errors.New("session: Device и SessionToken вместе — неоднозначно, какой вход предъявлять")
	}

	codec := cfg.Codec
	if codec == nil {
		codec = JSONCodec{}
	}
	if cfg.MaxStreamBody <= 0 {
		cfg.MaxStreamBody = DefaultMaxStreamBody
	}

	return &Session{
		cfg:     cfg,
		codec:   codec,
		state:   StateCreated,
		closeCh: make(chan struct{}),
	}, nil
}

// State возвращает текущее состояние.
func (s *Session) State() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// Connect устанавливает соединение и проводит handshake.
//
// На уже подключённой сессии возвращает nil, не открывая второго соединения
// (идемпотентен по результату, не по эффекту — bridge-session.md §6, п. 1).
func (s *Session) Connect(ctx context.Context) error {
	s.mu.Lock()
	switch s.state {
	case StateClosed:
		s.mu.Unlock()
		return ErrSessionClosed
	case StateReady:
		s.mu.Unlock()
		return nil
	case StateConnecting:
		s.mu.Unlock()
		return ErrConnectInProgress
	}
	from := s.state
	s.state = StateConnecting
	closeCh := s.closeCh
	s.mu.Unlock()
	s.noteState(from, StateConnecting)

	// ctx, отменяемый и вызывающим, и Close. Без второго Close пришлось бы
	// ждать завершения Connect.
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-closeCh:
			cancel()
		case <-cctx.Done():
		}
	}()

	var conn ports.Connection
	for attempt := 0; ; attempt++ {
		c, err := s.cfg.Transport.Connect(cctx, s.cfg.Endpoint)
		if err != nil {
			return s.failConnect(fmt.Errorf("session: connect: %w", err))
		}
		err = s.handshakeStalled(cctx, c)
		if err == nil {
			conn = c
			break
		}
		c.Close()
		// Молчание на handshake — не отказ сервера: маршрут понижается, и
		// следующая попытка в пределах того же ctx идёт по другому. Отказ,
		// отмена и прочее — конец Connect.
		r, canReport := s.cfg.Transport.(BrokenReporter)
		if !errors.Is(err, ErrHandshakeStall) || !canReport || cctx.Err() != nil || attempt >= maxStallRetries {
			return s.failConnect(err)
		}
		markRouteBroken(r, s.cfg.Endpoint, c)
	}
	s.mu.Lock()
	// Close мог произойти, пока шёл handshake. Тогда соединение закрывается,
	// а сессия остаётся закрытой: воскрешать её нельзя (bridge-session.md
	// §6, п. 4).
	if s.state == StateClosed {
		s.mu.Unlock()
		conn.Close()
		return ErrSessionClosed
	}
	// Прежнее соединение забирается ВМЕСТЕ с установкой нового, под одним
	// мьютексом: иначе между «забрали» и «поставили» Close увидел бы сессию
	// без соединения и не закрыл бы ничего.
	prev := s.conn
	s.conn = conn
	s.state = StateReady
	s.lost = false
	s.silent = 0
	s.mu.Unlock()
	s.noteState(StateConnecting, StateReady)

	// Повторный Connect на той же сессии — обычный путь ленивого реконнекта
	// действий: обрыв переводит сессию в Failed, а следующий вызов
	// подключается заново (action-routing.md, D-3). Прежнее соединение
	// обязано закрыться здесь и только здесь: Close закрывает ТЕКУЩЕЕ, и
	// без этой строки оборванное оставалось бы незакрытым и недостижимым —
	// при включённом keep-alive idle-timeout его не уберёт.
	//
	// Закрывается ПОСЛЕ установки нового и вне мьютекса: закрытие
	// транспорта может блокироваться, а держать под ним s.mu значило бы
	// останавливать всю сессию на время чужого ввода-вывода.
	//
	// Только на успешном пути: неудачный Connect прежнее соединение не
	// трогает — оно всё ещё текущее, и закрывать его от имени неудачи
	// значило бы рвать связь, которая, возможно, ещё жива.
	if prev != nil && prev != conn {
		_ = prev.Close()
	}
	return nil
}

// markLost переводит Ready-сессию в Failed и классифицирует причину как обрыв.
// Возвращает ошибку, для которой errors.Is(err, ErrConnectionLost) истинно, с
// сохранённой исходной причиной.
//
// Состояние меняется только из Ready: обрыв, обнаруженный после Close, не
// должен воскрешать сессию в Failed (bridge-session.md §6, п. 4).
//
// И только если conn — всё ещё ТЕКУЩЕЕ соединение: операция, начатая на
// прежнем соединении, узнаёт о его смерти уже после повторного Connect, и
// её поздняя ошибка не должна объявить потерянным новое, живое соединение.
func (s *Session) markLost(conn ports.Connection, err error) error {
	s.mu.Lock()
	changed := s.state == StateReady && s.conn == conn
	if changed {
		s.state = StateFailed
		s.lost = true
	}
	s.mu.Unlock()
	if changed {
		s.noteState(StateReady, StateFailed)
		s.cfg.Diag.SessionFailed(s.cfg.DiagConn, "lost", failText(err))
	}
	return fmt.Errorf("%w: %w", ErrConnectionLost, err)
}

// Interrupt рвёт текущее соединение Ready-сессии так, как если бы оно оборвалось: сессия переходит в
// Failed и переподключается при следующем Connect — с новым рукопожатием и, значит, новой проверкой TLS.
// Нужен ServerTrust: после применения статуса, отзывающего доверие, открытые соединения не должны
// жить по старому состоянию (ADR «Доверие к серверу» §4.4 п. 7). На неготовой сессии ничего не делает.
func (s *Session) Interrupt() {
	s.mu.Lock()
	if s.state != StateReady {
		s.mu.Unlock()
		return
	}
	conn := s.conn
	s.conn = nil
	s.state = StateFailed
	s.lost = true
	s.mu.Unlock()
	s.noteState(StateReady, StateFailed)
	s.cfg.Diag.SessionFailed(s.cfg.DiagConn, "lost", "interrupt")
	if conn != nil {
		_ = conn.Close()
	}
}

// failConnect переводит сессию в Failed, не затирая уже наступивший Closed.
func (s *Session) failConnect(err error) error {
	s.mu.Lock()
	from := s.state
	if from != StateClosed {
		s.state = StateFailed
	} else {
		err = ErrSessionClosed
	}
	s.mu.Unlock()
	if from != StateClosed {
		s.noteState(from, StateFailed)
		s.cfg.Diag.SessionFailed(s.cfg.DiagConn, "connect", failText(err))
	}
	return err
}

// noteState пишет переход состояния в диагностику инстанса (ADR-130 §2.3).
func (s *Session) noteState(from, to State) {
	if from != to {
		s.cfg.Diag.SessionState(s.cfg.DiagConn, from.String(), to.String())
	}
}

// failText — текст причины Failed для журнала: текст sentinel-ошибки сессии
// либо класс. Подробности (адреса, текст ошибки транспорта) в журнал не идут
// (ADR-130 §2.8).
func failText(err error) string {
	for _, e := range []error{ErrHandshakeRejected, ErrProtocolVersion, ErrModeNotAccepted, ErrMalformedFrame} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	return "transport"
}

// handshakeStalled — handshake, ограниченный HandshakeStall. Истечение именно
// этого предела при живом ctx вызывающего — ErrHandshakeStall.
func (s *Session) handshakeStalled(ctx context.Context, conn ports.Connection) error {
	if s.cfg.HandshakeStall <= 0 {
		return s.handshakeCancelable(ctx, conn)
	}
	hctx, cancel := context.WithTimeout(ctx, s.cfg.HandshakeStall)
	defer cancel()
	err := s.handshakeCancelable(hctx, conn)
	if err != nil && ctx.Err() == nil && errors.Is(hctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%w (%v)", ErrHandshakeStall, s.cfg.HandshakeStall)
	}
	return err
}

// noteSilent отмечает вызов, истёкший без единого байта ответа. silentLimit
// таких подряд на одном соединении — соединение сломано: оно закрывается,
// сессия переходит в Failed как при обрыве, маршрут понижается. Следующий
// вызов переподключится — со следующего маршрута лестницы.
func (s *Session) noteSilent(conn ports.Connection) {
	s.mu.Lock()
	if s.state != StateReady || s.conn != conn {
		s.mu.Unlock()
		return
	}
	s.silent++
	if s.silent < silentLimit {
		s.mu.Unlock()
		return
	}
	s.conn = nil
	s.state = StateFailed
	s.lost = true
	s.silent = 0
	s.mu.Unlock()
	s.noteState(StateReady, StateFailed)
	s.cfg.Diag.SessionFailed(s.cfg.DiagConn, "lost", "silent")
	_ = conn.Close()
	markRouteBroken(s.cfg.Transport, s.cfg.Endpoint, conn)
}

func markRouteBroken(tr any, endpoint ports.Endpoint, conn ports.Connection) {
	if route, ok := conn.(interface{ MarkRouteBroken() bool }); ok && route.MarkRouteBroken() {
		return
	}
	if reporter, ok := tr.(BrokenReporter); ok {
		reporter.ReportBroken(endpoint)
	}
}

// noteAnswered — ответ (любой) пришёл: счёт молчания сбрасывается.
func (s *Session) noteAnswered(conn ports.Connection) {
	s.mu.Lock()
	if s.conn == conn {
		s.silent = 0
	}
	s.mu.Unlock()
}

// answerCounter считает прочитанные байты: «ни одного байта ответа»
// отличает молчащее соединение от медленного ответа.
type answerCounter struct {
	r io.Reader
	n atomic.Int64
}

func (c *answerCounter) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(int64(n))
	return n, err
}

// handshakeCancelable — handshake, прерываемый ctx (ConnectTimeout, Close).
//
// Чтение ack ctx не наблюдает: порт не даёт отменить чтение потока (§6 п. 6),
// и сервер, принявший QUIC, но молчащий на уровне протокола, держал бы
// Connect — а с ним Close и Photon_Destroy — бесконечно (QUIC keep-alive не
// даёт сработать таймеру простоя). Соединение до конца handshake принадлежит
// только Connect, поэтому при отмене оно закрывается — это и освобождает
// чтение (закрытие соединения закрывает его потоки, контракт порта). Успех,
// совпавший с отменой, не засчитывается: соединение уже закрыто.
func (s *Session) handshakeCancelable(ctx context.Context, conn ports.Connection) error {
	stop := make(chan struct{})
	closedByCancel := make(chan bool, 1)
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
			closedByCancel <- true
		case <-stop:
			closedByCancel <- false
		}
	}()
	err := s.handshake(ctx, conn)
	close(stop)
	if <-closedByCancel {
		return fmt.Errorf("session: handshake: %w", ctx.Err())
	}
	return err
}

// handshake проводит три фрейма первого стрима: auth → mode → ack.
func (s *Session) handshake(ctx context.Context, conn ports.Connection) error {
	// Доказательство устройства — до открытия стрима: соединение без exporter отвергается, не отправив ничего.
	h := Handshake{SessionToken: s.cfg.SessionToken, Mode: s.cfg.Mode, ProtocolVersion: ProtocolVersion}
	if s.cfg.Device != nil {
		var err error
		if h.DeviceKey, h.DeviceSig, err = DeviceProof(ctx, conn, s.cfg.Device, ExporterLabelAuth, DeviceAuthDomain); err != nil {
			return err
		}
	}
	st, err := conn.OpenStream(ctx)
	if err != nil {
		return fmt.Errorf("session: open handshake stream: %w", err)
	}
	// Half-close пишущей стороны после обмена: стрим handshake'а больше не
	// нужен, соединение живёт дальше.
	defer st.Close()

	if err := s.codec.WriteHandshake(st, h); err != nil {
		return err
	}

	ack, err := s.codec.ReadHandshakeAck(io.LimitReader(st, MaxAckBytes))
	if err != nil {
		return err
	}
	if !ack.OK {
		return fmt.Errorf("%w: %s", ErrHandshakeRejected, ack.Error)
	}

	// Версия проверяется ПОСЛЕ ok: если сервер отверг токен, разговор о
	// версиях не имеет смысла и увёл бы диагностику в сторону.
	//
	// Ноль = поле не прислано. Это НЕ несовместимость: развёрнутый сегодня
	// Bridge о версиях не знает (bridge-session.md §5), и отвергать его
	// значило бы сломать работающую систему этой самой проверкой.
	if ack.ProtocolVersion != 0 && ack.ProtocolVersion != ProtocolVersion {
		return fmt.Errorf("%w: server %d, client %d",
			ErrProtocolVersion, ack.ProtocolVersion, ProtocolVersion)
	}

	// Режим проверяется ПОСЛЕ версии: несовместимый протокол делает разговор
	// о режимах бессмысленным.
	//
	// Пустой Status = сервер не сообщил, и это не ошибка (bridge-session.md
	// §2.1). Но если сообщил — он обязан совпасть с запрошенным: сервер
	// молча откатывается в "action" при любой ошибке чтения mode-фрейма
	// (quic_listener.go:270-275), отвечая при этом ok:true. Без этой
	// проверки такой откат обнаруживается не здесь, а много позже — вечным
	// ожиданием в AcceptPush на соединении, где push'ей не будет.
	if want := statusForMode(s.cfg.Mode); want != "" && ack.Status != "" && ack.Status != want {
		return fmt.Errorf("%w: requested %q (expected status %q), server confirmed %q",
			ErrModeNotAccepted, s.cfg.Mode, want, ack.Status)
	}
	return nil
}

// Do отправляет action и возвращает ответ. Один action — один стрим.
//
// Не подключается неявно: на неподключённой сессии возвращает ErrNotReady
// (bridge-session.md §6, п. 5).
func (s *Session) Do(ctx context.Context, action int32, payload []byte) (Response, error) {
	// Проверка action'а — ДО обращения к состоянию и к сети: неизвестный код
	// не должен ни открывать стрим, ни зависеть от того, подключены мы или
	// нет. На границе ABI этому соответствует PHOTON_ERR_INVALID_ACTION.
	resource, err := ResourceFor(action)
	if err != nil {
		return Response{}, err
	}

	s.mu.Lock()
	switch s.state {
	case StateClosed:
		s.mu.Unlock()
		return Response{}, ErrSessionClosed
	case StateReady:
	case StateFailed:
		lost := s.lost
		s.mu.Unlock()
		if lost {
			return Response{}, ErrConnectionLost
		}
		return Response{}, fmt.Errorf("%w (state=%s)", ErrNotReady, StateFailed)
	default:
		st := s.state
		s.mu.Unlock()
		return Response{}, fmt.Errorf("%w (state=%s)", ErrNotReady, st)
	}
	conn := s.conn
	s.mu.Unlock()

	stream, err := conn.OpenStream(ctx)
	if err != nil {
		// Отмена вызывающим обрывом не считается: состояние не меняется.
		if ctx.Err() != nil {
			return Response{}, ctx.Err()
		}
		return Response{}, s.markLost(conn, fmt.Errorf("session: open action stream: %w", err))
	}
	op := &observedStream{Stream: stream}

	type result struct {
		resp Response
		err  error
	}
	done := make(chan result, 1)
	cr := &answerCounter{r: op}

	// Горутина пишет, читает и завершает поток (lifecycle.go, правило 2);
	// вызывающая горутина при отмене только прерывает его (правило 3).
	go func() {
		var r result
		started := time.Now()
		err := s.codec.WriteRequest(op, Request{
			Action: action, Resource: resource, Payload: payload,
		})
		diag.NetworkStage(ctx, "request_write", time.Since(started), err)
		if err != nil {
			r.err = err
		} else {
			started = time.Now()
			r.resp, r.err = s.codec.ReadResponse(io.LimitReader(cr, MaxResponseBytes))
			diag.NetworkStage(ctx, "response_read", time.Since(started), r.err)
		}
		if r.err == nil {
			finishOK(stream)
		} else {
			finishAbort(stream)
		}
		r.err = s.lostAfter(conn, op, r.err)
		done <- r // буферизован: горутина не ждёт ушедшего вызывающего
	}()

	answered := func(r result) (Response, error) {
		if cr.n.Load() > 0 {
			s.noteAnswered(conn)
		}
		return r.resp, r.err
	}

	select {
	case r := <-done:
		return answered(r)

	case <-ctx.Done():
		// Результат, готовый одновременно с отменой, побеждает: операция уже
		// исполнена, и выдавать её за отменённую — неправда.
		select {
		case r := <-done:
			return answered(r)
		default:
		}
		// Прерывание обеих половин (ADR-144): сервер видит отказ, а не
		// конец запроса, а Write/Read горутины выше просыпаются с
		// ErrStreamAborted — она завершается сама, сеть здесь не ждётся.
		finishAbort(stream)
		// Истёк по времени без единого байта ответа — признак молчащего
		// соединения (§4); отмена вызывающим — нет.
		if errors.Is(ctx.Err(), context.DeadlineExceeded) && cr.n.Load() == 0 {
			s.noteSilent(conn)
		}
		return Response{}, ctx.Err()
	}
}

// DoStream отправляет action, за которым может идти двоичный хвост, и/или
// принимает такой хвост в ответ. Один вызов — один стрим, как у Do.
//
// Форма закреплена ADR-049 §4. Четыре комбинации (media-transfer.md §6):
//
//   - body != nil, sink == nil — загрузка: пишется всё, что отдаст body;
//     ограничить его обязан вызывающий, объявив длину в payload'е;
//   - body == nil, sink != nil — скачивание: читается ровно объявленная сервером
//     Response.BodyLength;
//   - оба nil — обычное действие, поведение совпадает с Do;
//   - оба заданы — ошибка вызывающего, ни один байт не отправляется.
//
// СЫРОЙ ports.Stream наружу не отдаётся, и это не стилистика. Правило границы
// тела содержит две неочевидные тонкости, каждая из которых при нарушении
// теряет данные ТИХО (ADR-049 §2). Отдав стрим вызывающим, мы размножили бы
// это правило по всем местам вызова и сделали бы будущую смену формата
// переписыванием каждого из них — ровно то, ради чего Codec объявлен
// посообщенчно (ADR-034 п.4).
//
// Тело ни в одну сторону не собирается в память целиком: сигнатура принимает
// io.Reader и io.Writer, а не []byte (media-transfer.md §10).
func (s *Session) DoStream(ctx context.Context, action int32, payload []byte,
	body io.Reader, sink io.Writer) (Response, error) {

	if body != nil && sink != nil {
		return Response{}, ErrStreamDirection
	}

	resource, err := ResourceFor(action)
	if err != nil {
		return Response{}, err
	}

	s.mu.Lock()
	switch s.state {
	case StateClosed:
		s.mu.Unlock()
		return Response{}, ErrSessionClosed
	case StateReady:
	case StateFailed:
		lost := s.lost
		s.mu.Unlock()
		if lost {
			return Response{}, ErrConnectionLost
		}
		return Response{}, fmt.Errorf("%w (state=%s)", ErrNotReady, StateFailed)
	default:
		st := s.state
		s.mu.Unlock()
		return Response{}, fmt.Errorf("%w (state=%s)", ErrNotReady, st)
	}
	conn := s.conn
	s.mu.Unlock()

	stream, err := conn.OpenStream(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return Response{}, ctx.Err()
		}
		return Response{}, s.markLost(conn, fmt.Errorf("session: open media stream: %w", err))
	}
	op := &observedStream{Stream: stream}

	// body и sink вызывающего — только через границу владения (lifecycle.go,
	// правило 1). Обёртки ставятся лишь на заданные: nil остаётся nil, иначе
	// кодек увидел бы «тело есть» там, где его нет.
	f := &fence{}
	var bodyR io.Reader
	if body != nil {
		bodyR = fencedReader{f: f, r: body}
	}
	var sinkW io.Writer
	if sink != nil {
		sinkW = fencedWriter{f: f, w: sink}
	}

	type result struct {
		resp Response
		err  error
	}
	done := make(chan result, 1) // не больше одной отправки

	go func() {
		req := Request{Action: action, Resource: resource, Payload: payload}
		writeErr := s.codec.WriteRequestStream(op, req, bodyR)

		// Тело не дописано по вине ВЫЗЫВАЮЩЕГО: его body вернул ошибку.
		// Поток прерывается — сервер видит отказ, а не короткое тело, — и
		// вызывающий получает свою причину сейчас, а не по сроку ctx.
		if srcErr := f.sourceErr(); srcErr != nil {
			finishAbort(stream)
			done <- result{err: fmt.Errorf("session: read request body: %w", srcErr)}
			return
		}
		// Операция уже отдала управление (отмена): поток прерван
		// вызывающей горутиной, читать ответ некому.
		if f.isClosed() {
			return
		}

		// Ответ читается ДАЖЕ ЕСЛИ запись не удалась. Сервер вправе отказать,
		// не дочитав тело, и тогда завершение стрима с его стороны обрывает
		// незаконченную запись клиента: ошибка записи оказывается следствием,
		// а причина — в JSON-ответе. Вернуть здесь writeErr значило бы
		// показать «сбой сети» вместо «нет прав» (media-transfer.md §6).
		// Предел и тела (limitWriter), и всего чтения: заголовок ответа не может быть бесконечным.
		var limited io.Writer
		if sinkW != nil {
			limited = &limitWriter{w: sinkW, left: s.cfg.MaxStreamBody}
		}
		resp, readErr := s.codec.ReadResponseStream(io.LimitReader(op, MaxResponseBytes+s.cfg.MaxStreamBody), limited)
		var r result
		switch {
		case readErr != nil && writeErr != nil:
			// Ответа нет и запись не прошла — причина в записи, она первая.
			r = result{err: writeErr}
		case readErr != nil:
			r = result{resp: resp, err: readErr}
		default:
			r = result{resp: resp}
		}
		// Ответ и тело получены целиком — штатный конец; иначе — отказ от
		// остатка: и для сервера (он перестаёт слать), и для потока.
		if r.err == nil {
			finishOK(stream)
		} else {
			finishAbort(stream)
		}
		r.err = s.lostAfter(conn, op, r.err)
		done <- r
	}()

	select {
	case r := <-done:
		// Горутина могла ещё не выйти, но к body/sink после этой строки
		// она уже не обратится.
		f.close()
		return r.resp, r.err

	case <-ctx.Done():
		// Сначала граница: после f.close() ни body, ни sink вызывающего
		// горутина не тронет — закрытие дожидается её текущего обращения к
		// ним. Затем результат, успевший одновременно с отменой: он
		// побеждает. Иначе — прерывание обеих половин (ADR-144): сервер
		// видит отказ, горутина просыпается с ErrStreamAborted и выходит.
		// Сеть не ждётся.
		f.close()
		select {
		case r := <-done:
			return r.resp, r.err
		default:
		}
		finishAbort(stream)
		return Response{}, ctx.Err()
	}
}

// AcceptPush принимает одно push-событие. Только для ModeSubscribe:
// на action-соединении сервер UniStream'ов не открывает
// (bridge-session.md §2.4).
func (s *Session) AcceptPush(ctx context.Context) (Push, error) {
	s.mu.Lock()
	switch s.state {
	case StateClosed:
		s.mu.Unlock()
		return Push{}, ErrSessionClosed
	case StateReady:
	case StateFailed:
		lost := s.lost
		s.mu.Unlock()
		if lost {
			return Push{}, ErrConnectionLost
		}
		return Push{}, fmt.Errorf("%w (state=%s)", ErrNotReady, StateFailed)
	default:
		st := s.state
		s.mu.Unlock()
		return Push{}, fmt.Errorf("%w (state=%s)", ErrNotReady, st)
	}
	if s.cfg.Mode != ModeSubscribe {
		s.mu.Unlock()
		return Push{}, fmt.Errorf("session: AcceptPush requires mode %q, have %q",
			ModeSubscribe, s.cfg.Mode)
	}
	conn := s.conn
	s.mu.Unlock()

	stream, err := conn.AcceptUniStream(ctx)
	if err != nil {
		// Отмена вызывающим обрывом не считается.
		if ctx.Err() != nil {
			return Push{}, ctx.Err()
		}
		// Здесь сигнал критичнее всего: у ждущего события нет следующей
		// операции, на ошибке которой обрыв обнаружился бы.
		return Push{}, s.markLost(conn, fmt.Errorf("session: accept push stream: %w", err))
	}
	// Кадр события прочитан — остаток потока не нужен. Без отказа QUIC
	// держит приёмную половину до FIN, а с ней — кредит однонаправленных
	// потоков сервера (ADR-144, stream-contract.md §2).
	defer stream.StopReceiving()
	return s.codec.ReadPush(io.LimitReader(stream, MaxPushBytes))
}

// Close закрывает сессию. Идемпотентен и безопасен из любого состояния,
// включая повторный вызов и вызов во время Connect.
//
// Прецедент, ради которого это проверяется отдельным тестом: double-free в
// ipc.closeWith при двойном вызове (Phase 9) — не проявлялся при нормальной
// работе.
func (s *Session) Close() error {
	s.mu.Lock()
	if s.state == StateClosed {
		s.mu.Unlock()
		return nil
	}
	from := s.state
	s.state = StateClosed
	conn := s.conn
	s.conn = nil
	// Ровно одно закрытие канала: второй close(chan) паникует, а Close
	// обязан быть безопасен при повторном вызове.
	close(s.closeCh)
	s.mu.Unlock()
	s.noteState(from, StateClosed)
	s.cfg.Diag.SessionClosed(s.cfg.DiagConn)

	if conn != nil {
		return conn.Close()
	}
	return nil
}
