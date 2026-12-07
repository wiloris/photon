package pion

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/pion/sctp"
	"github.com/wiloris/photon/photon-core/ports"
)

// Признак направления — первый байт вновь открытого потока.
//
// SCTP-поток двунаправлен, как и WebRTC DataChannel: нативных
// однонаправленных потоков не даёт ни один рассмотренный кандидат
// (ADR-043 §3). Но ADR-016 делает OpenUniStream/AcceptUniStream обязательными
// для ВСЕХ адаптеров, поэтому направление выражается соглашением поверх — тем
// же приёмом, что во флаге кадра adapters/tcp (WIRE_FORMAT.md), только здесь
// один байт поверх готового мультиплексора.
const (
	dirBidi = byte(0x01)
	dirUni  = byte(0x02)
)

var (
	_ ports.Stream     = (*stream)(nil)
	_ ports.SendStream = (*sendStream)(nil)
	_ ports.RecvStream = (*recvStream)(nil)
)

// sctpReader приводит message-oriented чтение SCTP к БАЙТОВОМУ потоку, который
// обещает ports.Stream (transport.go: Stream — это io.Reader/io.Writer).
//
// Без него контракт порта нарушается, причём МОЛЧА и с подменой данных.
// Механизм (pion/sctp v1.8.37, reassembly_queue.go:299-311): если буфер короче
// пришедшего сообщения, очередь НИЧЕГО не копирует в буфер, оставляет сообщение
// в очереди и возвращает `n` = размер ВСЕГО сообщения вместе с
// io.ErrShortBuffer. Стандартный io.ReadFull, получив n >= запрошенного,
// СБРАСЫВАЕТ ошибку (io.ReadAtLeast: `if n >= min { err = nil }`) — и отдаёт
// вызывающему нетронутый, то есть нулевой, буфер без единого признака отказа.
//
// Найдено двухпроцессным acceptance ADR-075: заголовок кадра читался как
// 00 00 00 00, сообщение приходило пустым, ошибки не было. Существующие тесты
// этого не показывали, потому что все они читают буфером РОВНО в размер
// сообщения (`make([]byte, 4)` под "ping"), а при точном совпадении ветка
// короткого буфера не исполняется вовсе.
//
// Читатель обязан быть ОДИН на поток: он держит непрочитанный хвост сообщения.
type sctpReader struct {
	s   *sctp.Stream
	rem []byte // хвост последнего SCTP-сообщения, не поместившийся в буфер
}

func (r *sctpReader) Read(p []byte) (int, error) {
	if len(r.rem) > 0 {
		n := copy(p, r.rem)
		r.rem = r.rem[n:]
		return n, nil
	}
	if len(p) == 0 {
		return 0, nil
	}
	n, err := r.s.Read(p)
	if err == nil {
		return n, nil
	}
	if !errors.Is(err, io.ErrShortBuffer) {
		return n, err
	}
	// n — размер целого сообщения, а НЕ число скопированных байт: в p не
	// записано ничего, и сообщение осталось в очереди. Перечитываем его
	// целиком, отдаём сколько просили, остальное держим до следующего Read.
	whole := make([]byte, n)
	got, err := r.s.Read(whole)
	if err != nil {
		return 0, err
	}
	copied := copy(p, whole[:got])
	r.rem = append(r.rem[:0], whole[copied:got]...)
	return copied, nil
}

// streamPair — поток вместе со своим единственным читателем, пределом
// исходящего SCTP-сообщения и состоянием завершения (ADR-144,
// docs/stream-contract.md). Указатель: состояние общее у всех обёрток потока.
//
// Чего SCTP не умеет и что здесь НЕ изображается: прервать один поток иначе,
// чем закрыть его. Сброс потока (RFC 6525) — единственный механизм, и пир
// видит его как io.EOF. Поэтому Abort гарантирует только локальное: Write
// больше не идёт. Служебный байт «прервано» был бы протоколом поверх потока,
// закрытие ассоциации — обрывом всех потоков сессии.
type streamPair struct {
	s   *sctp.Stream
	r   *sctpReader
	max uint32
	// dead — сессия отказала или потеряла собеседника. Функция, а не канал:
	// канал failed после установления не закрывается (establish и fail делят
	// один sync.Once, ADR-044 §5), и потерю собеседника видно только по флагу
	// peerLost — найдено тестом p2phost TestNetworkFailureClosesWithFailed.
	dead func() bool

	mu      sync.Mutex
	aborted bool
	stopped bool
	// readMu — Read вызывающего и фоновое дочитывание после StopReceiving
	// не идут одновременно: у потока один читатель.
	readMu sync.Mutex
}

func newStreamPair(s *sctp.Stream, maxMessage uint32, dead func() bool) *streamPair {
	return &streamPair{s: s, r: &sctpReader{s: s}, max: maxMessage, dead: dead}
}

var (
	errAborted = fmt.Errorf("pion: sending aborted: %w", ports.ErrStreamAborted)
	errStopped = fmt.Errorf("pion: receiving stopped: %w", ports.ErrStreamAborted)
)

// sessionDead — сессия уже отказала. Best effort (stream-contract.md §6):
// ассоциация может закрыть поток раньше, чем адаптер узнает об отказе, и
// тогда Read успеет вернуть io.EOF.
func (p *streamPair) sessionDead() bool {
	return p.dead != nil && p.dead()
}

// mapErr — ошибка потока на языке порта: при отказавшей сессии —
// ErrConnectionClosed вместе с ErrSessionFailed (и никогда io.EOF).
func (p *streamPair) mapErr(err error) error {
	if err == nil || !p.sessionDead() {
		return err
	}
	// Обе ошибки порта сразу: для ports.Stream это смерть соединения
	// (ADR-144), для ports.P2P — отказ сессии (ErrSessionFailed). Это одно
	// событие, и errors.Is истинно для каждого из двух контрактов.
	if err == io.EOF {
		return fmt.Errorf("%w: %w: pion: peer lost", ports.ErrConnectionClosed, ports.ErrSessionFailed)
	}
	return fmt.Errorf("%w: %w: %w", ports.ErrConnectionClosed, ports.ErrSessionFailed, err)
}

func (p *streamPair) isStopped() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stopped
}

func (p *streamPair) read(b []byte) (int, error) {
	// Отказ проверяется ДО readMu: после StopReceiving мьютекс держит фоновое
	// дочитывание до конца потока, и Read вызывающего ждал бы его, вместо
	// того чтобы сразу вернуть ErrStreamAborted (найдено прогоном набора
	// контракта под -race).
	if p.isStopped() {
		return 0, errStopped
	}
	p.readMu.Lock()
	defer p.readMu.Unlock()
	if p.isStopped() {
		return 0, errStopped
	}
	n, err := p.r.Read(b)
	if err != nil && p.isStopped() {
		return n, errStopped // разбужен дедлайном из StopReceiving
	}
	return n, p.mapErr(err)
}

// abort — локальное прерывание отправки и сброс исходящего направления:
// пир видит io.EOF (удалённого сигнала прерывания у SCTP нет). Приём не
// затрагивается — сброс исходящего направления остаётся half-close.
func (p *streamPair) abort() error {
	p.mu.Lock()
	if p.aborted {
		p.mu.Unlock()
		return nil
	}
	p.aborted = true
	p.mu.Unlock()
	_ = p.s.Close()
	return nil
}

// close — штатный конец данных (half-close по контракту SendStream). У SCTP
// это сброс исходящего направления потока; приём продолжает работать до
// конца данных с той стороны. После abort — пустая операция.
func (p *streamPair) close() error {
	p.mu.Lock()
	aborted := p.aborted
	p.mu.Unlock()
	if aborted {
		return nil
	}
	return p.mapErr(p.s.Close())
}

// stopReceiving будит идущий Read дедлайном и дочитывает остаток в фоне до
// конца потока или сессии. Пиру отказ не сообщается — у SCTP нет «прекрати
// слать» для одного потока, — но непрочитанное не копится в ассоциации и не
// занимает окно приёма, общее для всех её потоков.
func (p *streamPair) stopReceiving() error {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return nil
	}
	p.stopped = true
	p.mu.Unlock()
	_ = p.s.SetReadDeadline(time.Now())
	go func() {
		p.readMu.Lock() // идущий Read вызывающего уже вернулся
		defer p.readMu.Unlock()
		_ = p.s.SetReadDeadline(time.Time{})
		buf := make([]byte, 64<<10)
		for {
			if _, err := p.r.Read(buf); err != nil {
				return
			}
		}
	}()
	return nil
}

func (p *streamPair) write(b []byte) (int, error) {
	p.mu.Lock()
	aborted := p.aborted
	p.mu.Unlock()
	if aborted {
		return 0, errAborted
	}
	n, err := p.writeRaw(b)
	if err != nil {
		p.mu.Lock()
		aborted = p.aborted
		p.mu.Unlock()
		if aborted {
			return n, errAborted // Abort пришёл посреди записи, кусками по MaxMessageSize
		}
	}
	return n, p.mapErr(err)
}

// writeRaw — вторая половина приведения SCTP к байтовому потоку, симметричная
// sctpReader.
//
// io.Writer предела длины не имеет: байтовый поток обязан принять любой срез.
// SCTP же ограничивает ОДНО сообщение — pion отвергает запись длиннее
// Association.MaxMessageSize() (по умолчанию 65536) ошибкой
// ErrOutboundPacketTooLarge. Найдено тем же двухпроцессным acceptance:
// кадр в 1 MiB не уходил вовсе, `Send` возвращал «outbound packet larger than
// maximum message size: 65536».
//
// Предел спрашивается у ассоциации в рантайме, а не зашивается константой:
// он согласуется сторонами и может отличаться от умолчания.
//
// Дробление безопасно ровно потому, что приём собран в байтовый поток:
// границы SCTP-сообщений на той стороне уже ничего не значат. До правки
// sctpReader это дробление молча резало бы сообщения на части.
func (p *streamPair) writeRaw(b []byte) (int, error) {
	if p.max == 0 || len(b) <= int(p.max) {
		return p.s.Write(b)
	}
	written := 0
	for written < len(b) {
		end := written + int(p.max)
		if end > len(b) {
			end = len(b)
		}
		n, err := p.s.Write(b[written:end])
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

// stream — двунаправленный поток.
type stream struct{ p *streamPair }

func (s *stream) Read(b []byte) (int, error)  { return s.p.read(b) }
func (s *stream) Write(b []byte) (int, error) { return s.p.write(b) }
func (s *stream) Close() error                { return s.p.close() }
func (s *stream) Abort() error                { return s.p.abort() }
func (s *stream) StopReceiving() error        { return s.p.stopReceiving() }

// sendStream — пишущая половина однонаправленного потока.
type sendStream struct{ p *streamPair }

func (s *sendStream) Write(b []byte) (int, error) { return s.p.write(b) }
func (s *sendStream) Close() error                { return s.p.close() }
func (s *sendStream) Abort() error                { return s.p.abort() }

// recvStream — читающая половина. Метода записи нет по типу: нарушение
// направления не выражается в API вовсе, а не проверяется в рантайме.
type recvStream struct{ p *streamPair }

func (s *recvStream) Read(b []byte) (int, error) { return s.p.read(b) }
func (s *recvStream) StopReceiving() error       { return s.p.stopReceiving() }

// writeDirection пишет признак направления первым байтом, до прикладных
// данных.
func writeDirection(s *sctp.Stream, dir byte) error {
	if _, err := s.Write([]byte{dir}); err != nil {
		return fmt.Errorf("pion: write stream direction: %w", err)
	}
	return nil
}

// readDirection читает признак направления. Неизвестное значение отвергает
// поток, но не рушит соединение (p2p-session.md §7).
//
// Читает через sctpReader того же потока, а не напрямую: иначе хвост
// сообщения, в котором признак пришёл бы не один, терялся бы безвозвратно.
func readDirection(r *sctpReader) (byte, error) {
	var b [1]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, fmt.Errorf("pion: read stream direction: %w", err)
	}
	switch b[0] {
	case dirBidi, dirUni:
		return b[0], nil
	default:
		return 0, fmt.Errorf("pion: unknown stream direction 0x%02x", b[0])
	}
}
