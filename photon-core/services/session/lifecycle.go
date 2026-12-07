package session

import (
	"errors"
	"io"
	"net"
	"sync"

	"github.com/wiloris/photon/photon-core/ports"
)

// Жизненный цикл одной операции Do/DoStream (ADR-144, docs/stream-contract.md;
// bridge-session.md §6 п. 6–7).
//
// Четыре правила:
//
//  1. ВЛАДЕНИЕ. body и sink принадлежат вызывающему. После возврата
//     Do/DoStream ни одна внутренняя горутина к ним не обращается: каждый
//     body.Read и sink.Write идёт через fence, и возврат сначала закрывает
//     её. Закрытие ждёт только уже идущего вызова объекта вызывающего, не
//     сети.
//
//  2. ЗАВЕРШЕНИЕ ПОТОКА. Успешная операция заканчивает поток штатно: Close
//     (конец данных) и StopReceiving (ответ получен — остальное не нужно, а
//     без отказа QUIC держит поток до FIN, которого может не быть). Любой
//     другой исход — Abort и StopReceiving: удалённая сторона видит
//     прерывание (где транспорт его различает), а не короткое тело.
//
//  3. ОТМЕНА БЕЗ ОЖИДАНИЯ СЕТИ. При отмене вызывающая горутина сама зовёт
//     Abort и StopReceiving — порт разрешает это параллельно с Write/Read
//     горутины операции, и они её будят. Close из вызывающей горутины не
//     зовётся никогда: он параллелен Write, что порт запрещает.
//
//  4. ПОТЕРЯ СОЕДИНЕНИЯ. Ошибка потока, относящаяся к соединению
//     (ports.ErrConnectionClosed), переводит сессию в Failed
//     (ErrConnectionLost). Сброс одного потока — нет.

// errAbandoned — операция уже вернула управление вызывающему, и его
// body/sink недоступны. Наружу не выходит: вызывающий получает свою причину.
var errAbandoned = errors.New("session: operation returned to caller")

// fence — граница владения объектами вызывающего на одну операцию.
type fence struct {
	mu     sync.Mutex
	closed bool
	srcErr error // первая ошибка body.Read, кроме io.EOF
}

// close запрещает дальнейшие обращения. Возвращается после того, как
// завершился вызов body/sink, идущий в этот момент.
func (f *fence) close() {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
}

// isClosed — операция уже отдала управление вызывающему.
func (f *fence) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

// sourceErr — ошибка, которую вернул body вызывающего.
func (f *fence) sourceErr() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.srcErr
}

// fencedReader — body за границей владения. Скрывает WriterTo источника
// намеренно: io.Copy обязан читать только через Read.
type fencedReader struct {
	f *fence
	r io.Reader
}

func (r fencedReader) Read(p []byte) (int, error) {
	r.f.mu.Lock()
	defer r.f.mu.Unlock()
	if r.f.closed {
		return 0, errAbandoned
	}
	n, err := r.r.Read(p)
	if err != nil && err != io.EOF && r.f.srcErr == nil {
		r.f.srcErr = err
	}
	return n, err
}

// fencedWriter — sink за границей владения.
type fencedWriter struct {
	f *fence
	w io.Writer
}

func (w fencedWriter) Write(p []byte) (int, error) {
	w.f.mu.Lock()
	defer w.f.mu.Unlock()
	if w.f.closed {
		return 0, errAbandoned
	}
	return w.w.Write(p)
}

// observedStream запоминает первую транспортную ошибку потока: кодек
// заменяем (Config.Codec) и часть причин заворачивает через %v, поэтому о
// судьбе соединения судим по ошибке самого потока.
type observedStream struct {
	ports.Stream
	mu  sync.Mutex
	err error
}

func (o *observedStream) record(err error) {
	if err == nil || err == io.EOF {
		return
	}
	o.mu.Lock()
	if o.err == nil {
		o.err = err
	}
	o.mu.Unlock()
}

func (o *observedStream) Read(p []byte) (int, error) {
	n, err := o.Stream.Read(p)
	o.record(err)
	return n, err
}

func (o *observedStream) Write(p []byte) (int, error) {
	n, err := o.Stream.Write(p)
	o.record(err)
	return n, err
}

// connectionLost — ошибка потока означает смерть соединения.
//
// Признак — ports.ErrConnectionClosed (ADR-144). net.ErrClosed принимается
// тоже: им отвечают ошибки соединения quic-go, и транспорт, ещё не
// переведённый на sentinel порта, не должен выпадать из классификации.
func connectionLost(err error) bool {
	return err != nil && (errors.Is(err, ports.ErrConnectionClosed) || errors.Is(err, net.ErrClosed))
}

// lostAfter — если поток op сообщил о потере соединения, переводит сессию в
// Failed и возвращает err, обёрнутую ErrConnectionLost. Иначе — err как есть.
func (s *Session) lostAfter(conn ports.Connection, op *observedStream, err error) error {
	op.mu.Lock()
	streamErr := op.err
	op.mu.Unlock()
	if err == nil || !connectionLost(streamErr) {
		return err
	}
	return s.markLost(conn, err)
}

// finishOK — штатное завершение обеих половин после полученного ответа.
func finishOK(st ports.Stream) {
	_ = st.Close()
	_ = st.StopReceiving()
}

// finishAbort — прерывание обеих половин. Безопасен из любой горутины.
func finishAbort(st ports.Stream) {
	_ = st.Abort()
	_ = st.StopReceiving()
}
