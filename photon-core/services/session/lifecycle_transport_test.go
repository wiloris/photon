package session_test

// Жизненный цикл Do/DoStream на НАСТОЯЩИХ транспортах (lifecycle.go, ADR-144).
//
// Почему не fakeConn: дефекты, ради которых написаны эти тесты, видны только
// там, где есть flow control, лимит потоков, сброс потока и смерть
// соединения — net.Pipe ничего из этого не воспроизводит. Сценарии — S1–S7b
// исследования потоков 2026-11-05.
//
// Импорт адаптеров — тестовая зависимость внешнего пакета session_test;
// production-код session знает только ports.

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	quicadapter "github.com/wiloris/photon/photon-core/adapters/quic"
	tcpadapter "github.com/wiloris/photon/photon-core/adapters/tcp"
	"github.com/wiloris/photon/photon-core/ports"
	photonpb "github.com/wiloris/photon/photon-core/protobuf"
	"github.com/wiloris/photon/photon-core/services/session"
)

var (
	actUpload   = int32(photonpb.Action_ACTION_CONV_MEDIA_UPLOAD)
	actDownload = int32(photonpb.Action_ACTION_CONV_MEDIA_DOWNLOAD)
)

// ── оснастка ───────────────────────────────────────────────────────────────

// srvStream — поток запроса на стороне сервера, одинаковый для QUIC и TCP.
type srvStream struct {
	r         *bufio.Reader
	w         io.Writer
	closeW    func() error
	abort     func() // прервать ЭТОТ поток (сброс), не соединение
	abortConn func()
	finish    func() // finishStream Photon Server: Close пишущей половины и CancelRead приёмной
}

func (s srvStream) frames() error {
	if _, err := s.r.ReadBytes('\n'); err != nil {
		return err
	}
	_, err := s.r.ReadBytes('\n')
	return err
}

// body читает до n байт тела. Возвращает принятое и ошибку чтения
// (nil — тело целиком или чистый EOF раньше).
func (s srvStream) body(n int64) (int64, error) {
	got, err := io.CopyN(io.Discard, s.r, n)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return got, err
}

// clientAborted — то же правило, что wire.ClientAborted Photon Server.
func clientAborted(err error) bool {
	var se *quicgo.StreamError
	if errors.As(err, &se) {
		return se.Remote
	}
	return errors.Is(err, ports.ErrStreamAborted)
}

type bridge struct {
	addr     string
	tr       ports.Transport
	accepted atomic.Int64
}

func testTLS(t *testing.T) (srv, cli *tls.Config) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		NotBefore:   time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	leaf, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: k}}},
		&tls.Config{RootCAs: pool, ServerName: "localhost"}
}

func ackHandshake(st io.ReadWriter) {
	br := bufio.NewReader(st)
	_, _ = br.ReadBytes('\n')
	_, _ = br.ReadBytes('\n')
	_, _ = st.Write([]byte(`{"ok":true,"data":{"status":"ready"}}` + "\n"))
}

// startBridge — Bridge-подобный сервер: handshake на первом потоке, каждый
// следующий поток — в handle, после него — finish, как в Photon Server.
func startBridge(t *testing.T, kind string, handle func(srvStream)) *bridge {
	t.Helper()
	b := &bridge{}
	srvTLS, cliTLS := testTLS(t)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	serve := func(accept func(context.Context) (srvStream, error)) {
		for {
			st, err := accept(ctx)
			if err != nil {
				return
			}
			b.accepted.Add(1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				handle(st)
				st.finish()
			}()
		}
	}
	switch kind {
	case "quic":
		srvTLS.NextProtos = []string{"photon-quic-v1"}
		ln, err := quicgo.ListenAddr("127.0.0.1:0", srvTLS, &quicgo.Config{})
		if err != nil {
			t.Fatal(err)
		}
		b.addr = ln.Addr().String()
		cliTLS.NextProtos = []string{"photon-quic-v1"}
		b.tr = quicadapter.New(quicadapter.Config{TLSConfig: cliTLS})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				conn, err := ln.Accept(ctx)
				if err != nil {
					return
				}
				hs, err := conn.AcceptStream(ctx)
				if err != nil {
					continue
				}
				ackHandshake(hs)
				_ = hs.Close()
				go serve(func(ctx context.Context) (srvStream, error) {
					st, err := conn.AcceptStream(ctx)
					if err != nil {
						return srvStream{}, err
					}
					return srvStream{r: bufio.NewReaderSize(st, 64<<10), w: st, closeW: st.Close,
						abort:     func() { st.CancelWrite(0x704); st.CancelRead(0x704) },
						abortConn: func() { _ = conn.CloseWithError(0x1, "abort") },
						finish:    func() { _ = st.Close(); st.CancelRead(0) }}, nil
				})
			}
		}()
		t.Cleanup(func() { cancel(); _ = ln.Close(); wg.Wait() })
	case "tcp":
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		b.addr = ln.Addr().String()
		b.tr = tcpadapter.New(tcpadapter.Config{TLSConfig: cliTLS})
		var mu sync.Mutex
		var conns []*tcpadapter.Conn
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				nc, err := ln.Accept()
				if err != nil {
					return
				}
				c, err := tcpadapter.Server(ctx, nc, srvTLS, tcpadapter.Limits{})
				if err != nil {
					continue
				}
				mu.Lock()
				conns = append(conns, c)
				mu.Unlock()
				hs, err := c.AcceptStream(ctx)
				if err != nil {
					continue
				}
				ackHandshake(hs)
				_ = hs.Close()
				go serve(func(ctx context.Context) (srvStream, error) {
					st, err := c.AcceptStream(ctx)
					if err != nil {
						return srvStream{}, err
					}
					ts := st.(*tcpadapter.Stream)
					return srvStream{r: bufio.NewReaderSize(st, 64<<10), w: st, closeW: st.Close,
						abort:     func() { _ = st.Abort() },
						abortConn: func() { _ = c.Close() },
						finish:    func() { _ = ts.Close(); ts.CancelRead() }}, nil
				})
			}
		}()
		t.Cleanup(func() {
			cancel()
			_ = ln.Close()
			mu.Lock()
			for _, c := range conns {
				_ = c.Close()
			}
			mu.Unlock()
			wg.Wait()
		})
	default:
		t.Fatalf("unknown transport %q", kind)
	}
	return b
}

func dialBridge(t *testing.T, b *bridge) *session.Session {
	t.Helper()
	s, err := session.New(session.Config{Transport: b.tr, Endpoint: ports.Endpoint(b.addr),
		SessionToken: "tok", Mode: session.ModeAction})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return s
}

func bothTransports(t *testing.T, f func(t *testing.T, kind string)) {
	for _, k := range []string{"quic", "tcp"} {
		t.Run(k, func(t *testing.T) { f(t, k) })
	}
}

// opGoroutines — сколько горутин операций Do/DoStream сейчас живо.
func opGoroutines() int {
	buf := make([]byte, 16<<20)
	n := runtime.Stack(buf, true)
	st := string(buf[:n])
	return strings.Count(st, "session.(*Session).DoStream.func") + strings.Count(st, "session.(*Session).Do.func")
}

func waitGoroutines(want int, within time.Duration) int {
	deadline := time.Now().Add(within)
	for {
		got := opGoroutines()
		if got <= want || time.Now().After(deadline) {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// source — тело загрузки: limit байт, после failAt (если > 0) — ошибка.
type source struct {
	limit, failAt int64
	err           error
	n             atomic.Int64
}

func (s *source) Read(p []byte) (int, error) {
	n := s.n.Load()
	if s.failAt > 0 && n >= s.failAt {
		return 0, s.err
	}
	if n >= s.limit {
		return 0, io.EOF
	}
	max := s.limit - n
	if s.failAt > 0 && s.failAt-n < max {
		max = s.failAt - n
	}
	if int64(len(p)) > max {
		p = p[:max]
	}
	for i := range p {
		p[i] = 'x'
	}
	s.n.Add(int64(len(p)))
	return len(p), nil
}

// plainSink намеренно без синхронизации: после возврата DoStream вызывающий
// вправе читать его без блокировок, и обращение внутренней горутины race
// detector поймает как гонку.
type plainSink struct{ n int64 }

func (p *plainSink) Write(b []byte) (int, error) { p.n += int64(len(b)); return len(b), nil }

func serverOutcome(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: сервер не увидел исхода за 5 с", what)
	}
	return nil
}

// ── S2: штатная передача ───────────────────────────────────────────────────

func TestLifecycle_S2_UploadCompletes(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		const size = 1 << 20
		got := make(chan int64, 1)
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			n, _ := s.body(size)
			_, _ = s.w.Write([]byte(`{"ok":true,"data":{"media_id":"m"}}` + "\n"))
			_ = s.closeW()
			got <- n
		})
		s := dialBridge(t, b)
		base := opGoroutines()
		resp, err := s.DoStream(context.Background(), actUpload, []byte(`{}`), &source{limit: size}, nil)
		if err != nil || !resp.OK {
			t.Fatalf("DoStream = %+v, %v", resp, err)
		}
		if n := <-got; n != size {
			t.Fatalf("сервер принял %d из %d", n, size)
		}
		if left := waitGoroutines(base, 2*time.Second); left > base {
			t.Fatalf("после штатного завершения осталось горутин операции: %d", left-base)
		}
	})
}

func TestLifecycle_S2_DownloadCompletes(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		const size = 1 << 20
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			_, _ = fmt.Fprintf(s.w, `{"ok":true,"body_length":%d,"data":{"media_id":"m"}}`+"\n", size)
			_, _ = s.w.Write(make([]byte, size))
			_ = s.closeW()
		})
		s := dialBridge(t, b)
		sink := &plainSink{}
		resp, err := s.DoStream(context.Background(), actDownload, []byte(`{}`), nil, sink)
		if err != nil || !resp.OK || sink.n != size {
			t.Fatalf("DoStream = %+v, %v; в sink %d из %d", resp, err, sink.n, size)
		}
	})
}

// Штатный Do проходит много раз подряд: после ответа поток освобождается
// обеими сторонами, и кредит потоков пира возвращается (QUIC — 100).
func TestLifecycle_S2_ManyDoReleaseStreams(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			_, _ = s.w.Write([]byte(`{"ok":true,"data":{}}` + "\n"))
			_ = s.closeW()
		})
		s := dialBridge(t, b)
		for i := 0; i < 250; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			resp, err := s.Do(ctx, 100, []byte(`{}`))
			cancel()
			if err != nil || !resp.OK {
				t.Fatalf("Do #%d = %+v, %v", i, resp, err)
			}
		}
	})
}

// ── S1: отмена загрузки ────────────────────────────────────────────────────

// Сервер видит ПРЕРЫВАНИЕ, а не короткое тело; body не читается после
// возврата; горутина операции выходит без ответа сервера.
func TestLifecycle_S1_CancelledUploadIsAbortForServer(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		const declared = 64 << 20
		got := make(chan error, 1)
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			buf := make([]byte, 32<<10)
			var err error
			for n := int64(0); n < declared; {
				var k int
				k, err = s.r.Read(buf)
				n += int64(k)
				if err != nil {
					break
				}
				time.Sleep(2 * time.Millisecond) // медленный приёмник
			}
			got <- err
		})
		s := dialBridge(t, b)
		base := opGoroutines()
		body := &source{limit: declared}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := s.DoStream(ctx, actUpload, []byte(`{}`), body, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("DoStream = %v, want DeadlineExceeded", err)
		}
		at := body.n.Load()
		if serr := serverOutcome(t, got, "отмена загрузки"); !clientAborted(serr) {
			t.Fatalf("сервер увидел %v — нужна отмена клиентом, не короткое тело и не сбой", serr)
		}
		if left := waitGoroutines(base, 2*time.Second); left > base {
			t.Fatalf("горутина отменённой загрузки не вышла без ответа сервера: %d", left-base)
		}
		if after := body.n.Load(); after != at {
			t.Fatalf("body прочитан после возврата DoStream: %d байт", after-at)
		}
		if s.State() != session.StateReady {
			t.Fatalf("отмена изменила состояние сессии: %s", s.State())
		}
	})
}

// ── S3: ошибка чтения источника ────────────────────────────────────────────

var errDisk = errors.New("disk read error")

func TestLifecycle_S3_SourceErrorAbortsPromptlyWithCause(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		const declared = 4 << 20
		got := make(chan error, 1)
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			_, err := s.body(declared)
			got <- err
		})
		s := dialBridge(t, b)
		base := opGoroutines()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		t0 := time.Now()
		_, err := s.DoStream(ctx, actUpload, []byte(`{}`), &source{limit: declared, failAt: 1 << 20, err: errDisk}, nil)
		if el := time.Since(t0); el > time.Second {
			t.Fatalf("ошибка источника замаскирована ожиданием: возврат через %v", el)
		}
		if !errors.Is(err, errDisk) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("причина потеряна: %v", err)
		}
		if serr := serverOutcome(t, got, "ошибка источника"); !clientAborted(serr) {
			t.Fatalf("сервер увидел %v — неполное тело не должно выглядеть ни целым, ни коротким", serr)
		}
		if s.State() != session.StateReady {
			t.Fatalf("ошибка источника сменила состояние сессии: %s", s.State())
		}
		if left := waitGoroutines(base, 2*time.Second); left > base {
			t.Fatalf("осталось горутин операции: %d", left-base)
		}
	})
}

// ── S4: потеря соединения ──────────────────────────────────────────────────

func TestLifecycle_S4_ConnectionLossMidTransfer(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			_, _ = s.body(1 << 20)
			s.abortConn()
		})
		s := dialBridge(t, b)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := s.DoStream(ctx, actUpload, []byte(`{}`), &source{limit: 64 << 20}, nil)
		if !errors.Is(err, session.ErrConnectionLost) {
			t.Fatalf("DoStream = %v, want ErrConnectionLost", err)
		}
		if st := s.State(); st != session.StateFailed {
			t.Fatalf("State = %s после потери соединения, want failed", st)
		}
		if _, err := s.Do(context.Background(), 100, []byte(`{}`)); !errors.Is(err, session.ErrConnectionLost) {
			t.Fatalf("следующий Do = %v, want ErrConnectionLost", err)
		}
	})
}

func TestLifecycle_S4_ConnectionLossWhileAwaitingDoResponse(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			s.abortConn()
		})
		s := dialBridge(t, b)
		_, err := s.Do(context.Background(), 100, []byte(`{}`))
		if !errors.Is(err, session.ErrConnectionLost) || s.State() != session.StateFailed {
			t.Fatalf("Do = %v, State = %s; want ErrConnectionLost и failed", err, s.State())
		}
	})
}

// Сброс ОДНОГО потока сервером — не потеря соединения: сессия остаётся
// Ready, следующий вызов проходит. Страж ложного срабатывания.
func TestLifecycle_S4_StreamResetIsNotConnectionLoss(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		var n atomic.Int64
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			if n.Add(1) == 1 {
				_, _ = fmt.Fprintf(s.w, `{"ok":true,"body_length":%d}`+"\n", 1<<20)
				_, _ = s.w.Write(make([]byte, 4096))
				s.abort()
				return
			}
			_, _ = s.w.Write([]byte(`{"ok":true,"data":{}}` + "\n"))
			_ = s.closeW()
		})
		s := dialBridge(t, b)
		_, err := s.DoStream(context.Background(), actDownload, []byte(`{}`), nil, &plainSink{})
		if err == nil {
			t.Fatal("сброс потока должен дать ошибку операции")
		}
		if errors.Is(err, session.ErrConnectionLost) || s.State() != session.StateReady {
			t.Fatalf("сброс потока принят за потерю соединения: %v, State = %s", err, s.State())
		}
		if resp, err := s.Do(context.Background(), 100, []byte(`{}`)); err != nil || !resp.OK {
			t.Fatalf("следующий Do на живом соединении = %+v, %v", resp, err)
		}
	})
}

// ── S6: массовая отмена при молчащем сервере ───────────────────────────────

// 100 последовательных отмен в ожидании ответа: сервер не отвечает НИКОГДА.
// Горутины клиента освобождаются без его ответа; сервер узнаёт об отмене
// каждого потока; на QUIC лимит в 100 потоков не исчерпывается, и вызов
// №101 доходит до сервера. До ADR-144 клиент об отмене не сообщал вовсе, и
// вызов №101 вставал (исследование потоков, S6).
func TestLifecycle_S6_MassCancelReleasesWithoutServer(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		hold := make(chan struct{})
		var aborted atomic.Int64
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			if _, err := s.body(1 << 30); clientAborted(err) {
				// Как Photon Server (gateway/convapi, wire.ClientAborted): отмена
				// замечена — исполнитель выходит, finishStream освобождает поток.
				// Сервер, который держал бы исполнителя и после отмены, держал бы
				// и свой лимит потоков: клиент это исправить не может.
				aborted.Add(1)
				return
			}
			<-hold
		})
		t.Cleanup(func() { close(hold) })
		s := dialBridge(t, b)
		base := opGoroutines()
		const N = 100
		for i := 0; i < N; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			_, err := s.DoStream(ctx, actUpload, []byte(`{}`), &source{limit: 1024}, nil)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("вызов %d = %v, want DeadlineExceeded", i, err)
			}
		}
		if left := waitGoroutines(base, 2*time.Second); left > base {
			t.Fatalf("после %d отмен висит %d горутин — сервер молчит, но ждать его не должны", N, left-base)
		}
		before := b.accepted.Load()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, _ = s.DoStream(ctx, actUpload, []byte(`{}`), &source{limit: 1024}, nil)
		cancel()
		if b.accepted.Load() == before {
			t.Fatalf("вызов №%d не дошёл до сервера: брошенные потоки держат лимит", N+1)
		}
		deadline := time.Now().Add(2 * time.Second)
		for aborted.Load() < N && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if aborted.Load() < N {
			t.Fatalf("сервер увидел отмену в %d из %d потоков", aborted.Load(), N)
		}
	})
}

// ── S7/S7b: отмена скачивания ──────────────────────────────────────────────

// Сервер узнаёт об отказе: его запись прерывается, файл целиком не уходит.
func TestLifecycle_S7_CancelledDownloadStopsServer(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		const size = 256 << 20
		res := make(chan error, 1)
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			_, _ = fmt.Fprintf(s.w, `{"ok":true,"body_length":%d}`+"\n", size)
			chunk := make([]byte, 64<<10)
			var err error
			for n := 0; n < size && err == nil; n += len(chunk) {
				_, err = s.w.Write(chunk)
			}
			res <- err
		})
		s := dialBridge(t, b)
		base := opGoroutines()
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, _ = s.DoStream(ctx, actDownload, []byte(`{}`), nil, &plainSink{})
		err := serverOutcome(t, res, "отказ от скачивания")
		if err == nil {
			t.Fatal("после отмены сервер передал файл целиком")
		}
		if !clientAborted(err) {
			t.Fatalf("сервер увидел %v, want отказ клиента", err)
		}
		if left := waitGoroutines(base, 2*time.Second); left > base {
			t.Fatalf("горутина отменённого скачивания не вышла: %d", left-base)
		}
	})
}

// После возврата DoStream в sink вызывающего не пишется ни байта.
// Под -race обращение к plainSink после возврата — DATA RACE.
func TestLifecycle_S7b_NoSinkWriteAfterCancel(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			_, _ = fmt.Fprintf(s.w, `{"ok":true,"body_length":%d}`+"\n", 64<<20)
			chunk := make([]byte, 32<<10)
			for {
				if _, err := s.w.Write(chunk); err != nil {
					return
				}
				time.Sleep(time.Millisecond)
			}
		})
		s := dialBridge(t, b)
		sink := &plainSink{}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := s.DoStream(ctx, actDownload, []byte(`{}`), nil, sink)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("DoStream = %v, want DeadlineExceeded", err)
		}
		at := sink.n
		time.Sleep(300 * time.Millisecond)
		if sink.n != at {
			t.Fatalf("в sink записано после возврата DoStream: %d байт", sink.n-at)
		}
	})
}

// ── S5: гонка отмены и завершения ──────────────────────────────────────────

// Неоднозначный исход («сервер исполнил, клиент вернул отмену») допустим —
// его не устранить контрактом потока, только идемпотентностью операции
// (photon-server: повтор с тем же upload_key — тот же объект). Проверяется
// отсутствие гонок, зависаний и утечек и то, что успех не подменяется.
func TestLifecycle_S5_CancelRacesCompletion(t *testing.T) {
	bothTransports(t, func(t *testing.T, kind string) {
		const size = 64 << 10
		var replied atomic.Int64
		b := startBridge(t, kind, func(s srvStream) {
			if s.frames() != nil {
				return
			}
			if n, err := s.body(size); err != nil || n != size {
				return
			}
			replied.Add(1) // ДО записи: ok у клиента без этой строки невозможен
			_, _ = s.w.Write([]byte(`{"ok":true,"data":{}}` + "\n"))
			_ = s.closeW()
		})
		s := dialBridge(t, b)
		base := opGoroutines()
		var ok int64
		for i := 0; i < 150; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i%30)*500*time.Microsecond)
			resp, err := s.DoStream(ctx, actUpload, []byte(`{}`), &source{limit: size}, nil)
			cancel()
			if err == nil && resp.OK {
				ok++
			} else if err != nil && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("вызов %d: неожиданная ошибка %v", i, err)
			}
		}
		if left := waitGoroutines(base, 5*time.Second); left > base {
			t.Fatalf("осталось горутин операций: %d", left-base)
		}
		if ok > replied.Load() {
			t.Fatalf("клиент насчитал %d успехов при %d ответах сервера", ok, replied.Load())
		}
		if s.State() != session.StateReady {
			t.Fatalf("State = %s", s.State())
		}
		t.Logf("успешных %d из 150, ответов сервера %d", ok, replied.Load())
	})
}

// ── блокирующие body и sink вызывающего ────────────────────────────────────

// gate — Reader/Writer вызывающего, который блокируется до release.
type gate struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	calls   atomic.Int64
}

func newGate() *gate { return &gate{entered: make(chan struct{}), release: make(chan struct{})} }

func (g *gate) block() {
	g.calls.Add(1)
	g.once.Do(func() { close(g.entered) })
	<-g.release
}
func (g *gate) Read(p []byte) (int, error)  { g.block(); return len(p), nil }
func (g *gate) Write(p []byte) (int, error) { g.block(); return len(p), nil }

// Реальное ограничение (bridge-session.md §6 п. 6): если СОБСТВЕННЫЙ body
// или sink вызывающего блокируется, DoStream при отмене ждёт возврата этого
// вызова — иначе он закончился бы после возврата DoStream. Ждётся только
// объект вызывающего, не сеть, и после возврата к нему не обращаются.
func TestLifecycle_BlockingCallerObjects(t *testing.T) {
	for _, dir := range []string{"body", "sink"} {
		t.Run(dir, func(t *testing.T) {
			b := startBridge(t, "quic", func(s srvStream) {
				if s.frames() != nil {
					return
				}
				if dir == "sink" {
					_, _ = fmt.Fprintf(s.w, `{"ok":true,"body_length":%d}`+"\n", 1<<20)
					_, _ = s.w.Write(make([]byte, 1<<20))
				}
				_, _ = s.body(1 << 30)
			})
			s := dialBridge(t, b)
			g := newGate()
			ctx, cancel := context.WithCancel(context.Background())
			ret := make(chan error, 1)
			go func() {
				var err error
				if dir == "body" {
					_, err = s.DoStream(ctx, actUpload, []byte(`{}`), g, nil)
				} else {
					_, err = s.DoStream(ctx, actDownload, []byte(`{}`), nil, g)
				}
				ret <- err
			}()
			<-g.entered
			cancel()
			select {
			case <-ret:
				t.Fatal("DoStream вернулся, пока вызов объекта вызывающего ещё шёл")
			case <-time.After(200 * time.Millisecond):
			}
			close(g.release)
			select {
			case err := <-ret:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("DoStream = %v, want Canceled", err)
				}
			case <-time.After(quickWait):
				t.Fatal("DoStream не вернулся после возврата объекта вызывающего")
			}
			calls := g.calls.Load()
			time.Sleep(200 * time.Millisecond)
			if g.calls.Load() != calls {
				t.Fatalf("к %s обратились после возврата DoStream", dir)
			}
		})
	}
}

const quickWait = 2 * time.Second
