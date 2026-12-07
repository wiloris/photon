package tcp

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// Свойства docs/transport-trust.md §3: TLS обязателен, ALPN свой, пределы
// защищают память и горутины. Каждый тест здесь — отказ или предел; рабочий
// путь проверяют tcp_test.go и uni_close_test.go.

type testTLS struct {
	server *tls.Config
	client *tls.Config
	pool   *x509.CertPool
}

func newTestTLS(t *testing.T) testTLS {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
	return testTLS{
		server: &tls.Config{Certificates: []tls.Certificate{cert}},
		client: &tls.Config{RootCAs: pool},
		pool:   pool,
	}
}

// listenTLS — сервер на стандартном tls.Listen, а не на Server: тесты отказа
// клиента подставляют сервер «не того» провода.
func listenTLS(t *testing.T, conf *tls.Config) net.Listener {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", conf)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				_ = c.(*tls.Conn).Handshake()
				io.Copy(io.Discard, c)
				c.Close()
			}()
		}
	}()
	return ln
}

func connectErr(t *testing.T, client *tls.Config, addr string) error {
	t.Helper()
	tr := New(Config{TLSConfig: client})
	defer tr.Close()
	c, err := tr.Connect(ctx5s(t), ports.Endpoint(addr))
	if err == nil {
		c.Close()
	}
	return err
}

// ── Клиент: TLS обязателен ──────────────────────────────────────────

// Без TLSConfig — отказ без сети: листенер не видит ни одного подключения.
func TestConnect_WithoutTLSFailsWithoutNetwork(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer ln.Close()
	accepted := make(chan struct{}, 1)
	go func() {
		if c, err := ln.Accept(); err == nil {
			c.Close()
			accepted <- struct{}{}
		}
	}()

	tr := New(Config{})
	defer tr.Close()
	_, err = tr.Connect(ctx5s(t), ports.Endpoint(ln.Addr().String()))
	if !errors.Is(err, ErrNoTLS) {
		t.Fatalf("Connect без TLS: %v, want ErrNoTLS", err)
	}
	select {
	case <-accepted:
		t.Fatal("Connect без TLS открыл TCP-соединение")
	case <-time.After(200 * time.Millisecond):
	}
}

// Сервер без ALPN: рукопожатие проходит, но согласия на провод нет — отказ.
func TestConnect_ServerWithoutALPNRejected(t *testing.T) {
	tc := newTestTLS(t)
	ln := listenTLS(t, tc.server) // NextProtos пуст
	if err := connectErr(t, tc.client, ln.Addr().String()); !errors.Is(err, ErrALPN) {
		t.Fatalf("сервер без ALPN: %v, want ErrALPN", err)
	}
}

// Сервер QUIC-провода по TCP: другой ALPN — отказ.
func TestConnect_ServerOtherALPNRejected(t *testing.T) {
	tc := newTestTLS(t)
	srv := tc.server.Clone()
	srv.NextProtos = []string{"photon-quic-v1"}
	ln := listenTLS(t, srv)
	if err := connectErr(t, tc.client, ln.Addr().String()); err == nil {
		t.Fatal("сервер с чужим ALPN принят")
	}
}

// TLS 1.2 не допускается, даже если вызывающий разрешил его в конфигурации.
func TestConnect_TLS12ServerRejected(t *testing.T) {
	tc := newTestTLS(t)
	srv := tc.server.Clone()
	srv.MaxVersion = tls.VersionTLS12
	srv.NextProtos = []string{ALPN}
	ln := listenTLS(t, srv)
	cl := tc.client.Clone()
	cl.MinVersion = tls.VersionTLS10
	if err := connectErr(t, cl, ln.Addr().String()); err == nil {
		t.Fatal("сервер TLS 1.2 принят")
	}
}

// Цепочка до неизвестного корня — отказ (адаптер проверку не ослабляет).
func TestConnect_UntrustedCertificateRejected(t *testing.T) {
	tc := newTestTLS(t)
	srv := tc.server.Clone()
	srv.NextProtos = []string{ALPN}
	ln := listenTLS(t, srv)
	if err := connectErr(t, &tls.Config{RootCAs: x509.NewCertPool()}, ln.Addr().String()); err == nil {
		t.Fatal("недоверенный сертификат принят")
	}
}

// VerifyConnection вызывающего (так подключается ServerTrust) исполняется,
// и его ошибка доходит до Connect различимой.
func TestConnect_VerifyConnectionErrorPropagates(t *testing.T) {
	tc := newTestTLS(t)
	srv := tc.server.Clone()
	srv.NextProtos = []string{ALPN}
	ln := listenTLS(t, srv)
	errTrust := errors.New("trust: rejected")
	cl := tc.client.Clone()
	cl.VerifyConnection = func(tls.ConnectionState) error { return errTrust }
	if err := connectErr(t, cl, ln.Addr().String()); !errors.Is(err, errTrust) {
		t.Fatalf("Connect: %v, want errTrust", err)
	}
}

// Каждый слой защиты проверяется отдельно: secureConfig и checkState
// дублируют друг друга, и сквозной тест при поломке одного слоя проходит
// за счёт другого.
func TestSecureConfig_ForcesTLS13AndOwnALPN(t *testing.T) {
	c := secureConfig(&tls.Config{MinVersion: tls.VersionTLS10, NextProtos: []string{"photon-quic-v1", ALPN}})
	if c.MinVersion != tls.VersionTLS13 {
		t.Fatalf("MinVersion = %x, want TLS 1.3", c.MinVersion)
	}
	if len(c.NextProtos) != 1 || c.NextProtos[0] != ALPN {
		t.Fatalf("NextProtos = %v, want [%s]", c.NextProtos, ALPN)
	}
}

func TestCheckState_RejectsWeakVersionAndForeignALPN(t *testing.T) {
	if err := checkState(tls.ConnectionState{Version: tls.VersionTLS12, NegotiatedProtocol: ALPN}); !errors.Is(err, ErrTLSVersion) {
		t.Fatalf("TLS 1.2: %v", err)
	}
	if err := checkState(tls.ConnectionState{Version: tls.VersionTLS13, NegotiatedProtocol: "photon-quic-v1"}); !errors.Is(err, ErrALPN) {
		t.Fatalf("чужой ALPN: %v", err)
	}
	if err := checkState(tls.ConnectionState{Version: tls.VersionTLS13, NegotiatedProtocol: ALPN}); err != nil {
		t.Fatalf("корректное состояние: %v", err)
	}
}

// Адаптер не меняет конфигурацию вызывающего: она может быть общей с QUIC.
func TestNew_DoesNotMutateCallerConfig(t *testing.T) {
	cl := &tls.Config{NextProtos: []string{"photon-quic-v1"}}
	New(Config{TLSConfig: cl})
	if cl.MinVersion != 0 || len(cl.NextProtos) != 1 || cl.NextProtos[0] != "photon-quic-v1" {
		t.Fatalf("конфигурация вызывающего изменена: %+v", cl)
	}
}

// Отказ TLS помечен для лестницы как отказ безопасности, недоступность — нет.
// Ключевой случай — удалённый alert: crypto/tls отдаёт его как
// *net.OpError, то есть net.Error, и без пометки лестница перешла бы на
// следующий маршрут.
func TestConnect_ErrorsMarkedForLadder(t *testing.T) {
	tc := newTestTLS(t)
	security := func(err error) bool {
		var sf interface{ SecurityFailure() bool }
		return errors.As(err, &sf) && sf.SecurityFailure()
	}

	srv := tc.server.Clone()
	srv.NextProtos = []string{"photon-quic-v1"} // сервер ответит alert no_application_protocol
	err := connectErr(t, tc.client, listenTLS(t, srv).Addr().String())
	var oe *net.OpError
	if !errors.As(err, &oe) || oe.Op != "remote error" {
		t.Fatalf("ожидался удалённый alert, получено %v", err)
	}
	if !security(err) {
		t.Fatalf("удалённый alert не помечен: %v", err)
	}

	srv = tc.server.Clone()
	srv.NextProtos = []string{ALPN}
	if err := connectErr(t, &tls.Config{RootCAs: x509.NewCertPool()}, listenTLS(t, srv).Addr().String()); !security(err) {
		t.Fatalf("недоверенный сертификат не помечен: %v", err)
	}
	cl := tc.client.Clone()
	cl.VerifyConnection = func(tls.ConnectionState) error { return errors.New("trust") }
	if err := connectErr(t, cl, listenTLS(t, srv).Addr().String()); !security(err) {
		t.Fatalf("отказ VerifyConnection не помечен: %v", err)
	}
	if err := connectErr(t, tc.client, listenTLS(t, tc.server).Addr().String()); !security(err) {
		t.Fatalf("сервер без ALPN не помечен: %v", err)
	}

	// Не-TLS сервер: мусор в ответ на ClientHello — отказ TLS.
	junk, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer junk.Close()
	go func() {
		for {
			c, err := junk.Accept()
			if err != nil {
				return
			}
			c.Write([]byte("HTTP/1.1 400 Bad Request\r\n\r\n"))
			c.Close()
		}
	}()
	if err := connectErr(t, tc.client, junk.Addr().String()); !security(err) {
		t.Fatalf("не-TLS ответ не помечен: %v", err)
	}

	// Обрыв посреди рукопожатия — доступность, не отказ безопасности.
	cut, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	go func() {
		for {
			c, err := cut.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	err = connectErr(t, tc.client, cut.Addr().String())
	var ne net.Error
	if err == nil || security(err) || !errors.As(err, &ne) {
		t.Fatalf("обрыв рукопожатия: %v — want net.Error без пометки", err)
	}
	// Отказ соединения — тоже.
	err = connectErr(t, tc.client, "127.0.0.1:1")
	if err == nil || security(err) || !errors.As(err, &ne) {
		t.Fatalf("отказ соединения: %v", err)
	}
}

// ── Сервер: открытого текста нет ────────────────────────────────────

func TestServer_NilConfigRejected(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	if _, err := Server(context.Background(), a, nil, Limits{}); !errors.Is(err, ErrNoTLS) {
		t.Fatalf("Server(nil): %v, want ErrNoTLS", err)
	}
}

// Клиент открытым текстом (кадры прежнего провода) — отказ рукопожатия.
func TestServer_PlaintextClientRejected(t *testing.T) {
	tc := newTestTLS(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer ln.Close()
	res := make(chan error, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			res <- err
			return
		}
		_, err = Server(context.Background(), nc, tc.server, Limits{})
		res <- err
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer nc.Close()
	var buf bytes.Buffer
	encodeFrame(&buf, frame{typ: frameOpen, streamID: 2})
	nc.Write(buf.Bytes())
	select {
	case err := <-res:
		if err == nil {
			t.Fatal("сервер принял клиента без TLS")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Server не вернулся")
	}
}

// Молчащий клиент не держит рукопожатие дольше HandshakeTimeout.
func TestServer_HandshakeTimeout(t *testing.T) {
	tc := newTestTLS(t)
	a, b := net.Pipe()
	defer b.Close()
	start := time.Now()
	_, err := Server(context.Background(), a, tc.server, Limits{HandshakeTimeout: 200 * time.Millisecond})
	if err == nil {
		t.Fatal("рукопожатие с молчащим клиентом прошло")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("рукопожатие ждало %v", d)
	}
}

// Клиент без ALPN: Go-сервер с NextProtos соглашается без протокола — Server
// это ловит сам.
func TestServer_ClientWithoutALPNRejected(t *testing.T) {
	tc := newTestTLS(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer ln.Close()
	res := make(chan error, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			res <- err
			return
		}
		_, err = Server(context.Background(), nc, tc.server, Limits{})
		res <- err
	}()
	c, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{RootCAs: tc.pool, MinVersion: tls.VersionTLS13})
	if err == nil {
		defer c.Close()
	}
	select {
	case err := <-res:
		if !errors.Is(err, ErrALPN) {
			t.Fatalf("Server: %v, want ErrALPN", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Server не вернулся")
	}
}

// ── Пределы ─────────────────────────────────────────────────────────

func streamBufLen(s ports.Stream) int {
	st := s.(*Stream)
	st.mu.Lock()
	defer st.mu.Unlock()
	return len(st.buf)
}

// Удалённая сторона пишет много больше буфера, а читатель молчит: буфер не
// растёт выше предела, писатель стоит, данные потом доходят целиком.
func TestBackpressure_StreamBufferBounded(t *testing.T) {
	const limit = maxFrameSize // минимально допустимый предел
	p := newPairLimits(t, Limits{}, Limits{StreamBuffer: limit})
	ctx := ctx5s(t)

	cs, err := p.client.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	payload := make([]byte, 32<<20) // много больше сокетных буферов loopback
	rand.Read(payload)
	wrote := make(chan error, 1)
	go func() {
		_, err := cs.Write(payload)
		cs.Close()
		wrote <- err
	}()

	ss, err := p.server.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("AcceptStream: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	if n := streamBufLen(ss); n > limit {
		t.Fatalf("буфер потока %d > предела %d", n, limit)
	}
	select {
	case <-wrote:
		t.Fatal("писатель закончил 32 МиБ при молчащем читателе — обратного давления нет")
	default:
	}

	got, err := io.ReadAll(ss)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("данные искажены: %d байт из %d", len(got), len(payload))
	}
	if err := <-wrote; err != nil {
		t.Fatalf("Write: %v", err)
	}
}

// Лишний поток удалённой стороны получает RESET, даже когда сервер
// принимает потоки сразу (очередь Accept пуста и предел держит только
// счёт); соединение живо, а освободившееся место снова доступно.
func TestMaxStreams_ExcessStreamReset(t *testing.T) {
	p := newPairLimits(t, Limits{}, Limits{MaxStreams: 2})
	ctx := ctx5s(t)

	accepted := make(chan ports.Stream, 4)
	go func() {
		for {
			s, err := p.server.AcceptStream(ctx)
			if err != nil {
				return
			}
			accepted <- s
		}
	}()

	var open []ports.Stream
	for i := 0; i < 3; i++ {
		s, err := p.client.OpenStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream %d: %v", i, err)
		}
		open = append(open, s)
		if i < 2 {
			<-accepted // очередь приёма пуста перед следующим OPEN
		}
	}
	third := open[2]
	third.(*Stream).SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := third.Read(make([]byte, 1)); !errors.Is(err, errStreamReset) {
		t.Fatalf("третий поток: %v, want errStreamReset", err)
	}
	// RESET убрал поток и из таблицы клиента.
	waitFor(t, func() bool { return p.client.(*Conn).openStreams() == 2 })

	// Первый поток завершается обеими сторонами — место освобождается.
	open[0].Close()
	waitFor(t, func() bool { return p.server.(*Conn).openStreams() == 2 })
	srv := p.server.(*Conn)
	srv.mu.Lock()
	s1 := srv.streams[2]
	srv.mu.Unlock()
	io.ReadAll(s1)
	s1.Close()
	waitFor(t, func() bool { return srv.openStreams() == 1 })

	s4, err := p.client.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream после освобождения: %v", err)
	}
	s4.Write([]byte("ok"))
	s4.Close()
	select {
	case ss4 := <-accepted:
		if got, _ := io.ReadAll(ss4); string(got) != "ok" {
			t.Fatalf("поток после освобождения: %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("поток после освобождения не принят")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("условие не выполнилось за 3 с")
}

// Запрос-ответ с любым порядком закрытия не оставляет записей в таблицах
// потоков: прежний адаптер терял запись, если поток закрывался локально
// раньше, чем приходил FIN удалённой стороны.
func TestStreamTable_NoLeakAfterRequestResponse(t *testing.T) {
	p := newPair(t)
	ctx := ctx5s(t)
	const n = 200

	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		for i := 0; i < n; i++ {
			s, err := p.server.AcceptStream(ctx)
			if err != nil {
				return
			}
			buf := make([]byte, 4)
			io.ReadFull(s, buf)
			s.Write(buf)
			if i%2 == 0 {
				s.Close() // ответ и FIN раньше FIN клиента
				io.Copy(io.Discard, s)
			} else {
				s.(*Stream).CancelRead() // как сервер Photon после разбора запроса
				s.Close()
			}
		}
	}()
	for i := 0; i < n; i++ {
		s, err := p.client.OpenStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream %d: %v", i, err)
		}
		s.Write([]byte("ping"))
		buf := make([]byte, 4)
		if _, err := io.ReadFull(s, buf); err != nil {
			t.Fatalf("ответ %d: %v", i, err)
		}
		s.Close()
		io.Copy(io.Discard, s)
	}
	<-srvDone
	waitFor(t, func() bool {
		return p.client.(*Conn).openStreams() == 0 && p.server.(*Conn).openStreams() == 0
	})
}

// Удалённая сторона молчит (keep-alive у неё выключен) — соединение
// закрывается по простою, и ждущие на нём просыпаются.
func TestIdleTimeout_ClosesSilentConnection(t *testing.T) {
	p := newPairLimits(t, Limits{KeepAlive: -1}, Limits{KeepAlive: -1, IdleTimeout: 200 * time.Millisecond})
	select {
	case <-p.server.(*Conn).Done():
	case <-time.After(3 * time.Second):
		t.Fatal("молчащее соединение не закрыто по простою")
	}
	if _, err := p.server.AcceptStream(ctx5s(t)); !errors.Is(err, errIdle) {
		t.Fatalf("AcceptStream после простоя: %v, want errIdle", err)
	}
}

// PING удерживает соединение без данных дольше простоя.
func TestKeepAlive_KeepsIdleConnectionOpen(t *testing.T) {
	lim := Limits{IdleTimeout: 300 * time.Millisecond, KeepAlive: 50 * time.Millisecond}
	p := newPairLimits(t, lim, lim)
	time.Sleep(1 * time.Second)
	select {
	case <-p.server.(*Conn).Done():
		t.Fatal("соединение с keep-alive закрыто по простою")
	case <-p.client.(*Conn).Done():
		t.Fatal("соединение с keep-alive закрыто по простою")
	default:
	}
	s, err := p.client.OpenStream(ctx5s(t))
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	s.Write([]byte("x"))
	s.Close()
	ss, err := p.server.AcceptStream(ctx5s(t))
	if err != nil {
		t.Fatalf("AcceptStream: %v", err)
	}
	if got, _ := io.ReadAll(ss); string(got) != "x" {
		t.Fatalf("got %q", got)
	}
}

// Запись, которую удалённая сторона не принимает, ограничена WriteTimeout:
// соединение закрывается, а не висит.
func TestWriteTimeout_ClosesStuckConnection(t *testing.T) {
	p := newPairLimits(t, Limits{WriteTimeout: 300 * time.Millisecond}, Limits{StreamBuffer: maxFrameSize})
	ctx := ctx5s(t)
	cs, err := p.client.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if _, err := p.server.AcceptStream(ctx); err != nil { // принят и не читается
		t.Fatalf("AcceptStream: %v", err)
	}
	res := make(chan error, 1)
	go func() {
		_, err := cs.Write(make([]byte, 64<<20))
		res <- err
	}()
	select {
	case err := <-res:
		if err == nil {
			t.Fatal("запись 64 МиБ в молчащего читателя прошла")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("запись висит дольше WriteTimeout")
	}
	select {
	case <-p.client.(*Conn).Done():
	case <-time.After(time.Second):
		t.Fatal("соединение не закрыто после оборванной записи")
	}
}

// Дедлайн чтения потока срабатывает и снимается.
func TestStreamReadDeadline(t *testing.T) {
	p := newPair(t)
	cs, err := p.client.OpenStream(ctx5s(t))
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	st := cs.(*Stream)
	st.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if _, err := st.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Read: %v, want deadline exceeded", err)
	}
	st.SetReadDeadline(time.Time{})
	cs.Write([]byte("a"))
	ss, err := p.server.AcceptStream(ctx5s(t))
	if err != nil {
		t.Fatalf("AcceptStream: %v", err)
	}
	ss.Write([]byte("b"))
	buf := make([]byte, 1)
	if _, err := st.Read(buf); err != nil || buf[0] != 'b' {
		t.Fatalf("Read после снятия дедлайна: %v %q", err, buf)
	}
}
