package main

import (
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/wiloris/photon/photon-core/services/dispatcher"
)

// Тесты не используют cgo напрямую (Go не поддерживает cgo в _test.go
// файлах) — все обращения к C-типам идут через обёртки ts* из
// testsupport.go.

// cstr — строка в C-памяти с автоосвобождением в конце теста, чтобы
// сами тесты не текли независимо от того, что проверяют.
func cstr(t *testing.T, s string) unsafe.Pointer {
	t.Helper()
	p, free := tsCString(s)
	t.Cleanup(free)
	return p
}

// mustCreate — успешное создание handle с автоуничтожением.
func mustCreate(t *testing.T, config string) unsafe.Pointer {
	t.Helper()
	h, rc := tsCreate(cstr(t, config), false)
	if rc != tsOK {
		t.Fatalf("Photon_Create(%q): rc = %d, want PHOTON_OK", config, rc)
	}
	if h == nil {
		t.Fatal("PHOTON_OK but handle is nil")
	}
	t.Cleanup(func() { tsDestroy(h) })
	return h
}

// ── Photon_Create / Photon_Destroy ──────────────────────────────────────

func TestCreate_Success(t *testing.T) {
	h, rc := tsCreate(cstr(t, `{"storage_path":"/tmp/photon"}`), false)
	if rc != tsOK {
		t.Fatalf("rc = %d, want PHOTON_OK", rc)
	}
	if h == nil {
		t.Fatal("PHOTON_OK but handle is nil")
	}
	tsDestroy(h)
}

func TestCreate_NilHandlePointer(t *testing.T) {
	if _, rc := tsCreate(cstr(t, `{}`), true); rc != tsErrInvalidArgument {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ARGUMENT", rc)
	}
}

func TestCreate_NilConfig(t *testing.T) {
	h, rc := tsCreate(nil, false)
	if rc != tsErrInvalidArgument {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ARGUMENT", rc)
	}
	if h != nil {
		t.Fatal("ADR-027/028: handle must be NULL after failed Create")
	}
}

// ADR «Доверие к серверу» §11.2 через ABI: bridge.tls.trust вместе с insecure_skip_verify — ошибка
// конфигурации, а не инстанс со стандартной (или отключённой) проверкой. Отказ даёт ParseConfig ещё до
// разбора корней, поэтому PEM здесь не нужен.
func TestCreate_TrustWithInsecureRejected(t *testing.T) {
	h, rc := tsCreate(cstr(t, `{"bridge":{"endpoint":"203.0.113.10:4443","tls":{"insecure_skip_verify":true,"trust":{"roots_pem":["a","b"],"policy_oid":"1.2"}}}}`), false)
	if rc != tsErrInvalidArgument {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ARGUMENT", rc)
	}
	if h != nil {
		t.Fatal("ADR-027/028: handle must be NULL after failed Create")
	}
}

func TestCreate_InvalidJSON(t *testing.T) {
	h, rc := tsCreate(cstr(t, `{not valid json`), false)
	if rc != tsErrInvalidArgument {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ARGUMENT", rc)
	}
	if h != nil {
		t.Fatal("ADR-027/028: handle must be NULL after failed Create")
	}
	// ADR-028: раз handle гарантированно NULL, безусловный Destroy безопасен.
	tsDestroy(h)
}

func TestCreate_EmptyJSONObject(t *testing.T) {
	h, rc := tsCreate(cstr(t, `{}`), false)
	if rc != tsOK {
		t.Fatalf("rc = %d, want PHOTON_OK for `{}`", rc)
	}
	tsDestroy(h)
}

func TestDestroy_NilIsNoOp(t *testing.T) {
	tsDestroy(nil)
	tsDestroy(nil)
	tsDestroy(nil)
}

func TestDestroy_AfterFailedCreate_RepeatedIsSafe(t *testing.T) {
	h, rc := tsCreate(cstr(t, `not json at all`), false)
	if rc == tsOK {
		t.Fatal("expected Create to fail on invalid JSON")
	}
	if h != nil {
		t.Fatal("handle must be NULL after failed Create")
	}
	tsDestroy(h)
	tsDestroy(h)
}

func TestCreate_MultipleIndependentHandles(t *testing.T) {
	cfg := cstr(t, `{}`)
	h1, rc1 := tsCreate(cfg, false)
	h2, rc2 := tsCreate(cfg, false)
	h3, rc3 := tsCreate(cfg, false)
	if rc1 != tsOK || rc2 != tsOK || rc3 != tsOK {
		t.Fatalf("Create rc: %d %d %d", rc1, rc2, rc3)
	}
	if h1 == h2 || h2 == h3 || h1 == h3 {
		t.Fatal("independent Create calls produced colliding handles")
	}

	tsDestroy(h2)
	if !tsCoreIsValid(h1) {
		t.Fatal("destroying h2 invalidated h1")
	}
	if !tsCoreIsValid(h3) {
		t.Fatal("destroying h2 invalidated h3")
	}
	tsDestroy(h1)
	tsDestroy(h3)
}

// ── Photon_GetLastError ──────────────────────────────────────────────────

func TestGetLastError_NilHandle(t *testing.T) {
	if tsGetLastError(nil) != nil {
		t.Fatal("GetLastError(nil) must return nil")
	}
}

func TestGetLastError_AfterSendActionFailure(t *testing.T) {
	h := mustCreate(t, `{}`)
	rc, _ := tsSendAction(h, 999999, cstr(t, `{}`), true)
	if rc != tsErrInvalidAction {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ACTION", rc)
	}
	msg := tsGetLastError(h)
	if msg == nil || tsGoString(msg) == "" {
		t.Fatal("GetLastError must return a non-empty message after a failed SendAction")
	}
}

// ── Photon_SendAction: валидация action_code (ADR-026, п.5) ─────────────

func TestSendAction_UnknownActionCode(t *testing.T) {
	h := mustCreate(t, `{}`)
	rc, respOut := tsSendAction(h, 424242, cstr(t, `{}`), true)
	if rc != tsErrInvalidAction {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ACTION", rc)
	}
	if respOut != nil {
		t.Fatal("response_out must stay nil on PHOTON_ERR_INVALID_ACTION")
	}
}

func TestSendAction_ZeroActionCodeIsInvalid(t *testing.T) {
	// 0 == ACTION_UNSPECIFIED — валидное значение enum, но не осмысленное
	// действие, поэтому тоже отклоняется.
	h := mustCreate(t, `{}`)
	rc, _ := tsSendAction(h, 0, cstr(t, `{}`), true)
	if rc != tsErrInvalidAction {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ACTION for action_code=0", rc)
	}
}

func TestSendAction_KnownActionCodeWithoutBridge(t *testing.T) {
	// 100 = ACTION_CREATE_POST — валидный код. Инстанс создан из `{}`, то
	// есть без секции bridge: адресата нет, и это законное состояние
	// (action-routing.md §4.2), а не ошибка аргументов.
	//
	// До Phase 13.5 здесь стояла PHOTON_ERR_INTERNAL — честная заглушка
	// «dispatcher не существует». Смена кода — смена контракта, а не
	// регресс: исполнитель появился.
	h := mustCreate(t, `{}`)
	rc, _ := tsSendAction(h, 100, cstr(t, `{}`), true)
	if rc != tsErrNotConnected {
		t.Fatalf("rc = %d, want PHOTON_ERR_NOT_CONNECTED (known action, no bridge configured)", rc)
	}
	msg := tsGetLastError(h)
	if msg == nil || !strings.Contains(tsGoString(msg), "endpoint") {
		t.Fatalf("GetLastError = %q — причина должна называть отсутствующий endpoint", tsGoString(msg))
	}
}

// Свойство, которое нельзя потерять при переезде валидации в Core: код
// проверяется РАНЬШЕ связи и её наличия. Проверяется здесь, на границе ABI,
// потому что именно здесь оно видно клиенту.
func TestSendAction_UnknownActionBeatsMissingBridge(t *testing.T) {
	h := mustCreate(t, `{}`)
	rc, _ := tsSendAction(h, 424242, cstr(t, `{}`), true)
	if rc != tsErrInvalidAction {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ACTION, а не отказ по отсутствию адресата", rc)
	}
}

// Соответствие класса исхода коду ABI. Таблица «ошибка → класс» проверяется
// на полноту в Core (TestT8_ClassifyCoversEverySentinel); здесь — что каждый
// класс отображён в свой код, и что ни один не уехал в INTERNAL молча.
func TestResultForCoversEveryClass(t *testing.T) {
	cases := []struct {
		class dispatcher.Class
		want  int
		name  string
	}{
		{dispatcher.ClassOK, tsOK, "ok"},
		{dispatcher.ClassInvalidArgument, tsErrInvalidArgument, "invalid_argument"},
		{dispatcher.ClassInvalidAction, tsErrInvalidAction, "invalid_action"},
		{dispatcher.ClassNotConnected, tsErrNotConnected, "not_connected"},
		{dispatcher.ClassPermissionDenied, tsErrPermissionDenied, "permission_denied"},
		{dispatcher.ClassTimeout, tsErrTimeout, "timeout"},
		{dispatcher.ClassInternal, tsErrInternal, "internal"},
		{dispatcher.ClassUntrustedServer, tsErrUntrustedServer, "untrusted_server"},
	}
	for _, tc := range cases {
		if got := tsResultFor(tc.class); got != tc.want {
			t.Errorf("resultFor(%s) = %d, want %d", tc.name, got, tc.want)
		}
	}
}

// T-10 на границе ABI: Photon_Destroy над вызовом, висящим на сети.
//
// Чёрная дыра на loopback: тест сам открывает UDP-сокет и не отвечает на нём
// ничего. Именно ОТКРЫТЫЙ сокет, а не свободный порт — на закрытый ядро
// пришлёт ICMP port unreachable, вызов упадёт быстро, и тест перестанет
// проверять то, ради чего написан.
func TestDestroy_CancelsInflightSendAction(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("blackhole: %v", err)
	}
	defer pc.Close()

	cfg := fmt.Sprintf(`{"bridge":{"endpoint":%q,"session_token":"t",
		"connect_timeout_ms":600000,"call_timeout_ms":600000}}`, pc.LocalAddr().String())

	// Не mustCreate: его t.Cleanup уничтожил бы handle второй раз, уже после
	// окна времени жизни (ADR-059). Страховка на случай раннего провала теста
	// срабатывает, только если Destroy так и не был вызван.
	h, rc := tsCreate(cstr(t, cfg), false)
	if rc != tsOK || h == nil {
		t.Fatalf("Create: rc = %d", rc)
	}
	var destroyCalled atomic.Bool
	t.Cleanup(func() {
		if !destroyCalled.Load() {
			tsDestroy(h)
		}
	})

	callDone := make(chan int, 1)
	go func() {
		rc, _ := tsSendAction(h, 100, cstr(t, `{}`), true)
		callDone <- rc
	}()

	// Вызов ушёл в подключение: первый пакет долетел до заглушки. Значит,
	// SendAction вошёл в Photon_SendAction и разрешил handle ДО Destroy —
	// внутри окна, а не после него.
	_ = pc.SetReadDeadline(time.Now().Add(10 * time.Second))
	buf := make([]byte, 2048)
	if _, _, err := pc.ReadFrom(buf); err != nil {
		t.Fatalf("вызов не ушёл в подключение: %v", err)
	}

	destroyed := make(chan struct{})
	destroyCalled.Store(true)
	go func() { tsDestroy(h); close(destroyed) }()

	select {
	case <-destroyed:
	case <-time.After(10 * time.Second):
		t.Fatal("Photon_Destroy не вернулся — ожидание без отмены")
	}

	// После возврата Destroy h не используется.
	select {
	case rc := <-callDone:
		if rc == tsOK {
			t.Fatal("висящий вызов вернул PHOTON_OK после Destroy")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("вызов не разблокировался после Destroy")
	}
}

func TestSendAction_AllKnownActionCodesAreAccepted(t *testing.T) {
	// Ни один код из enum Action (photon-core/protobuf) не должен
	// отвергаться как INVALID_ACTION — они все валидны, просто пока
	// не реализованы.
	h := mustCreate(t, `{}`)
	for _, code := range []int32{100, 114, 200, 210, 300, 314, 400, 405, 500, 505, 600, 602, 1314, 1315, 1316, 1317, 1318} {
		rc, _ := tsSendAction(h, code, cstr(t, `{}`), true)
		if rc == tsErrInvalidAction {
			t.Fatalf("action_code %d rejected as INVALID_ACTION, but it exists in enum Action", code)
		}
	}
}

func TestSendAction_NilHandle(t *testing.T) {
	rc, _ := tsSendAction(nil, 100, cstr(t, `{}`), true)
	if rc != tsErrInvalidArgument {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ARGUMENT", rc)
	}
}

func TestSendAction_NilPayload(t *testing.T) {
	h := mustCreate(t, `{}`)
	rc, _ := tsSendAction(h, 100, nil, true)
	if rc != tsErrInvalidArgument {
		t.Fatalf("rc = %d, want PHOTON_ERR_INVALID_ARGUMENT for nil payload", rc)
	}
}

func TestSendAction_NilResponseOutIsAllowed(t *testing.T) {
	// Вызывающий может не интересоваться ответом — передача NULL
	// вместо response_out не должна падать.
	h := mustCreate(t, `{}`)
	rc, _ := tsSendAction(h, 100, cstr(t, `{}`), false)
	if rc != tsErrNotConnected {
		t.Fatalf("rc = %d, want PHOTON_ERR_NOT_CONNECTED", rc)
	}
}

// ── PhotonString ownership ───────────────────────────────────────────────

func TestPhotonString_DataAndFree(t *testing.T) {
	ps := tsNewString("hello photon")
	if got := tsGoString(tsStringData(ps)); got != "hello photon" {
		t.Fatalf("StringData = %q", got)
	}
	if n := tsStringLen(ps); n != len("hello photon") {
		t.Fatalf("StringLen = %d, want %d", n, len("hello photon"))
	}
	tsFreeString(ps)
}

func TestPhotonString_DataIsStableAcrossCalls(t *testing.T) {
	// Повторные вызовы должны возвращать один и тот же указатель
	// (кэшируется), иначе вызывающий не знает, сколько раз освобождать.
	ps := tsNewString("stable")
	if tsStringData(ps) != tsStringData(ps) {
		t.Fatal("StringData returned different pointers on repeated calls")
	}
	tsFreeString(ps)
}

func TestPhotonString_EmptyString(t *testing.T) {
	ps := tsNewString("")
	if n := tsStringLen(ps); n != 0 {
		t.Fatalf("StringLen = %d, want 0", n)
	}
	if got := tsGoString(tsStringData(ps)); got != "" {
		t.Fatalf("StringData = %q, want empty", got)
	}
	tsFreeString(ps)
}

func TestPhotonString_FreeNilIsNoOp(t *testing.T) {
	tsFreeString(nil)
	tsFreeString(nil)
}

// ── PhotonBytes ownership ────────────────────────────────────────────────

func TestPhotonBytes_DataAndFree(t *testing.T) {
	pb := tsNewBytes([]byte{1, 2, 3, 4, 5})
	if n := tsBytesLen(pb); n != 5 {
		t.Fatalf("BytesLen = %d, want 5", n)
	}
	dataPtr := tsBytesData(pb)
	if dataPtr == nil {
		t.Fatal("BytesData returned nil for non-empty data")
	}
	got := tsGoBytes(dataPtr, 5)
	for i, want := range []byte{1, 2, 3, 4, 5} {
		if got[i] != want {
			t.Fatalf("byte %d = %d, want %d", i, got[i], want)
		}
	}
	tsFreeBytes(pb)
}

func TestPhotonBytes_EmptyDataReturnsNil(t *testing.T) {
	pb := tsNewBytes([]byte{})
	if tsBytesData(pb) != nil {
		t.Fatal("BytesData must return nil for empty data")
	}
	if tsBytesLen(pb) != 0 {
		t.Fatal("BytesLen must return 0 for empty data")
	}
	tsFreeBytes(pb)
}

func TestPhotonBytes_FreeNilIsNoOp(t *testing.T) {
	tsFreeBytes(nil)
	tsFreeBytes(nil)
}

// ── ABI Versioning ────────────────────────────────────────────────────────

func TestGetABIVersion_PackedCorrectly(t *testing.T) {
	v := tsGetABIVersion()
	if major := v >> 16; major != tsABIMajor() {
		t.Fatalf("MAJOR = %d, want %d", major, tsABIMajor())
	}
	if minor := v & 0xFFFF; minor != tsABIMinor() {
		t.Fatalf("MINOR = %d, want %d", minor, tsABIMinor())
	}
}

// ── Photon_SetEventCallback ────────────────────────────────────────────────

func TestSetEventCallback_NilHandleDoesNotPanic(t *testing.T) {
	tsSetEventCallback(nil)
}

func TestSetEventCallback_OnValidHandle(t *testing.T) {
	h := mustCreate(t, `{}`)
	tsSetEventCallback(h)
}

// ABI 1.1 (ADR-137 п. 3): новый код — в конце перечисления, прежние значения не сдвинуты, MAJOR тот же.
func TestABI11_UntrustedServerAppended(t *testing.T) {
	if tsErrUntrustedServer != 10 || tsErrInvalidAction != 9 || tsErrNotConnected != 5 {
		t.Fatalf("значения кодов сдвинуты: untrusted=%d invalid_action=%d not_connected=%d", tsErrUntrustedServer, tsErrInvalidAction, tsErrNotConnected)
	}
	if tsABIMajor() != 1 || tsABIMinor() != 1 {
		t.Fatalf("ABI %d.%d, want 1.1", tsABIMajor(), tsABIMinor())
	}
}
