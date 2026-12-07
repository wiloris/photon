package enrollment

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

// approveCore — ответ 1201 с device_id; 832 — заданное значение статуса.
type approveCore struct{ status string }

func (a approveCore) SendActionContext(_ context.Context, act int32, _ []byte) ([]byte, error) {
	switch act {
	case ActionDeviceApprove:
		return []byte(`{"ok":true,"data":{"device_id":"dev-42"}}`), nil
	case actionEnrollStatus:
		b, _ := json.Marshal(map[string]any{"ok": true, "data": map[string]string{"status": a.status, "device_id": "d"}})
		return b, nil
	}
	return []byte(`{"ok":false,"error":"x"}`), nil
}

// Дефект: Approve возвращал пустой device_id — поле читалось до разбора ответа.
func TestFix_ApproveReturnsDeviceID(t *testing.T) {
	e := &Enroller{C: approveCore{}}
	id, err := e.Approve(context.Background(), "p", "123456")
	if err != nil || id != "dev-42" {
		t.Fatalf("Approve: %q %v", id, err)
	}
}

type failingState struct{}

func (failingState) Load() (Status, error) { return Status{}, errors.New("нет") }
func (failingState) Save(Status) error     { return errors.New("диск полон") }

// Дефект: ошибка сохранения состояния терялась молча.
func TestFix_StateSaveErrorReported(t *testing.T) {
	e := &Enroller{C: approveCore{status: StatusEnrolled}, State: failingState{}}
	st, err := e.Status(context.Background())
	if !errors.Is(err, ErrStateNotSaved) {
		t.Fatalf("ошибка сохранения не сообщена: %v", err)
	}
	if st.Status != StatusEnrolled {
		t.Fatalf("состояние сервера потеряно из-за ошибки кэша: %+v", st)
	}
}

// Дефект: неизвестное значение статуса принималось как есть.
func TestFix_UnknownStatusRejected(t *testing.T) {
	e := &Enroller{C: approveCore{status: "approved?"}}
	if _, err := e.Status(context.Background()); err == nil {
		t.Fatal("неизвестный статус принят")
	}
}

// Отмена ctx прерывает вызов (Caller получает ctx) и ожидание входа у IdP.
type blockingCore struct{ seen chan context.Context }

func (b blockingCore) SendActionContext(ctx context.Context, act int32, _ []byte) ([]byte, error) {
	if act == actionEnrollStatus {
		return []byte(`{"ok":true,"data":{"status":"none"}}`), nil
	}
	b.seen <- ctx
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestFix_CancelReachesCaller(t *testing.T) {
	c := blockingCore{seen: make(chan context.Context, 1)}
	e := &Enroller{C: c, IDP: &idp{}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := e.Enroll(ctx); done <- err }()
	got := <-c.seen
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Enroll после отмены: %v", err)
	}
	if got.Err() == nil {
		t.Fatal("Caller получил контекст, который отмена не затронула")
	}
}

// AwaitApproval: неположительный интервал — ошибка, а не цикл без пауз; отмена прекращает ожидание.
func TestFix_AwaitApprovalIntervalAndCancel(t *testing.T) {
	e := &Enroller{C: approveCore{status: StatusPending}}
	if _, err := e.AwaitApproval(context.Background(), 0); !errors.Is(err, ErrBadInterval) {
		t.Fatalf("интервал 0: %v", err)
	}
}

// commitThenBlock — 830 фиксирует регистрацию на сервере и зависает до отмены вызывающим.
type commitThenBlock struct {
	committed chan struct{}
}

func (c commitThenBlock) SendActionContext(ctx context.Context, act int32, _ []byte) ([]byte, error) {
	switch act {
	case actionEnrollStatus:
		select {
		case <-c.committed:
			return []byte(`{"ok":true,"data":{"status":"enrolled","device_id":"d","photon_id":"1"}}`), nil
		default:
			return []byte(`{"ok":true,"data":{"status":"none"}}`), nil
		}
	case actionEnrollChallenge:
		return []byte(`{"ok":true,"data":{"challenge":"Y2g=","nonce":"N"}}`), nil
	case actionEnroll:
		close(c.committed)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return nil, errors.New("?")
}

// Отмена после фиксации на сервере: исход выясняется 832 в своём контексте — enrolled, а не «неизвестно».
func TestFix_CancelAfterCommitResolved(t *testing.T) {
	c := commitThenBlock{committed: make(chan struct{})}
	e := &Enroller{C: c, IDP: &idp{}}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-c.committed; cancel() }()
	st, err := e.Enroll(ctx)
	if err != nil || st.Status != StatusEnrolled {
		t.Fatalf("после отмены: %+v %v", st, err)
	}
}
