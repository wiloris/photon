package tcp

import (
	"context"
	"testing"
	"time"
)

// Поток, обе половины которого закончены локально — Close и StopReceiving
// (ADR-144), — уходит из таблицы соединения сразу, не дожидаясь FIN пира.
// Так services/session завершает каждую успешную операцию; без этого запись
// держалась бы до FIN, которого пир может не прислать.
func TestStreamReleasedAfterCloseAndStopReceiving(t *testing.T) {
	p := newPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 3*DefaultMaxStreams; i++ {
		st, err := p.client.OpenStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream #%d: %v", i, err)
		}
		if _, err := st.Write([]byte("req")); err != nil {
			t.Fatal(err)
		}
		peer, err := p.server.AcceptStream(ctx)
		if err != nil {
			t.Fatalf("AcceptStream #%d: %v", i, err)
		}
		_, _ = peer.Write([]byte("resp")) // ответ без FIN: пир свою половину не закрыл
		_ = st.Close()
		_ = st.StopReceiving() // FIN пира не было и не будет
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		c := p.client.(*Conn).openStreams()
		if c == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("в таблице клиента осталось %d потоков без FIN пира", c)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
