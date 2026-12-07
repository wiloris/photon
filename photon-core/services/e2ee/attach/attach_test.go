package attach

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
)

const cs = 1024

func seal(t *testing.T, plain []byte) (Descriptor, []byte) {
	t.Helper()
	var ct bytes.Buffer
	d, err := Seal(context.Background(), aesgcm.New(), bytes.NewReader(plain), &ct, cs)
	if err != nil {
		t.Fatal(err)
	}
	return d, ct.Bytes()
}

func open(d Descriptor, ct []byte) ([]byte, error) {
	var out bytes.Buffer
	err := Open(context.Background(), aesgcm.New(), d, bytes.NewReader(ct), &out)
	return out.Bytes(), err
}

// chunks — куски шифротекста с префиксами длины.
func chunks(ct []byte) [][]byte {
	var out [][]byte
	for len(ct) > 0 {
		n := 4 + int(binary.BigEndian.Uint32(ct[:4]))
		out = append(out, ct[:n])
		ct = ct[n:]
	}
	return out
}

func TestRoundTripSizes(t *testing.T) {
	for _, n := range []int{0, 1, cs - 1, cs, cs + 1, 3*cs + cs/2, 10 * cs} {
		plain := make([]byte, n)
		_, _ = rand.Read(plain)
		d, ct := seal(t, plain)
		if d.Size != uint64(n) || d.CipherSize != uint64(len(ct)) {
			t.Fatalf("%d: описание %+v", n, d)
		}
		got, err := open(d, ct)
		if err != nil || !bytes.Equal(got, plain) {
			t.Fatalf("%d: %v", n, err)
		}
		// Сервер видит только число кусков: размер шифротекста не зависит от точного размера внутри куска.
		want := (n + cs - 1) / cs
		if want == 0 {
			want = 1
		}
		if int(d.Chunks) != want || len(chunks(ct)) != want {
			t.Fatalf("%d: кусков %d", n, d.Chunks)
		}
	}
	a, cta := seal(t, make([]byte, 1))
	b, ctb := seal(t, make([]byte, cs))
	if len(cta) != len(ctb) || a.Chunks != b.Chunks {
		t.Fatal("размер шифротекста выдаёт точный размер файла")
	}
}

func TestTamperReorderTruncateExtend(t *testing.T) {
	plain := make([]byte, 3*cs+10)
	_, _ = rand.Read(plain)
	d, ct := seal(t, plain)
	cks := chunks(ct)
	other, octs := seal(t, make([]byte, cs))
	_ = other
	join := func(p ...[]byte) []byte { return bytes.Join(p, nil) }
	flip := append([]byte(nil), ct...)
	flip[len(flip)/2] ^= 1

	cases := map[string][]byte{
		"байт":                flip,
		"перестановка":        join(cks[1], cks[0], cks[2], cks[3]),
		"обрезка":             join(cks[0], cks[1], cks[2]),
		"последний вместо":    join(cks[0], cks[1], cks[3]),
		"дописан чужой кусок": join(append(cks, chunks(octs)[0])...),
		"чужой кусок":         join(cks[0], chunks(octs)[0], cks[2], cks[3]),
		"пусто":               nil,
	}
	for name, bad := range cases {
		// Описание тоже «подогнано» под размер — сервер мог бы переписать CipherSize, но не хеш (он в E2EE).
		dd := d
		if _, err := open(dd, bad); !errors.Is(err, ErrIntegrity) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	// Обрезка с подогнанным описанием (злоумышленник знает ключ? нет — но проверим и подмену числа кусков).
	short := d
	short.Chunks, short.Size, short.CipherSize = 3, 3*cs, uint64(len(join(cks[0], cks[1], cks[2])))
	if _, err := open(short, join(cks[0], cks[1], cks[2])); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("обрезка с подогнанным описанием: %v", err)
	}
	wrong := d
	wrong.Key = other.Key
	if _, err := open(wrong, ct); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("чужой ключ: %v", err)
	}
	badHash := d
	badHash.CipherHash = make([]byte, 32)
	if _, err := open(badHash, ct); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("хеш шифротекста: %v", err)
	}
}

// Потоковая проверка: в вывод попадает только проверенный префикс — переставленный или чужой кусок обнаруживается
// на нём самом, до записи его открытого текста (вызывающий не увидит подставленного даже до финальной сверки).
func TestStreamingWritesOnlyVerifiedPrefix(t *testing.T) {
	plain := make([]byte, 3*cs)
	_, _ = rand.Read(plain)
	d, ct := seal(t, plain)
	cks := chunks(ct)
	_, octs := seal(t, make([]byte, cs))
	for name, c := range map[string]struct {
		ct     []byte
		prefix int
	}{
		"перестановка 1↔2": {bytes.Join([][]byte{cks[0], cks[2], cks[1]}, nil), cs},
		"чужой кусок":      {bytes.Join([][]byte{cks[0], chunks(octs)[0], cks[2]}, nil), cs},
	} {
		got, err := open(d, c.ct)
		if !errors.Is(err, ErrIntegrity) || len(got) != c.prefix || !bytes.Equal(got, plain[:c.prefix]) {
			t.Fatalf("%s: %v, выведено %d", name, err, len(got))
		}
	}
}

func TestDescriptor(t *testing.T) {
	d, _ := seal(t, []byte("файл"))
	if d.Validate() != nil {
		t.Fatal(d)
	}
	for name, mut := range map[string]func(*Descriptor){
		"нет ключа":      func(x *Descriptor) { x.Key = nil },
		"хеш":            func(x *Descriptor) { x.CipherHash = nil },
		"размер > куски": func(x *Descriptor) { x.Size = uint64(x.ChunkSize) + 1 },
		"лишние куски":   func(x *Descriptor) { x.Chunks = 5 },
		"кусок 0":        func(x *Descriptor) { x.ChunkSize = 0 },
	} {
		x := d
		mut(&x)
		if !errors.Is(x.Validate(), ErrDescriptor) {
			t.Fatalf("%s принято", name)
		}
	}
	if s := d.String(); bytes.Contains([]byte(s), d.Key) {
		t.Fatal("описание печатает ключ")
	}
}
