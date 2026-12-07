package attach

import (
	"errors"
	"math"
	"testing"
)

func TestProfileRejectsUnboundedDescriptors(t *testing.T) {
	d, ct := seal(t, []byte("abc"))
	if err := d.ValidateAES256GCM(uint64(len(ct))); err != nil {
		t.Fatal(err)
	}
	cases := []func(*Descriptor){
		func(d *Descriptor) { d.Key = []byte{1} },
		func(d *Descriptor) { d.CipherSize = math.MaxUint64 },
		func(d *Descriptor) { d.CipherSize = math.MaxInt64 },
		func(d *Descriptor) { d.CipherSize++ },
		func(d *Descriptor) { d.Size = math.MaxUint64 },
		func(d *Descriptor) { d.Chunks = 2; d.Size = 0 },
	}
	for i, change := range cases {
		bad := d
		change(&bad)
		if !errors.Is(bad.ValidateAES256GCM(math.MaxUint64), ErrDescriptor) {
			t.Fatalf("accepted case %d", i)
		}
	}
	if err := d.ValidateAES256GCM(d.CipherSize - 1); !errors.Is(err, ErrDescriptor) {
		t.Fatal(err)
	}
	for _, size := range []uint64{0, 1, cs, cs + 1, 2 * cs} {
		n, err := AES256GCMSize(size, cs)
		if err != nil {
			t.Fatal(err)
		}
		_, ct := seal(t, make([]byte, size))
		if n != uint64(len(ct)) {
			t.Fatalf("size %d", size)
		}
	}
	if _, err := AES256GCMSize(math.MaxUint64, cs); !errors.Is(err, ErrDescriptor) {
		t.Fatal(err)
	}
}
