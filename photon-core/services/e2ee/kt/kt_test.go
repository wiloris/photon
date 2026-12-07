package kt

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"testing"

	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
)

// Векторы RFC 6962 из набора Certificate Transparency: корни деревьев из первых 1..8 листьев.
var (
	vecLeaves = []string{"", "00", "10", "2021", "3031", "40414243", "5051525354555657", "606162636465666768696a6b6c6d6e6f"}
	vecRoots  = []string{
		"6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d",
		"fac54203e7cc696cf0dfcb42c92a1d9dbaf70ad9e621f4bd8d98662f00e3c125",
		"aeb6bcfe274b70a14fb067a5e5578264db0fa9b51af5e0ba159158f329e06e77",
		"d37ee418976dd95753c1c73862b9398fa2a2cf9b4ff0fdfe8b30cd95209614b7",
		"4e3bbb1f7b478dcfe71fb631631519a3bca12c9aefca1612bfce4c13a86264d4",
		"76e67dadbcdf1e10e1b74ddc608abd2f98dfb16fbce75277b5232a127f2087ef",
		"ddb89be403809e325750d3d263cd78929c2942b7942a34b77e122c9594a74c8c",
		"5dc9da79a70659a9ad559cb701ded9a2ab9d823aad2f4960cfe370eff4604328",
	}
)

func TestRootVectors(t *testing.T) {
	if hex.EncodeToString((&Range{}).Root()) != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Fatal("корень пустого дерева")
	}
	var r Range
	for i, l := range vecLeaves {
		b, _ := hex.DecodeString(l)
		r.Append(LeafHash(b))
		if got := hex.EncodeToString(r.Root()); got != vecRoots[i] {
			t.Fatalf("%d листьев: %s", i+1, got)
		}
	}
}

// mth — Merkle Tree Hash RFC 6962 §2.1 по определению (рекурсивно): эталон для компактного представления.
func mth(hs [][]byte) []byte {
	switch len(hs) {
	case 0:
		return EmptyRoot()
	case 1:
		return hs[0]
	}
	k := 1
	for k*2 < len(hs) {
		k *= 2
	}
	return nodeHash(mth(hs[:k]), mth(hs[k:]))
}

func TestRangeMatchesDefinition(t *testing.T) {
	var r Range
	var hs [][]byte
	for i := 0; i < 300; i++ {
		h := LeafHash([]byte{byte(i), byte(i >> 8)})
		hs = append(hs, h)
		r.Append(h)
		if !bytes.Equal(r.Root(), mth(hs)) {
			t.Fatalf("%d листьев", i+1)
		}
		if bits := popcount(r.Size); bits != len(r.Hashes) {
			t.Fatalf("%d листьев: %d поддеревьев", i+1, len(r.Hashes))
		}
	}
	c := r.Clone()
	c.Append(LeafHash([]byte("x")))
	if bytes.Equal(c.Root(), r.Root()) || r.Size != 300 {
		t.Fatal("копия не независима")
	}
}

func popcount(n uint64) int {
	c := 0
	for ; n > 0; n &= n - 1 {
		c++
	}
	return c
}

func TestLeafRoundTrip(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(nil)
	e := devlog.Genesis("100000001", 1, "d1", priv.Public().(ed25519.PublicKey))
	l := LeafOf(e)
	got, err := ParseLeaf(l.Marshal())
	if err != nil || got != l || got.Account != AccountTag("100000001") || !bytes.Equal(got.Entry[:], e.Hash()) {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := ParseLeaf(l.Marshal()[1:]); err == nil {
		t.Fatal("короткий лист")
	}
	if AccountTag("100000001") == AccountTag("100000002") {
		t.Fatal("метки аккаунтов совпали")
	}
}

func TestHeadSignature(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	other, _, _ := ed25519.GenerateKey(nil)
	root := EmptyRoot()
	h := Sign(priv, 0, root)
	if h.Verify(pub) != nil {
		t.Fatal("подпись не проверена")
	}
	if h.Verify(other) == nil {
		t.Fatal("чужой ключ")
	}
	for _, bad := range []Head{{Size: 1, Root: h.Root, Sig: h.Sig}, {Size: 0, Root: LeafHash(nil), Sig: h.Sig}} {
		if bad.Verify(pub) == nil {
			t.Fatalf("изменённая голова принята: %+v", bad)
		}
	}
	h2 := Sign(priv, 0, LeafHash(nil))
	if !Equivocation(pub, h, h2) || Equivocation(pub, h, h) || Equivocation(other, h, h2) {
		t.Fatal("доказательство раздвоения")
	}
	if Equivocation(pub, h, Sign(priv, 1, LeafHash(nil))) {
		t.Fatal("разные размеры — не самодостаточное доказательство")
	}
}
