package servertrust

import "testing"

func TestDomainIDBinding(t *testing.T) {
	ep := Endpoint{Name: "server", Policy: "1.2.3"}
	a := (&Verifier{rootIDs: []string{"a", "b", "c"}}).DomainID(ep)
	b := (&Verifier{rootIDs: []string{"c", "b", "a"}}).DomainID(ep)
	if a == "" || a != b {
		t.Fatal("root order changes domain")
	}
	for _, different := range []string{
		(&Verifier{rootIDs: []string{"a", "b", "d"}}).DomainID(ep),
		(&Verifier{rootIDs: []string{"a", "b", "c"}}).DomainID(Endpoint{Name: "bridge", Policy: ep.Policy}),
		(&Verifier{rootIDs: []string{"a", "b", "c"}}).DomainID(Endpoint{Name: ep.Name, Policy: "1.2.4"}),
	} {
		if different == a {
			t.Fatal("domain collision")
		}
	}
	var missing *Verifier
	if missing.DomainID(ep) != "" || (&Verifier{}).DomainID(ep) != "" {
		t.Fatal("missing roots accepted")
	}
}
