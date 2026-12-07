package servertrust

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
)

// DomainID binds application evidence to the configured trust roots and policy.
// It is independent of IP, certificate renewal and root ordering, but not a root
// set migration. It neither verifies a connection nor changes trust decisions.
func (v *Verifier) DomainID(ep Endpoint) string {
	if v == nil || len(v.rootIDs) == 0 || ep.Name == "" || ep.Policy == "" {
		return ""
	}
	ids := append([]string(nil), v.rootIDs...)
	sort.Strings(ids)
	b, _ := json.Marshal(struct {
		Roots         []string
		Point, Policy string
	}{ids, ep.Name, ep.Policy})
	h := sha256.Sum256(append([]byte("peace/servertrust-domain/v1\x00"), b...))
	return "servertrust-v1:" + hex.EncodeToString(h[:])
}
