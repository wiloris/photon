package mlsgo

import (
	"context"
	"crypto/ed25519"
	"errors"

	"github.com/wiloris/photon/photon-core/services/e2ee"
)

// RecoveryBranch derives a signing key scoped to one challenge. The exporter
// secret and the signing key never leave this method.
func (e *Engine) RecoveryBranch(ctx context.Context, st e2ee.Store, groupID []byte, transcript [32]byte, candidate bool) (uint64, [32]byte, []byte, error) {
	var epoch uint64
	var public [32]byte
	var proof []byte
	err := e.with(ctx, st, func() error {
		ep, err := e.client.Epoch(ctx, groupID)
		if err != nil {
			return local(err, "reading recovery epoch failed")
		}
		seed, err := e.client.Export(ctx, groupID, "PEACE MLS Continuity Branch Proof v1", transcript[:], ed25519.SeedSize)
		if err != nil {
			return local(err, "deriving recovery branch proof failed")
		}
		defer clear(seed)
		if len(seed) != ed25519.SeedSize {
			return errors.New("mlsgo: invalid recovery exporter length")
		}
		key := ed25519.NewKeyFromSeed(seed)
		defer clear(key)
		copy(public[:], key[ed25519.SeedSize:])
		if candidate {
			proof = ed25519.Sign(key, transcript[:])
		}
		epoch = ep
		return nil
	})
	return epoch, public, proof, err
}
