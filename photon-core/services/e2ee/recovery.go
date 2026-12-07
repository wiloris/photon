package e2ee

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"math"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
)

// PrepareRecovery persists the new device's MLS keys before asking the server
// to publish the next journal generation. It never advances the local journal.
const preparedRecoveryKey = "recovery/prepared-setup"

func (s *Service) PrepareRecovery(ctx context.Context, plan devlog.RecoveryPlan) (devlog.RecoverySetup, error) {
	var setup devlog.RecoverySetup
	d, err := s.device()
	if err != nil {
		return setup, err
	}
	if s.rec == nil || !bytes.Equal(s.rec.PublicKey, plan.Public) || len(plan.Public) != ed25519.PublicKeySize ||
		plan.Generation == math.MaxUint32 || (plan.Generation == 0 && len(plan.Genesis) != 0) ||
		(plan.Generation != 0 && len(plan.Genesis) != 32) {
		return setup, errors.New("e2ee: no matching recovery key and journal")
	}
	genesis := devlog.GenesisWithRecovery(d.Account, plan.Generation+1, d.ID, d.PublicKey, s.rec.PublicKey, plan.Genesis)
	genesis, err = s.signEntry(ctx, genesis)
	if err != nil {
		return setup, err
	}
	if plan.Generation != 0 {
		genesis.LinkSig, err = s.rec.Sign(ctx, genesis.LinkInput())
		if err != nil {
			return setup, err
		}
	}
	state, _, err := (devlog.State{}).Apply(genesis)
	if err != nil {
		return setup, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err = s.update(ctx, func(op *opStore, _ ports.WriteTx) error {
		prepared, err := op.Get(preparedRecoveryKey)
		switch {
		case err == nil:
			if err := json.Unmarshal(prepared, &setup); err != nil {
				return err
			}
			if !bytes.Equal(setup.Genesis, genesis.Marshal()) {
				return errors.New("e2ee: the prepared recovery belongs to a different plan")
			}
			return nil
		case !errors.Is(err, ErrNotFound):
			return err
		}
		if init, ok := s.engine.(IdentityProvisioner); ok {
			if err := init.ProvisionIdentity(op); err != nil {
				return err
			}
		}
		binding := state.Next(devlog.OpMLS, d.ID, d.ID)
		binding.MLS, err = s.engine.SigningKey(ctx, op)
		if err != nil {
			return err
		}
		binding, err = s.signEntry(ctx, binding)
		if err != nil {
			return err
		}
		setup.Genesis = genesis.Marshal()
		setup.MLS = binding.Marshal()
		setup.KeyPackage, err = s.engine.NewKeyPackage(ctx, op)
		if err != nil {
			return err
		}
		setup.Proof, err = s.engine.Sign(ctx, op, setup.SigningInput())
		if err != nil {
			return err
		}
		prepared, err = json.Marshal(setup)
		if err != nil {
			return err
		}
		return op.Put(preparedRecoveryKey, prepared)
	})
	return setup, err
}
