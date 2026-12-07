package e2ee

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/wiloris/photon/photon-core/ports"
)

// RecoveryBranchScope identifies a single challenge for a particular MLS
// branch. Its issuer must enforce freshness, enrollment, and catalog scope.
type RecoveryBranchScope struct {
	Realm, Operation, Account, Candidate  string
	WitnessAccount, Witness, Conversation string
	GroupID                               []byte
	Epoch                                 uint64
	Challenge, Catalog                    [32]byte
}

type RecoveryBranchStatement struct {
	VerificationKey [ed25519.PublicKeySize]byte
	DeviceSignature []byte
	BranchSignature []byte // candidate only
}

var ErrRecoveryBranch = errors.New("e2ee: recovery branch proof unavailable or invalid")

// recoveryBranchProver uses the current MLS epoch exporter. A witness receives
// only its derived verification key, and the secret stays inside the engine.
type recoveryBranchProver interface {
	RecoveryBranch(ctx context.Context, st Store, groupID []byte, challenge [32]byte, candidate bool) (uint64, [32]byte, []byte, error)
}

func (s RecoveryBranchScope) digest() ([32]byte, error) {
	for _, part := range []string{s.Realm, s.Operation, s.Account, s.Candidate, s.WitnessAccount, s.Witness, s.Conversation} {
		if part == "" || len(part) > 256 || !utf8.ValidString(part) {
			return [32]byte{}, ErrRecoveryBranch
		}
	}
	if len(s.GroupID) == 0 || len(s.GroupID) > 255 || s.Catalog == ([32]byte{}) || s.Challenge == ([32]byte{}) ||
		(s.Account == s.WitnessAccount && s.Candidate == s.Witness) {
		return [32]byte{}, ErrRecoveryBranch
	}
	body, err := json.Marshal(s)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(append([]byte("photon-mls-recovery-branch-v1\x00"), body...)), nil
}

func branchDeviceInput(scope [32]byte, verificationKey [32]byte, candidate bool, proof []byte) []byte {
	role := "witness"
	if candidate {
		role = "candidate"
	}
	input := append([]byte("photon-mls-recovery-branch-"+role+"-v1\x00"), scope[:]...)
	input = append(input, verificationKey[:]...)
	return append(input, proof...)
}

// RecoveryBranchStatement reads an existing local branch. It does not import
// epochs, mutate MLS state, publish a Commit or give a device account access.
func (s *Service) RecoveryBranchStatement(ctx context.Context, scope RecoveryBranchScope) (RecoveryBranchStatement, error) {
	digest, err := scope.digest()
	prover, supports := s.engine.(recoveryBranchProver)
	if err != nil || !supports || s.dev == nil || s.dev.Sign == nil {
		return RecoveryBranchStatement{}, ErrRecoveryBranch
	}
	candidate := s.dev.Account == scope.Account && s.dev.ID == scope.Candidate
	witness := s.dev.Account == scope.WitnessAccount && s.dev.ID == scope.Witness
	if !candidate && !witness {
		return RecoveryBranchStatement{}, ErrRecoveryBranch
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	var statement RecoveryBranchStatement
	err = s.st.View(ctx, func(tx ports.ReadTx) error {
		state, err := readConv(tx, scope.Conversation)
		if err != nil || !state.Confirmed || !bytes.Equal(state.GroupID, scope.GroupID) {
			return ErrRecoveryBranch
		}
		op := &opStore{ctx: ctx, s: s, tx: tx, writes: map[string][]byte{}}
		members, err := s.engine.Members(ctx, op, state.GroupID)
		if err != nil {
			return err
		}
		for _, required := range [][]byte{Identity(scope.Account, scope.Candidate), Identity(scope.WitnessAccount, scope.Witness)} {
			if !slices.ContainsFunc(members, func(member []byte) bool { return bytes.Equal(member, required) }) {
				return ErrRecoveryBranch
			}
		}
		epoch, key, proof, err := prover.RecoveryBranch(ctx, op, state.GroupID, digest, candidate)
		if err != nil {
			return err
		}
		if epoch != scope.Epoch || key == ([32]byte{}) || candidate && !ed25519.Verify(key[:], digest[:], proof) || !candidate && len(proof) != 0 {
			return ErrRecoveryBranch
		}
		signature, err := s.dev.Sign(ctx, branchDeviceInput(digest, key, candidate, proof))
		if err == nil {
			statement = RecoveryBranchStatement{VerificationKey: key, DeviceSignature: signature, BranchSignature: proof}
		}
		return err
	})
	return statement, err
}

// VerifyRecoveryBranch compares two device-bound attestations. The supplied
// keys must come from the authoritative device registry. The caller must verify
// witness eligibility and consume the challenge separately. This proves only
// the named branch under the independent-witness assumption.
func VerifyRecoveryBranch(scope RecoveryBranchScope, witness, candidate RecoveryBranchStatement, witnessKey, candidateKey ed25519.PublicKey) error {
	digest, err := scope.digest()
	if err != nil || len(witnessKey) != ed25519.PublicKeySize || len(candidateKey) != ed25519.PublicKeySize ||
		bytes.Equal(witnessKey, candidateKey) || len(witness.BranchSignature) != 0 ||
		witness.VerificationKey == ([32]byte{}) || candidate.VerificationKey != witness.VerificationKey ||
		!ed25519.Verify(witnessKey, branchDeviceInput(digest, witness.VerificationKey, false, nil), witness.DeviceSignature) ||
		!ed25519.Verify(candidateKey, branchDeviceInput(digest, candidate.VerificationKey, true, candidate.BranchSignature), candidate.DeviceSignature) ||
		!ed25519.Verify(witness.VerificationKey[:], digest[:], candidate.BranchSignature) {
		return ErrRecoveryBranch
	}
	return nil
}
