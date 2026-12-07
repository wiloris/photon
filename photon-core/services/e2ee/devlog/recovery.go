package devlog

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/x509"
)

// RecoveryPlan identifies the current journal without changing its published head.
type RecoveryPlan struct {
	Generation uint32 `json:"generation"`
	Genesis    []byte `json:"genesis,omitempty"`
	Public     []byte `json:"public"`
}

// RecoverySetup is a complete new generation. The proof binds a persisted
// MLS signing key to the signed journal and the device's first KeyPackage.
type RecoverySetup struct {
	Genesis    []byte `json:"genesis"`
	MLS        []byte `json:"mls"`
	KeyPackage []byte `json:"key_package"`
	Proof      []byte `json:"proof"`
}

func (s RecoverySetup) SigningInput() []byte {
	var out bytes.Buffer
	out.WriteString("photon-recovery-ready-v1\x00")
	bin(&out, s.Genesis)
	bin(&out, s.MLS)
	bin(&out, s.KeyPackage)
	return out.Bytes()
}

func (s RecoverySetup) VerifyProof(der []byte) bool {
	key, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return false
	}
	pub, ok := key.(*ecdsa.PublicKey)
	if !ok || pub.Params().BitSize != 256 {
		return false
	}
	digest := sha256.Sum256(s.SigningInput())
	return ecdsa.VerifyASN1(pub, digest[:], s.Proof)
}
