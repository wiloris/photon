package main

import (
	mlsgo "github.com/wiloris/photon/photon-core/adapters/mlsgo"
	"github.com/wiloris/photon/photon-core/services/e2ee"
)

// newMLSEngine — движок E2EE на mls-go (ADR-146 §1) для идентичности устройства. Справочник — справочник группы,
// который e2ee.Service кладёт в контекст операции (ADR-147 §3).
func newMLSEngine(identity []byte) (e2ee.Engine, error) {
	return mlsgo.New(mlsgo.Config{Identity: identity, Directory: e2ee.ContextDirectory{}})
}
