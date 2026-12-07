package dispatcher

import (
	"testing"

	photonpb "github.com/wiloris/photon/photon-core/protobuf"
)

// Коды локальных действий регистрации в диспетчере — те же, что в photon.proto.
func TestDeviceEnrollCodesMatchProto(t *testing.T) {
	for name, got := range map[string]int32{
		"ACTION_LOCAL_DEVICE_ENROLL":           actionLocalDeviceEnroll,
		"ACTION_LOCAL_DEVICE_ENROLL_CHALLENGE": actionLocalDeviceEnrollChallenge,
		"ACTION_LOCAL_DEVICE_ENROLL_STATUS":    actionLocalDeviceEnrollStatus,
	} {
		if want, ok := photonpb.Action_value[name]; !ok || want != got {
			t.Errorf("%s: в диспетчере %d, в photon.proto %d (есть: %v)", name, got, want, ok)
		}
	}
}
