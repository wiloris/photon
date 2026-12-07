package enrollment

import (
	"testing"

	photonpb "github.com/wiloris/photon/photon-core/protobuf"
	"github.com/wiloris/photon/photon-core/services/session"
)

// Коды клиента регистрации — копии перечня photon.proto (пакет не тянет protobuf в рабочий граф ради четырёх
// чисел). Расхождение после перенумерации ловится здесь, а не отказом сервера на первом вызове.
func TestActionCodesMatchProto(t *testing.T) {
	for name, got := range map[string]int32{
		"ACTION_LOCAL_DEVICE_ENROLL":           actionEnroll,
		"ACTION_LOCAL_DEVICE_ENROLL_CHALLENGE": actionEnrollChallenge,
		"ACTION_LOCAL_DEVICE_ENROLL_STATUS":    actionEnrollStatus,
		"ACTION_DEVICE_LIST":                   ActionDeviceList,
		"ACTION_DEVICE_APPROVE":                ActionDeviceApprove,
		"ACTION_DEVICE_REJECT":                 ActionDeviceReject,
		"ACTION_DEVICE_REVOKE":                 ActionDeviceRevoke,
	} {
		if want, ok := photonpb.Action_value[name]; !ok || want != got {
			t.Errorf("%s: в пакете %d, в photon.proto %d (есть: %v)", name, got, want, ok)
		}
	}
	for _, a := range []int32{actionEnroll, actionEnrollChallenge, actionEnrollStatus} {
		if r, err := session.ResourceFor(a); err != nil || r != session.ResourceLocalFeed {
			t.Errorf("%d: ресурс %q %v — локальное действие обязано быть в сотне 800", a, r, err)
		}
	}
	for _, a := range []int32{ActionDeviceList, ActionDeviceApprove, ActionDeviceReject, ActionDeviceRevoke} {
		if r, err := session.ResourceFor(a); err != nil || r != "DeviceResource" {
			t.Errorf("%d: ресурс %q %v, want DeviceResource", a, r, err)
		}
	}
}
