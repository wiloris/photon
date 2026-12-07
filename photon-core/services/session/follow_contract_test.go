package session

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	pb "github.com/wiloris/photon/photon-core/protobuf"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestFollowActionsAndUserResource(t *testing.T) {
	actions := []pb.Action{
		pb.Action_ACTION_FOLLOW,
		pb.Action_ACTION_UNFOLLOW,
		pb.Action_ACTION_FOLLOW_ACCEPT,
		pb.Action_ACTION_FOLLOW_REJECT,
		pb.Action_ACTION_FOLLOW_CANCEL,
		pb.Action_ACTION_FOLLOWER_REMOVE,
		pb.Action_ACTION_FOLLOW_LIST,
	}
	request := (&pb.PhotonRequest{}).ProtoReflect().Descriptor().Fields()
	response := (&pb.PhotonResponse{}).ProtoReflect().Descriptor().Fields()
	for i, action := range actions {
		want := 239 + i
		if int(action) != want {
			t.Fatalf("%s = %d, want %d", action, action, want)
		}
		if resource, err := ResourceFor(int32(action)); resource != "UserResource" || err != nil {
			t.Fatalf("%s resource %q: %v", action, resource, err)
		}
		req, resp := "FollowTargetPayload", "FollowChangeResponse"
		if action == pb.Action_ACTION_FOLLOW_LIST {
			req, resp = "FollowListPayload", "FollowListResponse"
		}
		for _, c := range []struct {
			fields protoreflect.FieldDescriptors
			want   string
		}{{request, req}, {response, resp}} {
			field := c.fields.ByNumber(protoreflect.FieldNumber(want))
			if field == nil || string(field.Message().Name()) != c.want {
				t.Fatalf("%s field %d must contain %s", action, want, c.want)
			}
		}
	}
	old := []pb.Action{pb.Action_ACTION_FRIEND_REQUEST, pb.Action_ACTION_FRIEND_ACCEPT, pb.Action_ACTION_FRIEND_REMOVE,
		pb.Action_ACTION_FRIEND_LIST, pb.Action_ACTION_PRIVACY_GET, pb.Action_ACTION_PRIVACY_SET}
	for i, action := range old {
		if int(action) != 223+i {
			t.Fatalf("legacy action changed: %s = %d", action, action)
		}
	}
	if _, err := ResourceFor(246); !errors.Is(err, ErrUnknownAction) {
		t.Fatalf("unknown action was routed: %v", err)
	}
}

func TestFollowWireJSON(t *testing.T) {
	target := "100000002"
	for _, test := range []struct {
		input any
		want  string
	}{
		{&pb.FollowTargetPayload{PhotonId: target}, `{"photon_id":"100000002"}`},
		{&pb.FollowListPayload{PhotonId: &target}, `{"photon_id":"100000002"}`},
		{&pb.FollowListPayload{}, `{}`},
	} {
		got, err := json.Marshal(test.input)
		if err != nil || string(got) != test.want {
			t.Fatalf("wire JSON = %s, %v, want %s", got, err, test.want)
		}
	}
	for _, state := range []string{"none", "pending", "accepted", "rejected", "cancelled"} {
		var response pb.FollowChangeResponse
		raw, err := json.Marshal(&pb.FollowChangeResponse{State: state})
		if err != nil || json.Unmarshal(raw, &response) != nil || response.GetState() != state ||
			string(raw) != `{"state":"`+state+`"}` {
			t.Fatalf("state round trip failed: %s", raw)
		}
	}
	var list pb.FollowListResponse
	raw := `{"followers":[],"following":[],"incoming_requests":[],"outgoing_requests":[{"photon_id":"100000002","state":"pending","created_at":9007199254740993,"updated_at":9007199254740994}]}`
	if err := json.Unmarshal([]byte(raw), &list); err != nil {
		t.Fatal(err)
	}
	entry := list.GetOutgoingRequests()
	want := &pb.FollowListEntry{PhotonId: target, State: "pending", CreatedAt: 9007199254740993, UpdatedAt: 9007199254740994}
	if len(entry) != 1 || !reflect.DeepEqual(entry[0], want) || list.Followers == nil || list.Following == nil || list.IncomingRequests == nil {
		t.Fatalf("incorrect list decode: %v", &list)
	}
}
