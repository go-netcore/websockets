package internal

import (
	"fmt"
	"testing"

	"github.com/go-netcore/core/collection/generic"
)

func TestHubGroupRemoveAndMembersSnapshot(t *testing.T) {
	group := &HubGroup{}
	member := generic.StringValue("c1")
	group.AddAsync(member, "room").Wait()
	group.AddAsync(member, "room").Wait()

	members, ok := group.Members("room")
	if !ok || len(members) != 1 || members[0] != member {
		t.Fatalf("members = %v, %v", members, ok)
	}
	members[0] = generic.StringValue("changed")
	membersAgain, _ := group.Members("room")
	if membersAgain[0] != member {
		t.Fatal("Members did not return a snapshot")
	}

	group.RemoveAsync(member, "room").Wait()
	if members, ok := group.Members("room"); ok || len(members) != 0 {
		t.Fatalf("empty group was not removed: %v, %v", members, ok)
	}
}

func TestHubGroupRemoveConnectionFromAllGroups(t *testing.T) {
	group := &HubGroup{}
	for i := 0; i < 10; i++ {
		group.AddAsync(generic.StringValue("target"), fmt.Sprintf("g%d", i)).Wait()
		group.AddAsync(generic.StringValue(fmt.Sprintf("other%d", i)), fmt.Sprintf("g%d", i)).Wait()
	}
	group.RemoveConnection(generic.StringValue("target"))
	for i := 0; i < 10; i++ {
		room := fmt.Sprintf("g%d", i)
		if group.Count(room) != 1 {
			t.Fatalf("%s count = %d, want 1", room, group.Count(room))
		}
	}
}
