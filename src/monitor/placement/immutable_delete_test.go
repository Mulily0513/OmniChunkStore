package placement

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestImmutableDeleteSurvivesDecisionReload(t *testing.T) {
	committed := immutableDecision{Epoch: 1, State: immutableCommitted, PendingRepair: []int32{7}, DurableReplicaHandoff: true}
	deleting, err := committed.beginDelete([]int32{3, 5, 7})
	if err != nil || deleting.State != immutableDeleting || len(deleting.PendingRepair) != 0 || deleting.DurableReplicaHandoff {
		t.Fatalf("begin delete = %+v, %v", deleting, err)
	}
	if _, err := deleting.commit(1, []int32{3, 5, 7}, []int32{3, 5, 7}); err == nil {
		t.Fatal("delete intent allowed a commit")
	}
	partial := deleting.acknowledgeDelete(5)
	encoded, err := json.Marshal(partial)
	if err != nil {
		t.Fatal(err)
	}
	var recovered immutableDecision
	if err := json.Unmarshal(encoded, &recovered); err != nil {
		t.Fatal(err)
	}
	recovered, err = recovered.beginDelete([]int32{3, 5, 7})
	if err != nil || recovered.State != immutableDeleting || !reflect.DeepEqual(recovered.PendingDelete, []int32{3, 7}) {
		t.Fatalf("retry reset persisted progress: %+v, %v", recovered, err)
	}
	recovered = recovered.acknowledgeDelete(5).acknowledgeDelete(99).acknowledgeDelete(3)
	if recovered.State != immutableDeleting || !reflect.DeepEqual(recovered.PendingDelete, []int32{7}) {
		t.Fatalf("invalid or duplicate receipt advanced deletion: %+v", recovered)
	}
	finished := recovered.acknowledgeDelete(7)
	if finished.State != immutableDeleted || len(finished.PendingDelete) != 0 {
		t.Fatalf("final receipt did not complete deletion: %+v", finished)
	}
}
