package group_test

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/group"
	"github.com/brook/internal/log"
)

func openTestOffsetLogs(t *testing.T, count int) ([]*log.Log, string) {
	t.Helper()
	base := t.TempDir()
	logs := make([]*log.Log, count)
	for i := 0; i < count; i++ {
		pl, err := log.Open(fmt.Sprintf("%s/part-%d", base, i), log.DefaultConfig())
		if err != nil {
			t.Fatalf("log.Open %d failed: %v", i, err)
		}
		logs[i] = pl
	}
	return logs, base
}

func closeLogs(logs []*log.Log) {
	for _, pl := range logs {
		_ = pl.Close()
	}
}

func TestSubscriptionAndAssignmentCodec(t *testing.T) {
	sub := group.Subscription{Topics: []string{"orders", "events"}}
	rawSub := group.EncodeSubscription(sub)
	gotSub, err := group.DecodeSubscription(rawSub)
	if err != nil || !reflect.DeepEqual(gotSub, sub) {
		t.Fatalf("subscription round-trip mismatch: got=%+v err=%v", gotSub, err)
	}

	assign := group.Assignment{
		Topics: []group.AssignedTopic{
			{Topic: "events", Partitions: []int32{0, 2, 4}},
			{Topic: "orders", Partitions: []int32{1}},
		},
	}
	rawAssign := group.EncodeAssignment(assign)
	gotAssign, err := group.DecodeAssignment(rawAssign)
	if err != nil || !reflect.DeepEqual(gotAssign, assign) {
		t.Fatalf("assignment round-trip mismatch: got=%+v err=%v", gotAssign, err)
	}
}

func TestRangeAndRoundRobinAssignors(t *testing.T) {
	subs := map[string]group.Subscription{
		"c1": {Topics: []string{"t1", "t2"}},
		"c2": {Topics: []string{"t1", "t2"}},
		"c3": {Topics: []string{"t1"}},
	}
	parts := map[string][]int32{
		"t1": {0, 1, 2, 3, 4},
		"t2": {0, 1, 2},
	}

	rOut := (group.RangeAssignor{}).Assign(subs, parts)
	wantRange := map[string]group.Assignment{
		"c1": {Topics: []group.AssignedTopic{{Topic: "t1", Partitions: []int32{0, 1}}, {Topic: "t2", Partitions: []int32{0, 1}}}},
		"c2": {Topics: []group.AssignedTopic{{Topic: "t1", Partitions: []int32{2, 3}}, {Topic: "t2", Partitions: []int32{2}}}},
		"c3": {Topics: []group.AssignedTopic{{Topic: "t1", Partitions: []int32{4}}}},
	}
	if !reflect.DeepEqual(rOut, wantRange) {
		t.Fatalf("RangeAssignor mismatch:\n got: %+v\nwant: %+v", rOut, wantRange)
	}

	rrOut := (group.RoundRobinAssignor{}).Assign(subs, parts)
	// Verify every subscribed partition is assigned exactly once across members.
	seen := make(map[string]int)
	for mID, a := range rrOut {
		for _, at := range a.Topics {
			for _, p := range at.Partitions {
				key := fmt.Sprintf("%s-%d", at.Topic, p)
				seen[key]++
				// Verify c3 is never assigned t2.
				if mID == "c3" && at.Topic == "t2" {
					t.Fatalf("c3 should not be assigned t2")
				}
			}
		}
	}
	if len(seen) != 8 {
		t.Fatalf("expected 8 unique partitions assigned, got %d (%+v)", len(seen), seen)
	}
	for k, count := range seen {
		if count != 1 {
			t.Fatalf("partition %s assigned %d times", k, count)
		}
	}
}

func TestCoordinatorJoinSyncHeartbeatLeaveAndTimeout(t *testing.T) {
	logs, _ := openTestOffsetLogs(t, 4)
	defer closeLogs(logs)

	cfg := group.DefaultConfig()
	cfg.MinSessionTimeout = 50 * time.Millisecond
	cfg.InitialRebalanceDelay = 20 * time.Millisecond
	cfg.RebalanceTimeout = 500 * time.Millisecond

	coord, err := group.NewCoordinator(cfg, logs)
	if err != nil {
		t.Fatalf("NewCoordinator failed: %v", err)
	}
	defer coord.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	meta := group.EncodeSubscription(group.Subscription{Topics: []string{"events"}})

	// Two members join concurrently.
	var wg sync.WaitGroup
	joins := make([]*api.JoinGroupResponse, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			joins[idx] = coord.JoinGroup(ctx, fmt.Sprintf("c-%d", idx), &api.JoinGroupRequest{
				GroupID:            "g1",
				SessionTimeoutMs:   150,
				RebalanceTimeoutMs: 400,
				ProtocolType:       "consumer",
				Protocols:          []api.GroupProtocol{{Name: "range", Metadata: meta}},
			})
		}(i)
	}
	wg.Wait()

	for i, j := range joins {
		if j.ErrorCode != api.ErrNone || j.GenerationID != 1 {
			t.Fatalf("join %d unexpected: %+v", i, j)
		}
	}

	// Leader syncs assignments, follower syncs concurrently.
	syncs := make([]*api.SyncGroupResponse, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			j := joins[idx]
			req := &api.SyncGroupRequest{
				GroupID:      "g1",
				GenerationID: j.GenerationID,
				MemberID:     j.MemberID,
			}
			if j.MemberID == j.LeaderID {
				for _, m := range j.Members {
					req.Assignments = append(req.Assignments, api.GroupAssignment{
						MemberID:   m.MemberID,
						Assignment: []byte("assigned-" + m.MemberID),
					})
				}
			}
			syncs[idx] = coord.SyncGroup(ctx, req)
		}(i)
	}
	wg.Wait()

	for i, s := range syncs {
		if s.ErrorCode != api.ErrNone || string(s.Assignment) != "assigned-"+joins[i].MemberID {
			t.Fatalf("sync %d unexpected: %+v", i, s)
		}
	}

	// Heartbeat works in Stable state.
	hb := coord.Heartbeat(&api.HeartbeatRequest{GroupID: "g1", GenerationID: 1, MemberID: joins[0].MemberID})
	if hb.ErrorCode != api.ErrNone {
		t.Fatalf("expected ErrNone heartbeat, got %v", hb.ErrorCode)
	}

	// Stop heartbeating member 1; keep member 0 alive -> member 1 times out and triggers rebalance.
	deadline := time.Now().Add(1 * time.Second)
	rebalTriggered := false
	for time.Now().Before(deadline) {
		r := coord.Heartbeat(&api.HeartbeatRequest{GroupID: "g1", GenerationID: 1, MemberID: joins[0].MemberID})
		if r.ErrorCode == api.ErrRebalanceInProgress {
			rebalTriggered = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !rebalTriggered {
		t.Fatalf("expected session timeout of member 1 to trigger ErrRebalanceInProgress for member 0")
	}

	// Member 0 rejoins alone and settles in generation 2.
	j2 := coord.JoinGroup(ctx, "c-0", &api.JoinGroupRequest{
		GroupID:            "g1",
		MemberID:           joins[0].MemberID,
		SessionTimeoutMs:   150,
		RebalanceTimeoutMs: 400,
		ProtocolType:       "consumer",
		Protocols:          []api.GroupProtocol{{Name: "range", Metadata: meta}},
	})
	if j2.ErrorCode != api.ErrNone || j2.GenerationID != 2 || len(j2.Members) != 1 {
		t.Fatalf("unexpected rejoin after timeout: %+v", j2)
	}

	// LeaveGroup returns group to Empty.
	lv := coord.LeaveGroup(&api.LeaveGroupRequest{GroupID: "g1", MemberID: joins[0].MemberID})
	if lv.ErrorCode != api.ErrNone {
		t.Fatalf("LeaveGroup failed: %v", lv.ErrorCode)
	}
	st, _, cnt := coord.GroupState("g1")
	if st != group.StateEmpty || cnt != 0 {
		t.Fatalf("expected Empty with 0 members, got %s (%d)", st, cnt)
	}
}

func TestOffsetCommitAndRestartReplay(t *testing.T) {
	base := t.TempDir()
	openLogs := func() []*log.Log {
		logs := make([]*log.Log, 4)
		for i := 0; i < 4; i++ {
			pl, err := log.Open(fmt.Sprintf("%s/part-%d", base, i), log.DefaultConfig())
			if err != nil {
				t.Fatalf("log.Open %d failed: %v", i, err)
			}
			logs[i] = pl
		}
		return logs
	}

	logs1 := openLogs()
	coord1, err := group.NewCoordinator(group.DefaultConfig(), logs1)
	if err != nil {
		t.Fatalf("NewCoordinator 1 failed: %v", err)
	}

	cResp := coord1.OffsetCommit(&api.OffsetCommitRequest{
		GroupID:      "orders-cg",
		GenerationID: -1,
		Topics: []api.OffsetCommitTopic{
			{
				Topic: "orders",
				Partitions: []api.OffsetCommitPartition{
					{Partition: 0, Offset: 12, Metadata: "m0"},
					{Partition: 1, Offset: 25, Metadata: "m1"},
				},
			},
		},
	})
	if cResp.Topics[0].Partitions[0].ErrorCode != api.ErrNone || cResp.Topics[0].Partitions[1].ErrorCode != api.ErrNone {
		t.Fatalf("first OffsetCommit failed: %+v", cResp)
	}

	// Overwrite partition 0 offset.
	cResp2 := coord1.OffsetCommit(&api.OffsetCommitRequest{
		GroupID:      "orders-cg",
		GenerationID: -1,
		Topics: []api.OffsetCommitTopic{
			{Topic: "orders", Partitions: []api.OffsetCommitPartition{{Partition: 0, Offset: 99, Metadata: "m0-new"}}},
		},
	})
	if cResp2.Topics[0].Partitions[0].ErrorCode != api.ErrNone {
		t.Fatalf("second OffsetCommit failed: %+v", cResp2)
	}

	_ = coord1.Close()
	closeLogs(logs1)

	// Reopen logs & coordinator -> verify replayed offsets.
	logs2 := openLogs()
	defer closeLogs(logs2)
	coord2, err := group.NewCoordinator(group.DefaultConfig(), logs2)
	if err != nil {
		t.Fatalf("NewCoordinator 2 failed: %v", err)
	}
	defer coord2.Close()

	fResp := coord2.OffsetFetch(&api.OffsetFetchRequest{
		GroupID: "orders-cg",
		Topics:  []api.OffsetFetchTopic{{Topic: "orders", Partitions: []int32{0, 1, 2}}},
	})
	if fResp.ErrorCode != api.ErrNone {
		t.Fatalf("OffsetFetch error: %v", fResp.ErrorCode)
	}
	parts := fResp.Topics[0].Partitions
	if parts[0].Offset != 99 || parts[0].Metadata != "m0-new" ||
		parts[1].Offset != 25 || parts[1].Metadata != "m1" ||
		parts[2].Offset != -1 {
		t.Fatalf("unexpected replayed offsets: %+v", parts)
	}
}
