package controller

import (
	"context"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/raft"
)

func TestMetadataImageDeterministicFencingAndUncleanElectionDisabled(t *testing.T) {
	img := newMetadataImage()
	img.Apply(1, Command{Type: cmdTypeRegisterBroker, RegisterBroker: &CmdRegisterBroker{NodeID: 1, Host: "127.0.0.1", Port: 9001, Epoch: 1}})
	img.Apply(2, Command{Type: cmdTypeRegisterBroker, RegisterBroker: &CmdRegisterBroker{NodeID: 2, Host: "127.0.0.1", Port: 9002, Epoch: 1}})
	img.Apply(3, Command{Type: cmdTypeRegisterBroker, RegisterBroker: &CmdRegisterBroker{NodeID: 3, Host: "127.0.0.1", Port: 9003, Epoch: 1}})

	// Create partition 0 with Replicas [1, 2, 3], ISR [1, 2] (node 3 out-of-sync).
	img.Apply(4, Command{
		Type: cmdTypeCreateTopic,
		CreateTopic: &CmdCreateTopic{
			Name:       "orders",
			Partitions: map[int32][]int32{0: {1, 2, 3}},
		},
	})
	img.Apply(5, Command{
		Type: cmdTypeAlterPartition,
		AlterPartition: &CmdAlterPartition{
			Topic:       "orders",
			Partition:   0,
			LeaderEpoch: 1,
			NewLeader:   1,
			NewISR:      []int32{1, 2},
		},
	})

	// Fence node 1 -> node 2 (surviving ISR) must become leader, LeaderEpoch becomes 2.
	img.Apply(6, Command{Type: cmdTypeFenceBroker, FenceBroker: &CmdFenceBroker{NodeID: 1}})
	p := img.Topics["orders"].Partitions[0]
	if p.Leader != 2 || p.LeaderEpoch != 2 {
		t.Fatalf("expected leader=2 epoch=2 after fencing 1, got %+v", p)
	}

	// Fence node 2 -> node 3 is NOT in ISR and unclean election is disabled -> Leader must be -1!
	img.Apply(7, Command{Type: cmdTypeFenceBroker, FenceBroker: &CmdFenceBroker{NodeID: 2}})
	p = img.Topics["orders"].Partitions[0]
	if p.Leader != -1 || p.LeaderEpoch != 3 {
		t.Fatalf("expected leader=-1 (unclean disabled) epoch=3 after fencing 2, got %+v", p)
	}

	// Re-register node 2 -> regains leadership from ISR, LeaderEpoch becomes 4.
	img.Apply(8, Command{Type: cmdTypeRegisterBroker, RegisterBroker: &CmdRegisterBroker{NodeID: 2, Host: "127.0.0.1", Port: 9002, Epoch: 2}})
	p = img.Topics["orders"].Partitions[0]
	if p.Leader != 2 || p.LeaderEpoch != 4 {
		t.Fatalf("expected leader=2 epoch=4 after re-registering 2, got %+v", p)
	}
}

func TestSingleNodeControllerLifecycleAndFencing(t *testing.T) {
	st := raft.NewMemStorage()
	rn, err := raft.StartNode(raft.NodeConfig{
		ID:             1,
		Peers:          []int32{1},
		ElectionTicks:  3,
		HeartbeatTicks: 1,
		TickInterval:   15 * time.Millisecond,
	}, st, nil, nil)
	if err != nil {
		t.Fatalf("StartNode failed: %v", err)
	}
	defer func() {
		_ = rn.Shutdown(context.Background())
	}()

	ctrl := Start(Config{
		NodeID:               1,
		ClusterNodes:         []int32{1},
		BrokerSessionTimeout: 120 * time.Millisecond,
	}, rn)
	defer ctrl.Close()

	// Wait for single-node leader election.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !ctrl.IsLeader() {
		time.Sleep(15 * time.Millisecond)
	}
	if !ctrl.IsLeader() {
		t.Fatal("single-node controller did not elect itself leader")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	reg := ctrl.RegisterBroker(ctx, &api.BrokerRegistrationRequest{NodeID: 1, Host: "127.0.0.1", Port: 9092})
	if reg.ErrorCode != api.ErrNone {
		t.Fatalf("RegisterBroker failed: %+v", reg)
	}

	ct := ctrl.CreateTopic(ctx, "events", 3, 1)
	if ct.ErrorCode != api.ErrNone {
		t.Fatalf("CreateTopic failed: %+v", ct)
	}

	// Verify heartbeat succeeds, then let BrokerSessionTimeout expire -> broker gets fenced.
	hb := ctrl.HeartbeatBroker(&api.BrokerHeartbeatRequest{NodeID: 1, BrokerEpoch: reg.BrokerEpoch})
	if hb.ErrorCode != api.ErrNone || hb.Fenced {
		t.Fatalf("expected healthy heartbeat, got %+v", hb)
	}

	deadline = time.Now().Add(2 * time.Second)
	fenced := false
	for time.Now().Before(deadline) {
		img := ctrl.Image()
		if b, ok := img.Brokers[1]; ok && b.Fenced {
			fenced = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !fenced {
		t.Fatal("expected broker 1 to be fenced after missing heartbeats")
	}
}
