package raft_test

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/brook/internal/raft"
)

func reserveFreePorts(t *testing.T, count int) []string {
	t.Helper()
	lns := make([]net.Listener, count)
	addrs := make([]string, count)
	for i := 0; i < count; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen failed: %v", err)
		}
		lns[i] = ln
		addrs[i] = ln.Addr().String()
	}
	for _, ln := range lns {
		_ = ln.Close()
	}
	return addrs
}

func waitForRaftLeader(t *testing.T, nodes map[int32]*raft.Node, timeout time.Duration) int32 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, n := range nodes {
			if n == nil {
				continue
			}
			_, role, _ := n.Status()
			if role == raft.RoleLeader {
				return id
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("no Raft leader elected within %v", timeout)
	return 0
}

func TestRaftClusterElectionReplicationFailoverAndRestart(t *testing.T) {
	addrs := reserveFreePorts(t, 3)
	peerAddrs := map[int32]string{
		1: addrs[0],
		2: addrs[1],
		3: addrs[2],
	}
	peers := []int32{1, 2, 3}
	baseDir := t.TempDir()

	startNode := func(id int32) *raft.Node {
		st, err := raft.OpenFileStorage(filepath.Join(baseDir, fmt.Sprintf("node-%d", id)))
		if err != nil {
			t.Fatalf("OpenFileStorage %d: %v", id, err)
		}
		tr, err := raft.NewTCPTransport(id, peerAddrs[id], peerAddrs)
		if err != nil {
			_ = st.Close()
			t.Fatalf("NewTCPTransport %d: %v", id, err)
		}
		n, err := raft.StartNode(raft.NodeConfig{
			ID:             id,
			Peers:          peers,
			ElectionTicks:  6,
			HeartbeatTicks: 2,
			TickInterval:   25 * time.Millisecond,
		}, st, tr, nil)
		if err != nil {
			_ = tr.Close()
			_ = st.Close()
			t.Fatalf("StartNode %d: %v", id, err)
		}
		return n
	}

	nodes := map[int32]*raft.Node{
		1: startNode(1),
		2: startNode(2),
		3: startNode(3),
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for _, n := range nodes {
			if n != nil {
				_ = n.Shutdown(ctx)
			}
		}
	}()

	leaderID := waitForRaftLeader(t, nodes, 3*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	idx1, err := nodes[leaderID].Propose(ctx, []byte("entry-1"))
	if err != nil {
		t.Fatalf("Propose entry-1 failed: %v", err)
	}

	// Kill the leader and verify a surviving node takes over quickly.
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = nodes[leaderID].Shutdown(shutCtx)
	shutCancel()
	deadID := leaderID
	nodes[deadID] = nil

	newLeader := waitForRaftLeader(t, nodes, 3*time.Second)
	if newLeader == deadID {
		t.Fatalf("dead node %d reported as leader", deadID)
	}

	idx2, err := nodes[newLeader].Propose(ctx, []byte("entry-2"))
	if err != nil || idx2 <= idx1 {
		t.Fatalf("Propose entry-2 on new leader %d failed: idx2=%d err=%v", newLeader, idx2, err)
	}

	// Restart the killed node and verify it catches up on committed entries from disk + leader.
	nodes[deadID] = startNode(deadID)

	sawEntry2 := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case e := <-nodes[deadID].ApplyCh():
			if string(e.Data) == "entry-2" && e.Index == idx2 {
				sawEntry2 = true
			}
		case <-time.After(25 * time.Millisecond):
		}
		if sawEntry2 {
			break
		}
	}
	if !sawEntry2 {
		t.Fatalf("restarted node %d did not receive committed entry-2 (idx %d)", deadID, idx2)
	}
}
