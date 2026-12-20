package test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/broker"
	"github.com/brook/internal/controller"
	"github.com/brook/internal/raft"
	"github.com/brook/internal/server"
	"github.com/brook/pkg/client"
)

type clusterNode struct {
	id       int32
	dataDir  string
	addr     string
	raftAddr string
	raft     *raft.Node
	ctrl     *controller.Controller
	broker   *broker.Broker
	server   *server.Server
	cancel   context.CancelFunc
	errCh    chan error
}

func reservePorts(t *testing.T, n int) []string {
	t.Helper()
	lns := make([]net.Listener, n)
	addrs := make([]string, n)
	for i := 0; i < n; i++ {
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

func startClusterNode(t *testing.T, id int32, dataDir string, brokerAddrs, raftAddrs map[int32]string) *clusterNode {
	t.Helper()

	ln, err := net.Listen("tcp", brokerAddrs[id])
	if err != nil {
		t.Fatalf("node %d listen %s failed: %v", id, brokerAddrs[id], err)
	}

	st, err := raft.OpenFileStorage(filepath.Join(dataDir, "raft"))
	if err != nil {
		_ = ln.Close()
		t.Fatalf("node %d OpenFileStorage failed: %v", id, err)
	}
	tr, err := raft.NewTCPTransport(id, raftAddrs[id], raftAddrs)
	if err != nil {
		_ = st.Close()
		_ = ln.Close()
		t.Fatalf("node %d NewTCPTransport failed: %v", id, err)
	}

	peers := []int32{1, 2, 3}
	rn, err := raft.StartNode(raft.NodeConfig{
		ID:             id,
		Peers:          peers,
		ElectionTicks:  6,
		HeartbeatTicks: 2,
		TickInterval:   25 * time.Millisecond,
	}, st, tr, nil)
	if err != nil {
		_ = tr.Close()
		_ = st.Close()
		_ = ln.Close()
		t.Fatalf("node %d StartNode failed: %v", id, err)
	}

	ctrl := controller.Start(controller.Config{
		NodeID:               id,
		ClusterNodes:         peers,
		BrokerSessionTimeout: 450 * time.Millisecond,
	}, rn)

	bCfg := broker.DefaultConfig()
	bCfg.NodeID = id
	bCfg.DataDir = dataDir
	bCfg.ListenAddr = brokerAddrs[id]
	bCfg.DefaultReplicationFactor = 3
	bCfg.BrokerSessionTimeout = 450 * time.Millisecond
	bCfg.Controller = ctrl
	bCfg.PeerAddrs = brokerAddrs
	bCfg.PeerCall = func(ctx context.Context, addr string, req api.Request) (api.Response, error) {
		return client.CallAddr(ctx, addr, req, client.WithClientID(fmt.Sprintf("broker-%d", id)))
	}

	b, err := broker.Open(bCfg)
	if err != nil {
		_ = ctrl.Close()
		_ = rn.Shutdown(context.Background())
		_ = ln.Close()
		t.Fatalf("node %d broker.Open failed: %v", id, err)
	}

	sCfg := server.DefaultConfig()
	sCfg.ListenAddr = brokerAddrs[id]
	srv := server.New(sCfg, b, slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()

	return &clusterNode{
		id:       id,
		dataDir:  dataDir,
		addr:     brokerAddrs[id],
		raftAddr: raftAddrs[id],
		raft:     rn,
		ctrl:     ctrl,
		broker:   b,
		server:   srv,
		cancel:   cancel,
		errCh:    errCh,
	}
}

func (n *clusterNode) stop(t *testing.T) {
	t.Helper()
	if n == nil {
		return
	}
	n.cancel()
	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = n.server.Shutdown(shutCtx)
	<-n.errCh
	_ = n.broker.Close()
	_ = n.ctrl.Close()
	_ = n.raft.Shutdown(shutCtx)
}

func waitControllerLeader(t *testing.T, nodes map[int32]*clusterNode, timeout time.Duration) int32 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, n := range nodes {
			if n != nil && n.ctrl.IsLeader() {
				return id
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("no controller leader elected within %v", timeout)
	return 0
}

func TestPhase5ThreeNodeControllerClusterFailoverAndRestart(t *testing.T) {
	brokerPorts := reservePorts(t, 3)
	raftPorts := reservePorts(t, 3)
	brokerAddrs := map[int32]string{1: brokerPorts[0], 2: brokerPorts[1], 3: brokerPorts[2]}
	raftAddrs := map[int32]string{1: raftPorts[0], 2: raftPorts[1], 3: raftPorts[2]}
	dataDirs := map[int32]string{1: t.TempDir(), 2: t.TempDir(), 3: t.TempDir()}

	nodes := map[int32]*clusterNode{
		1: startClusterNode(t, 1, dataDirs[1], brokerAddrs, raftAddrs),
		2: startClusterNode(t, 2, dataDirs[2], brokerAddrs, raftAddrs),
		3: startClusterNode(t, 3, dataDirs[3], brokerAddrs, raftAddrs),
	}
	defer func() {
		for _, n := range nodes {
			n.stop(t)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	leaderID := waitControllerLeader(t, nodes, 4*time.Second)

	// Wait until all 3 brokers are registered in metadata.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		img := nodes[leaderID].ctrl.Image()
		alive := 0
		for _, br := range img.Brokers {
			if !br.Fenced {
				alive++
			}
		}
		if alive == 3 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Pick a follower broker and create a 3-partition RF=3 topic through it (tests controller forwarding).
	var followerID int32
	for id := range nodes {
		if id != leaderID {
			followerID = id
			break
		}
	}

	fCli, err := client.Dial(ctx, nodes[followerID].addr)
	if err != nil {
		t.Fatalf("Dial follower %d failed: %v", followerID, err)
	}
	rawResp, err := fCli.Call(ctx, &api.CreateTopicsRequest{
		Topics: []api.CreateTopicSpec{{Name: "events", NumPartitions: 3, ReplicationFactor: 3}},
	})
	_ = fCli.Close()
	if err != nil {
		t.Fatalf("CreateTopics via follower %d failed: %v", followerID, err)
	}
	ctResp := rawResp.(*api.CreateTopicsResponse)
	if ctResp.Topics[0].ErrorCode != api.ErrNone {
		t.Fatalf("CreateTopics returned error: %+v", ctResp.Topics[0])
	}

	// Verify metadata converges identically on all 3 nodes.
	var refTopics []api.TopicMetadata
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		allSynced := true
		refTopics = nil
		for id := int32(1); id <= 3; id++ {
			c, err := client.Dial(ctx, nodes[id].addr)
			if err != nil {
				allSynced = false
				break
			}
			m, err := c.Metadata(ctx, "events")
			_ = c.Close()
			if err != nil || len(m.Topics) != 1 || m.Topics[0].ErrorCode != api.ErrNone || len(m.Topics[0].Partitions) != 3 {
				allSynced = false
				break
			}
			if refTopics == nil {
				refTopics = m.Topics
			} else if !reflect.DeepEqual(m.Topics, refTopics) {
				allSynced = false
				break
			}
		}
		if allSynced {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if len(refTopics) != 1 || len(refTopics[0].Partitions) != 3 {
		t.Fatalf("metadata failed to converge across all 3 nodes: %+v", refTopics)
	}

	// Verify Produce succeeds on partition 0's leader and rejects on a non-leader.
	p0Leader := refTopics[0].Partitions[0].LeaderID
	var nonLeader int32
	for id := int32(1); id <= 3; id++ {
		if id != p0Leader {
			nonLeader = id
			break
		}
	}

	lCli, err := client.Dial(ctx, nodes[p0Leader].addr)
	if err != nil {
		t.Fatalf("Dial p0Leader %d failed: %v", p0Leader, err)
	}
	if _, err := lCli.Produce(ctx, "events", 0, 1, client.Record{Value: []byte("ok")}); err != nil {
		_ = lCli.Close()
		t.Fatalf("Produce on partition leader %d failed: %v", p0Leader, err)
	}
	_ = lCli.Close()

	nlCli, err := client.Dial(ctx, nodes[nonLeader].addr)
	if err != nil {
		t.Fatalf("Dial nonLeader %d failed: %v", nonLeader, err)
	}
	if _, err := nlCli.Produce(ctx, "events", 0, 1, client.Record{Value: []byte("reject")}); !errors.Is(err, api.ErrNotLeaderForPartition) {
		_ = nlCli.Close()
		t.Fatalf("Produce on non-leader %d: expected ErrNotLeaderForPartition, got %v", nonLeader, err)
	}
	_ = nlCli.Close()

	// --- Kill the controller leader and verify election + fencing + partition leader failover ---
	deadLeader := leaderID
	nodes[deadLeader].stop(t)
	nodes[deadLeader] = nil

	newLeader := waitControllerLeader(t, nodes, 4*time.Second)
	if newLeader == deadLeader {
		t.Fatalf("dead leader %d still reported as leader", deadLeader)
	}

	// Wait for deadLeader to be fenced and all partitions to move off deadLeader with epoch >= 2.
	deadline = time.Now().Add(4 * time.Second)
	fencedAndReelected := false
	for time.Now().Before(deadline) {
		img := nodes[newLeader].ctrl.Image()
		if br, ok := img.Brokers[deadLeader]; ok && br.Fenced {
			allMoved := true
			for _, p := range img.Topics["events"].Partitions {
				if p.Leader <= 0 || p.Leader == deadLeader {
					allMoved = false
					break
				}
			}
			if allMoved {
				fencedAndReelected = true
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !fencedAndReelected {
		t.Fatalf("dead leader %d not fenced or partition leaders not re-elected: %+v", deadLeader, nodes[newLeader].ctrl.Image())
	}

	// Create a second topic via the new controller leader.
	cNew, err := client.Dial(ctx, nodes[newLeader].addr)
	if err != nil {
		t.Fatalf("Dial newLeader %d failed: %v", newLeader, err)
	}
	if err := cNew.CreateTopic(ctx, "after-failover", 2); err != nil {
		_ = cNew.Close()
		t.Fatalf("CreateTopic after failover failed: %v", err)
	}
	_ = cNew.Close()

	// --- Restart all 3 nodes and verify persisted Raft & topic metadata consistency ---
	for id := int32(1); id <= 3; id++ {
		if nodes[id] != nil {
			nodes[id].stop(t)
			nodes[id] = nil
		}
	}

	for id := int32(1); id <= 3; id++ {
		nodes[id] = startClusterNode(t, id, dataDirs[id], brokerAddrs, raftAddrs)
	}

	_ = waitControllerLeader(t, nodes, 4*time.Second)

	deadline = time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		allRestored := true
		for id := int32(1); id <= 3; id++ {
			img := nodes[id].ctrl.Image()
			if _, ok1 := img.Topics["events"]; !ok1 {
				allRestored = false
				break
			}
			if _, ok2 := img.Topics["after-failover"]; !ok2 {
				allRestored = false
				break
			}
		}
		if allRestored {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("metadata topics missing on one or more nodes after full cluster restart")
}
