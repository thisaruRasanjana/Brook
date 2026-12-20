package test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/broker"
	"github.com/brook/internal/controller"
	"github.com/brook/internal/log"
	"github.com/brook/internal/raft"
	"github.com/brook/internal/server"
	"github.com/brook/pkg/client"
)

func startReplicatedNode(t *testing.T, id int32, dataDir string, brokerAddrs, raftAddrs map[int32]string) *clusterNode {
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
	bCfg.MinInsyncReplicas = 2
	bCfg.ReplicaLagTimeMax = 400 * time.Millisecond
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

func recordEpochLeaders(t *testing.T, seen map[int32]int32, nodes map[int32]*clusterNode, topic string, partition int32) {
	t.Helper()
	for _, n := range nodes {
		if n == nil {
			continue
		}
		img := n.ctrl.Image()
		ti, ok := img.Topics[topic]
		if !ok {
			continue
		}
		p, ok := ti.Partitions[partition]
		if !ok || p.Leader <= 0 {
			continue
		}
		if prev, exists := seen[p.LeaderEpoch]; exists && prev != p.Leader {
			t.Fatalf("INVARIANT 4 VIOLATED: %s-%d epoch %d had leaders %d and %d", topic, partition, p.LeaderEpoch, prev, p.Leader)
		}
		seen[p.LeaderEpoch] = p.Leader
	}
}

func verifyReplicaLogsIdentical(t *testing.T, dataDirs map[int32]string, topic string, partition int32, upToOffset int64) [][]byte {
	t.Helper()
	var ref [][]byte

	for id := int32(1); id <= 3; id++ {
		dir := filepath.Join(dataDirs[id], fmt.Sprintf("%s-%d", topic, partition))
		pl, err := log.Open(dir, log.DefaultConfig())
		if err != nil {
			t.Fatalf("open replica log node %d: %v", id, err)
		}

		var got [][]byte
		var expectedNext int64
		for expectedNext < upToOffset {
			res, err := pl.Read(expectedNext, 1024*1024)
			if err != nil {
				_ = pl.Close()
				t.Fatalf("node %d read at %d failed (LEO=%d): %v", id, expectedNext, pl.LEO(), err)
			}
			if len(res.Batches) == 0 {
				_ = pl.Close()
				t.Fatalf("node %d missing committed data at offset %d (LEO=%d, want %d)", id, expectedNext, pl.LEO(), upToOffset)
			}
			for _, raw := range res.Batches {
				hdr, err := batch.ParseHeader(raw)
				if err != nil {
					_ = pl.Close()
					t.Fatalf("node %d corrupt batch header: %v", id, err)
				}
				// Invariant 2: strictly contiguous offsets, no gaps or duplicates.
				if hdr.BaseOffset != expectedNext {
					_ = pl.Close()
					t.Fatalf("INVARIANT 2 VIOLATED node %d: got baseOffset %d, expected %d", id, hdr.BaseOffset, expectedNext)
				}
				expectedNext = hdr.NextOffset()
				if expectedNext <= upToOffset {
					got = append(got, raw)
				}
			}
		}
		_ = pl.Close()

		if ref == nil {
			ref = got
		} else {
			if len(got) != len(ref) {
				t.Fatalf("INVARIANT 3 VIOLATED node %d: %d batches vs ref %d batches", id, len(got), len(ref))
			}
			for i := range ref {
				// Compare bytes [21:] (payload+CRC) and baseOffset [0:8] (epoch header may vary only across re-stamps).
				if !bytes.Equal(got[i][0:8], ref[i][0:8]) || !bytes.Equal(got[i][21:], ref[i][21:]) {
					t.Fatalf("INVARIANT 3 VIOLATED node %d at batch %d: data mismatch", id, i)
				}
			}
		}
	}
	return ref
}

func TestPhase6ReplicationChaosAndInvariants(t *testing.T) {
	brokerPorts := reservePorts(t, 3)
	raftPorts := reservePorts(t, 3)
	brokerAddrs := map[int32]string{1: brokerPorts[0], 2: brokerPorts[1], 3: brokerPorts[2]}
	raftAddrs := map[int32]string{1: raftPorts[0], 2: raftPorts[1], 3: raftPorts[2]}
	dataDirs := map[int32]string{1: t.TempDir(), 2: t.TempDir(), 3: t.TempDir()}

	nodes := map[int32]*clusterNode{
		1: startReplicatedNode(t, 1, dataDirs[1], brokerAddrs, raftAddrs),
		2: startReplicatedNode(t, 2, dataDirs[2], brokerAddrs, raftAddrs),
		3: startReplicatedNode(t, 3, dataDirs[3], brokerAddrs, raftAddrs),
	}
	stopAll := func() {
		for id := int32(1); id <= 3; id++ {
			if nodes[id] != nil {
				nodes[id].stop(t)
				nodes[id] = nil
			}
		}
	}
	defer stopAll()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	ctrlLeader := waitControllerLeader(t, nodes, 4*time.Second)

	// Wait for all 3 brokers to register.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		alive := 0
		for _, br := range nodes[ctrlLeader].ctrl.Image().Brokers {
			if !br.Fenced {
				alive++
			}
		}
		if alive == 3 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Create 1-partition RF=3 topic "rep".
	cAdmin, err := client.Dial(ctx, nodes[ctrlLeader].addr)
	if err != nil {
		t.Fatalf("Dial controller failed: %v", err)
	}
	_, err = cAdmin.Call(ctx, &api.CreateTopicsRequest{
		Topics: []api.CreateTopicSpec{{Name: "rep", NumPartitions: 1, ReplicationFactor: 3}},
	})
	_ = cAdmin.Close()
	if err != nil {
		t.Fatalf("CreateTopics rep failed: %v", err)
	}

	epochLeaders := make(map[int32]int32)
	getPartLeader := func() (int32, int) {
		for _, n := range nodes {
			if n == nil {
				continue
			}
			img := n.ctrl.Image()
			if p, ok := img.Topics["rep"].Partitions[0]; ok && p.Leader > 0 {
				return p.Leader, len(p.ISR)
			}
		}
		return 0, 0
	}

	var partLeader int32
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		partLeader, _ = getPartLeader()
		if partLeader > 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if partLeader <= 0 {
		t.Fatal("no partition leader assigned for rep-0")
	}
	recordEpochLeaders(t, epochLeaders, nodes, "rep", 0)

	// Track every acknowledged acks=all write (Invariant 1).
	acked := make(map[int64]string)
	produceAll := func(count int, prefix string) {
		for i := 0; i < count; i++ {
			var lastErr error
			val := fmt.Sprintf("%s-%d", prefix, i)
			for attempt := 0; attempt < 20; attempt++ {
				lid, _ := getPartLeader()
				if lid <= 0 || nodes[lid] == nil {
					time.Sleep(50 * time.Millisecond)
					continue
				}
				recordEpochLeaders(t, epochLeaders, nodes, "rep", 0)
				cli, err := client.Dial(ctx, nodes[lid].addr)
				if err != nil {
					lastErr = err
					time.Sleep(40 * time.Millisecond)
					continue
				}
				off, err := cli.Produce(ctx, "rep", 0, -1, client.Record{Value: []byte(val)})
				_ = cli.Close()
				if err == nil {
					acked[off] = val
					lastErr = nil
					break
				}
				lastErr = err
				time.Sleep(60 * time.Millisecond)
			}
			if lastErr != nil {
				t.Fatalf("acks=all Produce %s failed: %v", val, lastErr)
			}
		}
	}

	// 1. Healthy 3-node acks=all replication.
	produceAll(15, "healthy")

	// Consumers must see all 15 committed records via HW.
	pCli, err := client.Dial(ctx, nodes[partLeader].addr)
	if err != nil {
		t.Fatalf("Dial partLeader failed: %v", err)
	}
	fRes, err := pCli.Fetch(ctx, "rep", 0, 0, 1024*1024, 1, 500*time.Millisecond)
	_ = pCli.Close()
	if err != nil || len(fRes.Records) != 15 || fRes.HighWatermark < 15 {
		t.Fatalf("expected 15 committed records with HW>=15, got len=%d hw=%d err=%v", len(fRes.Records), fRes.HighWatermark, err)
	}

	// 2. Kill a follower -> ISR shrinks 3 -> 2, acks=all still succeeds (min.insync.replicas=2).
	var deadFollower int32
	for id := int32(1); id <= 3; id++ {
		if id != partLeader {
			deadFollower = id
			break
		}
	}
	nodes[deadFollower].stop(t)
	nodes[deadFollower] = nil

	deadline = time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		_, isrLen := getPartLeader()
		if isrLen == 2 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if _, isrLen := getPartLeader(); isrLen != 2 {
		t.Fatalf("expected ISR to shrink to 2 after killing follower %d, got %d", deadFollower, isrLen)
	}

	produceAll(10, "degraded")

	// Restart follower -> catches up and rejoins ISR (size 3).
	nodes[deadFollower] = startReplicatedNode(t, deadFollower, dataDirs[deadFollower], brokerAddrs, raftAddrs)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, isrLen := getPartLeader()
		if isrLen == 3 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if _, isrLen := getPartLeader(); isrLen != 3 {
		t.Fatalf("expected restarted follower %d to rejoin ISR (size 3), got %d", deadFollower, isrLen)
	}

	// 3. Kill the partition leader -> surviving nodes elect new leader, zero acks=all writes lost.
	deadLeader, _ := getPartLeader()
	nodes[deadLeader].stop(t)
	nodes[deadLeader] = nil

	deadline = time.Now().Add(5 * time.Second)
	var newLeader int32
	for time.Now().Before(deadline) {
		lid, _ := getPartLeader()
		if lid > 0 && lid != deadLeader {
			newLeader = lid
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if newLeader == 0 {
		t.Fatalf("no new partition leader elected after killing %d", deadLeader)
	}
	recordEpochLeaders(t, epochLeaders, nodes, "rep", 0)

	// Wait for newLeader's ISR to stabilize (>= 2), then write more acks=all records.
	deadline = time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if _, isrLen := getPartLeader(); isrLen >= 2 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	produceAll(10, "after-failover")

	// Restart former leader so all 3 replicas catch up and converge.
	nodes[deadLeader] = startReplicatedNode(t, deadLeader, dataDirs[deadLeader], brokerAddrs, raftAddrs)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, isrLen := getPartLeader()
		if isrLen == 3 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}

	// 4. Rolling restart of all 3 nodes one by one.
	for id := int32(1); id <= 3; id++ {
		nodes[id].stop(t)
		nodes[id] = startReplicatedNode(t, id, dataDirs[id], brokerAddrs, raftAddrs)
		waitControllerLeader(t, nodes, 4*time.Second)
		recordEpochLeaders(t, epochLeaders, nodes, "rep", 0)
	}

	// Allow final replication convergence, then stop all brokers to inspect disk logs directly.
	totalAcked := int64(len(acked))
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		lid, _ := getPartLeader()
		if lid <= 0 {
			time.Sleep(30 * time.Millisecond)
			continue
		}
		c, err := client.Dial(ctx, nodes[lid].addr)
		if err != nil {
			time.Sleep(30 * time.Millisecond)
			continue
		}
		r, err := c.Fetch(ctx, "rep", 0, 0, 1024*1024, 1, 200*time.Millisecond)
		_ = c.Close()
		if err == nil && int64(len(r.Records)) >= totalAcked {
			// Invariant 1: Every acknowledged write is present with exact value.
			byOff := make(map[int64]string, len(r.Records))
			for _, rec := range r.Records {
				byOff[rec.Offset] = string(rec.Value)
			}
			for off, wantVal := range acked {
				if gotVal, ok := byOff[off]; !ok || gotVal != wantVal {
					t.Fatalf("INVARIANT 1 VIOLATED: acked offset %d (%q) missing/changed (%q)", off, wantVal, gotVal)
				}
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	stopAll()

	// Verify Invariants 2 & 3 directly across all 3 replica logs on disk!
	verifyReplicaLogsIdentical(t, dataDirs, "rep", 0, totalAcked)
}
