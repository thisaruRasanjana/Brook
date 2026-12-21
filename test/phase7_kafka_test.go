package test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/broker"
	"github.com/brook/internal/server"
	"github.com/brook/internal/wire/kafka"
)

type kafkaTestConn struct {
	conn net.Conn
	corr int32
}

func dialKafka(t *testing.T, addr string) *kafkaTestConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial kafka %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &kafkaTestConn{conn: conn}
}

func (c *kafkaTestConn) call(t *testing.T, key api.APIKey, version int16, req api.Request) api.Response {
	t.Helper()
	c.corr++
	hdr := api.RequestHeader{
		APIKey:        key,
		APIVersion:    version,
		CorrelationID: c.corr,
		ClientID:      "phase7-test",
	}
	payload, err := kafka.EncodeRequest(hdr, req)
	if err != nil {
		t.Fatalf("EncodeRequest %s v%d: %v", key, version, err)
	}
	if err := c.conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if err := kafka.WriteFrame(c.conn, payload); err != nil {
		t.Fatalf("WriteFrame %s v%d: %v", key, version, err)
	}
	frame, err := kafka.ReadFrame(c.conn, kafka.DefaultMaxFrameSize)
	if err != nil {
		t.Fatalf("ReadFrame %s v%d: %v", key, version, err)
	}
	gotCorr, resp, err := kafka.DecodeResponse(frame, key, version)
	if err != nil {
		t.Fatalf("DecodeResponse %s v%d: %v", key, version, err)
	}
	if gotCorr != c.corr {
		t.Fatalf("correlation mismatch: got %d want %d", gotCorr, c.corr)
	}
	return resp
}

func (c *kafkaTestConn) sendNoReply(t *testing.T, key api.APIKey, version int16, req api.Request) {
	t.Helper()
	c.corr++
	hdr := api.RequestHeader{
		APIKey:        key,
		APIVersion:    version,
		CorrelationID: c.corr,
		ClientID:      "phase7-test",
	}
	payload, err := kafka.EncodeRequest(hdr, req)
	if err != nil {
		t.Fatalf("EncodeRequest %s v%d: %v", key, version, err)
	}
	if err := c.conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if err := kafka.WriteFrame(c.conn, payload); err != nil {
		t.Fatalf("WriteFrame %s v%d: %v", key, version, err)
	}
}

func buildTestBatch(t *testing.T, key, value string) []byte {
	t.Helper()
	now := time.Now().UnixMilli()
	raw, err := batch.Encode(&batch.Batch{
		BaseTimestamp: now,
		MaxTimestamp:  now,
		Records: []batch.Record{{
			OffsetDelta:    0,
			TimestampDelta: 0,
			Key:            []byte(key),
			Value:          []byte(value),
		}},
	})
	if err != nil {
		t.Fatalf("batch.Encode: %v", err)
	}
	return raw
}

func startKafkaListener(t *testing.T, b *broker.Broker) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen kafka: %v", err)
	}
	sCfg := server.DefaultConfig()
	sCfg.ListenAddr = ln.Addr().String()
	sCfg.Codec = kafka.NewCodec()
	srv := server.New(sCfg, b, slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx, ln)
	}()
	t.Cleanup(func() {
		cancel()
		_ = srv.Shutdown(context.Background())
		<-done
	})
	return ln.Addr().String()
}

func TestPhase7KafkaSingleNodeFullWorkflow(t *testing.T) {
	bCfg := broker.DefaultConfig()
	bCfg.NodeID = 1
	bCfg.DataDir = t.TempDir()
	bCfg.ListenAddr = "127.0.0.1:0"
	b, err := broker.Open(bCfg)
	if err != nil {
		t.Fatalf("broker.Open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })

	kafkaAddr := startKafkaListener(t, b)
	c := dialKafka(t, kafkaAddr)

	// 1. ApiVersions must advertise the exact implemented ranges.
	avResp := c.call(t, api.APIApiVersions, 2, &api.ApiVersionsRequest{}).(*api.ApiVersionsResponse)
	if avResp.ErrorCode != api.ErrNone {
		t.Fatalf("ApiVersions error: %v", avResp.ErrorCode)
	}
	if !reflect.DeepEqual(avResp.APIs, kafka.SupportedAPIVersions()) {
		t.Fatalf("advertised APIs mismatch:\ngot:  %#v\nwant: %#v", avResp.APIs, kafka.SupportedAPIVersions())
	}

	// 2. InitProducerId stub returns monotonic producer IDs.
	pid1 := c.call(t, api.APIInitProducerId, 0, &api.InitProducerIdRequest{TransactionTimeoutMs: 60000}).(*api.InitProducerIdResponse)
	pid2 := c.call(t, api.APIInitProducerId, 0, &api.InitProducerIdRequest{TransactionTimeoutMs: 60000}).(*api.InitProducerIdResponse)
	if pid1.ErrorCode != api.ErrNone || pid2.ErrorCode != api.ErrNone || pid2.ProducerID <= pid1.ProducerID {
		t.Fatalf("unexpected InitProducerId responses: %+v, %+v", pid1, pid2)
	}

	// 3. CreateTopics.
	ctResp := c.call(t, api.APICreateTopics, 0, &api.CreateTopicsRequest{
		Topics: []api.CreateTopicSpec{{Name: "orders", NumPartitions: 1, ReplicationFactor: 1}},
	}).(*api.CreateTopicsResponse)
	if len(ctResp.Topics) != 1 || ctResp.Topics[0].ErrorCode != api.ErrNone {
		t.Fatalf("CreateTopics failed: %+v", ctResp)
	}

	// 4. Metadata v2.
	metaResp := c.call(t, api.APIMetadata, 2, &api.MetadataRequest{Topics: []string{"orders"}}).(*api.MetadataResponse)
	if len(metaResp.Brokers) != 1 || len(metaResp.Topics) != 1 || metaResp.Topics[0].ErrorCode != api.ErrNone {
		t.Fatalf("Metadata failed: %+v", metaResp)
	}

	// 5. Produce acks=1.
	b1 := buildTestBatch(t, "k1", "v1")
	pResp := c.call(t, api.APIProduce, 3, &api.ProduceRequest{
		Acks:      1,
		TimeoutMs: 5000,
		Topics: []api.ProduceTopic{{
			Topic:      "orders",
			Partitions: []api.ProducePartition{{Partition: 0, Batch: b1}},
		}},
	}).(*api.ProduceResponse)
	partRes := pResp.Topics[0].Partitions[0]
	if partRes.ErrorCode != api.ErrNone || partRes.BaseOffset != 0 {
		t.Fatalf("Produce acks=1 failed: %+v", partRes)
	}

	// 6. Produce acks=0 emits NO response frame; follow-up ListOffsets proves the write landed.
	b2 := buildTestBatch(t, "k2", "v2")
	c.sendNoReply(t, api.APIProduce, 3, &api.ProduceRequest{
		Acks:      0,
		TimeoutMs: 5000,
		Topics: []api.ProduceTopic{{
			Topic:      "orders",
			Partitions: []api.ProducePartition{{Partition: 0, Batch: b2}},
		}},
	})

	deadline := time.Now().Add(2 * time.Second)
	var latest int64
	for time.Now().Before(deadline) {
		lo := c.call(t, api.APIListOffsets, 1, &api.ListOffsetsRequest{
			Topics: []api.ListOffsetsTopic{{
				Topic:      "orders",
				Partitions: []api.ListOffsetsPartition{{Partition: 0, Timestamp: api.OffsetLatest}},
			}},
		}).(*api.ListOffsetsResponse)
		latest = lo.Topics[0].Partitions[0].Offset
		if latest >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if latest != 2 {
		t.Fatalf("expected latest offset 2 after acks=0 produce, got %d", latest)
	}

	// 7. Fetch streams both RecordBatch v2 payloads from disk via FileRange.
	fResp := c.call(t, api.APIFetch, 4, &api.FetchRequest{
		ReplicaID: -1,
		MaxWaitMs: 100,
		MinBytes:  1,
		MaxBytes:  1024 * 1024,
		Topics: []api.FetchTopic{{
			Topic:      "orders",
			Partitions: []api.FetchPartition{{Partition: 0, FetchOffset: 0, MaxBytes: 65536}},
		}},
	}).(*api.FetchResponse)
	fPart := fResp.Topics[0].Partitions[0]
	if fPart.ErrorCode != api.ErrNone || fPart.HighWatermark != 2 || len(fPart.Batches) == 0 {
		t.Fatalf("Fetch failed: %+v", fPart)
	}
	streamed := fPart.Batches[0]
	var values []string
	for off := 0; off < len(streamed); {
		hdr, err := batch.ParseHeader(streamed[off:])
		if err != nil {
			t.Fatalf("batch.ParseHeader at %d failed: %v", off, err)
		}
		frameLen := 12 + int(hdr.BatchLength)
		bDec, err := batch.Decode(streamed[off : off+frameLen])
		if err != nil {
			t.Fatalf("batch.Decode at %d failed: %v", off, err)
		}
		for _, rec := range bDec.Records {
			values = append(values, string(rec.Value))
		}
		off += frameLen
	}
	if !reflect.DeepEqual(values, []string{"v1", "v2"}) {
		t.Fatalf("unexpected fetched values: got %v want [v1 v2]", values)
	}

	// 8. Consumer group lifecycle: FindCoordinator -> JoinGroup -> SyncGroup -> Heartbeat -> OffsetCommit -> OffsetFetch -> LeaveGroup.
	fc := c.call(t, api.APIFindCoordinator, 1, &api.FindCoordinatorRequest{Key: "cg-kafka"}).(*api.FindCoordinatorResponse)
	if fc.ErrorCode != api.ErrNone {
		t.Fatalf("FindCoordinator failed: %+v", fc)
	}

	jg := c.call(t, api.APIJoinGroup, 1, &api.JoinGroupRequest{
		GroupID:            "cg-kafka",
		SessionTimeoutMs:   5000,
		RebalanceTimeoutMs: 5000,
		MemberID:           "",
		ProtocolType:       "consumer",
		Protocols:          []api.GroupProtocol{{Name: "range", Metadata: []byte("sub")}},
	}).(*api.JoinGroupResponse)
	if jg.ErrorCode != api.ErrNone || jg.MemberID == "" {
		t.Fatalf("JoinGroup failed: %+v", jg)
	}

	sg := c.call(t, api.APISyncGroup, 0, &api.SyncGroupRequest{
		GroupID:      "cg-kafka",
		GenerationID: jg.GenerationID,
		MemberID:     jg.MemberID,
		Assignments:  []api.GroupAssignment{{MemberID: jg.MemberID, Assignment: []byte("assign-p0")}},
	}).(*api.SyncGroupResponse)
	if sg.ErrorCode != api.ErrNone || !bytes.Equal(sg.Assignment, []byte("assign-p0")) {
		t.Fatalf("SyncGroup failed: %+v", sg)
	}

	hb := c.call(t, api.APIHeartbeat, 0, &api.HeartbeatRequest{
		GroupID:      "cg-kafka",
		GenerationID: jg.GenerationID,
		MemberID:     jg.MemberID,
	}).(*api.HeartbeatResponse)
	if hb.ErrorCode != api.ErrNone {
		t.Fatalf("Heartbeat failed: %+v", hb)
	}

	oc := c.call(t, api.APIOffsetCommit, 2, &api.OffsetCommitRequest{
		GroupID:      "cg-kafka",
		GenerationID: jg.GenerationID,
		MemberID:     jg.MemberID,
		Topics: []api.OffsetCommitTopic{{
			Topic:      "orders",
			Partitions: []api.OffsetCommitPartition{{Partition: 0, Offset: 2, Metadata: "done"}},
		}},
	}).(*api.OffsetCommitResponse)
	if oc.Topics[0].Partitions[0].ErrorCode != api.ErrNone {
		t.Fatalf("OffsetCommit failed: %+v", oc)
	}

	of := c.call(t, api.APIOffsetFetch, 2, &api.OffsetFetchRequest{
		GroupID: "cg-kafka",
		Topics:  []api.OffsetFetchTopic{{Topic: "orders", Partitions: []int32{0}}},
	}).(*api.OffsetFetchResponse)
	if of.ErrorCode != api.ErrNone || of.Topics[0].Partitions[0].Offset != 2 {
		t.Fatalf("OffsetFetch failed: %+v", of)
	}

	lg := c.call(t, api.APILeaveGroup, 0, &api.LeaveGroupRequest{
		GroupID:  "cg-kafka",
		MemberID: jg.MemberID,
	}).(*api.LeaveGroupResponse)
	if lg.ErrorCode != api.ErrNone {
		t.Fatalf("LeaveGroup failed: %+v", lg)
	}
}

func TestPhase7KafkaThreeNodeReplicatedCluster(t *testing.T) {
	brokerPorts := reservePorts(t, 3)
	raftPorts := reservePorts(t, 3)
	brokerAddrs := map[int32]string{1: brokerPorts[0], 2: brokerPorts[1], 3: brokerPorts[2]}
	raftAddrs := map[int32]string{1: raftPorts[0], 2: raftPorts[1], 3: raftPorts[2]}

	nodes := make(map[int32]*clusterNode, 3)
	kafkaAddrs := make(map[int32]string, 3)
	for id := int32(1); id <= 3; id++ {
		n := startReplicatedNode(t, id, t.TempDir(), brokerAddrs, raftAddrs)
		nodes[id] = n
		kafkaAddrs[id] = startKafkaListener(t, n.broker)
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.stop(t)
		}
	})

	ctrlID := waitControllerLeader(t, nodes, 5*time.Second)
	ctrlNode := nodes[ctrlID]
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(ctrlNode.ctrl.Image().Brokers) == 3 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(ctrlNode.ctrl.Image().Brokers) != 3 {
		t.Fatalf("expected 3 registered brokers, got %d", len(ctrlNode.ctrl.Image().Brokers))
	}

	// Create RF=3 topic via Kafka wire protocol on the controller.
	kc := dialKafka(t, kafkaAddrs[ctrlNode.id])
	ct := kc.call(t, api.APICreateTopics, 0, &api.CreateTopicsRequest{
		Topics: []api.CreateTopicSpec{{Name: "replicated-kafka", NumPartitions: 1, ReplicationFactor: 3}},
	}).(*api.CreateTopicsResponse)
	if ct.Topics[0].ErrorCode != api.ErrNone {
		t.Fatalf("CreateTopics failed: %+v", ct)
	}

	// Wait for metadata to propagate across all 3 brokers.
	var leaderID int32
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		meta := kc.call(t, api.APIMetadata, 2, &api.MetadataRequest{Topics: []string{"replicated-kafka"}}).(*api.MetadataResponse)
		if len(meta.Brokers) == 3 && len(meta.Topics) == 1 && len(meta.Topics[0].Partitions) == 1 {
			p := meta.Topics[0].Partitions[0]
			if p.LeaderID > 0 && len(p.ISR) == 3 {
				leaderID = p.LeaderID
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leaderID == 0 {
		t.Fatal("timed out waiting for replicated-kafka metadata with 3 ISR brokers")
	}

	// Non-leader must reject Produce with Kafka error code 6 (NOT_LEADER_FOR_PARTITION).
	followerID := int32(1)
	if followerID == leaderID {
		followerID = 2
	}
	fc := dialKafka(t, kafkaAddrs[followerID])
	badProduce := fc.call(t, api.APIProduce, 3, &api.ProduceRequest{
		Acks:      -1,
		TimeoutMs: 3000,
		Topics: []api.ProduceTopic{{
			Topic:      "replicated-kafka",
			Partitions: []api.ProducePartition{{Partition: 0, Batch: buildTestBatch(t, "k", "wrong")}},
		}},
	}).(*api.ProduceResponse)
	if badProduce.Topics[0].Partitions[0].ErrorCode != api.ErrNotLeaderForPartition {
		t.Fatalf("expected NOT_LEADER_FOR_PARTITION (6), got %v", badProduce.Topics[0].Partitions[0].ErrorCode)
	}

	// Leader accepts acks=-1 Produce and replicates to all 3 replicas.
	lc := dialKafka(t, kafkaAddrs[leaderID])
	okProduce := lc.call(t, api.APIProduce, 3, &api.ProduceRequest{
		Acks:      -1,
		TimeoutMs: 5000,
		Topics: []api.ProduceTopic{{
			Topic:      "replicated-kafka",
			Partitions: []api.ProducePartition{{Partition: 0, Batch: buildTestBatch(t, "rk1", "rv1")}},
		}},
	}).(*api.ProduceResponse)
	if okProduce.Topics[0].Partitions[0].ErrorCode != api.ErrNone {
		t.Fatalf("leader acks=-1 Produce failed: %+v", okProduce)
	}

	// Fetch from leader over Kafka wire protocol returns the replicated record.
	fResp := lc.call(t, api.APIFetch, 4, &api.FetchRequest{
		ReplicaID: -1,
		MaxWaitMs: 200,
		MinBytes:  1,
		MaxBytes:  1024 * 1024,
		Topics: []api.FetchTopic{{
			Topic:      "replicated-kafka",
			Partitions: []api.FetchPartition{{Partition: 0, FetchOffset: 0, MaxBytes: 65536}},
		}},
	}).(*api.FetchResponse)
	fPart := fResp.Topics[0].Partitions[0]
	if fPart.ErrorCode != api.ErrNone || fPart.HighWatermark < 1 || len(fPart.Batches) == 0 {
		t.Fatalf("leader Fetch failed: %+v", fPart)
	}
	bDec, err := batch.Decode(fPart.Batches[0])
	if err != nil {
		t.Fatalf("batch.Decode failed: %v", err)
	}
	if len(bDec.Records) != 1 || !bytes.Equal(bDec.Records[0].Value, []byte("rv1")) {
		t.Fatalf("unexpected record value: %+v", bDec.Records)
	}
}
