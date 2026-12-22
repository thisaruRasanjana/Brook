package test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/broker"
	"github.com/brook/internal/server"
	"github.com/brook/internal/wire/kafka"
	"github.com/brook/pkg/client"
)

func soakDuration(t *testing.T) time.Duration {
	t.Helper()
	raw := os.Getenv("BROOK_SOAK_DURATION")
	if raw == "" {
		return 3 * time.Second
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		t.Fatalf("invalid BROOK_SOAK_DURATION %q: %v", raw, err)
	}
	return d
}

func startDualListenerBroker(t *testing.T, dataDir string) (nativeAddr, kafkaAddr string, stop func()) {
	t.Helper()
	bCfg := broker.DefaultConfig()
	bCfg.NodeID = 1
	bCfg.DataDir = dataDir
	bCfg.ListenAddr = "127.0.0.1:0"
	b, err := broker.Open(bCfg)
	if err != nil {
		t.Fatalf("broker.Open: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	nativeLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = b.Close()
		t.Fatalf("listen native: %v", err)
	}
	nCfg := server.DefaultConfig()
	nCfg.ListenAddr = nativeLn.Addr().String()
	nativeSrv := server.New(nCfg, b, logger)

	kafkaLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = nativeLn.Close()
		_ = b.Close()
		t.Fatalf("listen kafka: %v", err)
	}
	kCfg := server.DefaultConfig()
	kCfg.ListenAddr = kafkaLn.Addr().String()
	kCfg.Codec = kafka.NewCodec()
	kafkaSrv := server.New(kCfg, b, logger)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = nativeSrv.Serve(ctx, nativeLn)
	}()
	go func() {
		defer wg.Done()
		_ = kafkaSrv.Serve(ctx, kafkaLn)
	}()

	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			shutCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer sCancel()
			_ = kafkaSrv.Shutdown(shutCtx)
			_ = nativeSrv.Shutdown(shutCtx)
			wg.Wait()
			_ = b.Close()
		})
	}
	return nativeLn.Addr().String(), kafkaLn.Addr().String(), stop
}

func TestPhase8SoakAndRestartDurability(t *testing.T) {
	dur := soakDuration(t)
	dataDir := t.TempDir()

	// Record baseline goroutine count after a short settle.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	nativeAddr, kafkaAddr, stop := startDualListenerBroker(t, dataDir)

	const topic = "soak-events"
	ctx := context.Background()
	resp, err := client.CallAddr(ctx, nativeAddr, &api.CreateTopicsRequest{
		Topics: []api.CreateTopicSpec{{Name: topic, NumPartitions: 1, ReplicationFactor: 1}},
	})
	if err != nil {
		stop()
		t.Fatalf("CreateTopics: %v", err)
	}
	if ct := resp.(*api.CreateTopicsResponse); len(ct.Topics) != 1 || ct.Topics[0].ErrorCode != api.ErrNone {
		stop()
		t.Fatalf("CreateTopics failed: %+v", ct)
	}

	var produced atomic.Int64
	var kafkaProduced atomic.Int64
	deadline := time.Now().Add(dur)

	var wg sync.WaitGroup
	// Native producer goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		c, err := client.Dial(ctx, nativeAddr, client.WithClientID("soak-native-prod"))
		if err != nil {
			t.Errorf("native dial: %v", err)
			return
		}
		defer func() { _ = c.Close() }()
		p := client.NewProducer(c, topic, 1)
		for seq := 0; time.Now().Before(deadline); seq++ {
			payload := []byte(fmt.Sprintf("native-%06d", seq))
			if _, err := p.Send(ctx, 0, client.Record{Key: []byte("n"), Value: payload}); err != nil {
				t.Errorf("native produce %d: %v", seq, err)
				return
			}
			produced.Add(1)
		}
	}()

	// Kafka wire producer goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := net.DialTimeout("tcp", kafkaAddr, 2*time.Second)
		if err != nil {
			t.Errorf("kafka dial: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		corr := int32(0)
		for seq := 0; time.Now().Before(deadline); seq++ {
			corr++
			now := time.Now().UnixMilli()
			raw, err := batch.Encode(&batch.Batch{
				BaseTimestamp: now,
				MaxTimestamp:  now,
				Records: []batch.Record{{
					Key:   []byte("k"),
					Value: []byte(fmt.Sprintf("kafka-%06d", seq)),
				}},
			})
			if err != nil {
				t.Errorf("batch.Encode: %v", err)
				return
			}
			reqBytes, err := kafka.EncodeRequest(
				api.RequestHeader{APIKey: api.APIProduce, APIVersion: 3, CorrelationID: corr, ClientID: "soak-kafka"},
				&api.ProduceRequest{
					Acks:      1,
					TimeoutMs: 5000,
					Topics: []api.ProduceTopic{{
						Topic:      topic,
						Partitions: []api.ProducePartition{{Partition: 0, Batch: raw}},
					}},
				},
			)
			if err != nil {
				t.Errorf("kafka EncodeRequest: %v", err)
				return
			}
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Errorf("set deadline: %v", err)
				return
			}
			if err := kafka.WriteFrame(conn, reqBytes); err != nil {
				t.Errorf("kafka WriteFrame: %v", err)
				return
			}
			frame, err := kafka.ReadFrame(conn, kafka.DefaultMaxFrameSize)
			if err != nil {
				t.Errorf("kafka ReadFrame: %v", err)
				return
			}
			gotCorr, resp, err := kafka.DecodeResponse(frame, api.APIProduce, 3)
			if err != nil || gotCorr != corr {
				t.Errorf("kafka DecodeResponse: corr=%d want=%d err=%v", gotCorr, corr, err)
				return
			}
			if pr := resp.(*api.ProduceResponse); pr.Topics[0].Partitions[0].ErrorCode != api.ErrNone {
				t.Errorf("kafka produce error: %+v", pr)
				return
			}
			kafkaProduced.Add(1)
		}
	}()

	// Native consumer reading continuously while producers write.
	var consumed atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		c, err := client.Dial(ctx, nativeAddr, client.WithClientID("soak-cons"))
		if err != nil {
			t.Errorf("consumer dial: %v", err)
			return
		}
		defer func() { _ = c.Close() }()
		var offset int64
		for time.Now().Before(deadline) {
			fResp, err := c.Call(ctx, &api.FetchRequest{
				ReplicaID: -1,
				MaxWaitMs: 50,
				MinBytes:  1,
				MaxBytes:  1024 * 1024,
				Topics: []api.FetchTopic{{
					Topic:      topic,
					Partitions: []api.FetchPartition{{Partition: 0, FetchOffset: offset, MaxBytes: 1024 * 1024}},
				}},
			})
			if err != nil {
				t.Errorf("fetch at %d: %v", offset, err)
				return
			}
			part := fResp.(*api.FetchResponse).Topics[0].Partitions[0]
			if part.ErrorCode != api.ErrNone {
				t.Errorf("fetch error at %d: %v", offset, part.ErrorCode)
				return
			}
			for _, raw := range part.Batches {
				bDec, err := batch.Decode(raw)
				if err != nil {
					t.Errorf("batch.Decode at %d: %v", offset, err)
					return
				}
				if bDec.BaseOffset != offset {
					t.Errorf("offset gap: got %d want %d", bDec.BaseOffset, offset)
					return
				}
				offset += int64(len(bDec.Records))
				consumed.Add(int64(len(bDec.Records)))
			}
		}
	}()

	// Wait for soak workers, commit a group offset via Kafka wire, then shut down cleanly.
	wg.Wait()
	totalProduced := produced.Load() + kafkaProduced.Load()
	if totalProduced == 0 {
		stop()
		t.Fatal("soak produced 0 records")
	}

	var committedOffset int64
	if totalProduced > 0 {
		committedOffset = totalProduced
		kc := dialKafka(t, kafkaAddr)
		jg := kc.call(t, api.APIJoinGroup, 1, &api.JoinGroupRequest{
			GroupID:            "soak-group",
			SessionTimeoutMs:   5000,
			RebalanceTimeoutMs: 5000,
			ProtocolType:       "consumer",
			Protocols:          []api.GroupProtocol{{Name: "range", Metadata: []byte("sub")}},
		}).(*api.JoinGroupResponse)
		if jg.ErrorCode != api.ErrNone {
			stop()
			t.Fatalf("JoinGroup: %+v", jg)
		}
		oc := kc.call(t, api.APIOffsetCommit, 2, &api.OffsetCommitRequest{
			GroupID:      "soak-group",
			GenerationID: jg.GenerationID,
			MemberID:     jg.MemberID,
			Topics: []api.OffsetCommitTopic{{
				Topic:      topic,
				Partitions: []api.OffsetCommitPartition{{Partition: 0, Offset: committedOffset, Metadata: "soak-done"}},
			}},
		}).(*api.OffsetCommitResponse)
		if oc.Topics[0].Partitions[0].ErrorCode != api.ErrNone {
			stop()
			t.Fatalf("OffsetCommit: %+v", oc)
		}
	}

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	heapInUseMB := float64(ms.HeapInuse) / (1024 * 1024)

	stop()

	// Check goroutine leak bound after broker shutdown.
	time.Sleep(150 * time.Millisecond)
	afterGoroutines := runtime.NumGoroutine()
	if delta := afterGoroutines - baseGoroutines; delta > 10 {
		t.Fatalf("potential goroutine leak: baseline=%d after=%d delta=%d", baseGoroutines, afterGoroutines, delta)
	}

	// Reopen on the same DataDir and verify all acknowledged records + committed offset survived.
	nativeAddr2, kafkaAddr2, stop2 := startDualListenerBroker(t, dataDir)
	defer stop2()

	var readAfterRestart int64
	for readAfterRestart < totalProduced {
		fResp, err := client.CallAddr(ctx, nativeAddr2, &api.FetchRequest{
			ReplicaID: -1,
			MaxWaitMs: 100,
			MinBytes:  1,
			MaxBytes:  1024 * 1024,
			Topics: []api.FetchTopic{{
				Topic:      topic,
				Partitions: []api.FetchPartition{{Partition: 0, FetchOffset: readAfterRestart, MaxBytes: 1024 * 1024}},
			}},
		})
		if err != nil {
			t.Fatalf("restart fetch at %d: %v", readAfterRestart, err)
		}
		part := fResp.(*api.FetchResponse).Topics[0].Partitions[0]
		if len(part.Batches) == 0 {
			t.Fatalf("restart missing records at %d (want %d)", readAfterRestart, totalProduced)
		}
		for _, raw := range part.Batches {
			bDec, err := batch.Decode(raw)
			if err != nil {
				t.Fatalf("restart batch.Decode at %d: %v", readAfterRestart, err)
			}
			if bDec.BaseOffset != readAfterRestart {
				t.Fatalf("restart offset mismatch: got %d want %d", bDec.BaseOffset, readAfterRestart)
			}
			for _, rec := range bDec.Records {
				if !bytes.HasPrefix(rec.Value, []byte("native-")) && !bytes.HasPrefix(rec.Value, []byte("kafka-")) {
					t.Fatalf("restart unexpected payload: %q", rec.Value)
				}
			}
			readAfterRestart += int64(len(bDec.Records))
		}
	}

	kc2 := dialKafka(t, kafkaAddr2)
	of := kc2.call(t, api.APIOffsetFetch, 2, &api.OffsetFetchRequest{
		GroupID: "soak-group",
		Topics:  []api.OffsetFetchTopic{{Topic: topic, Partitions: []int32{0}}},
	}).(*api.OffsetFetchResponse)
	if of.ErrorCode != api.ErrNone || of.Topics[0].Partitions[0].Offset != committedOffset {
		t.Fatalf("restart OffsetFetch mismatch: got %+v want %d", of, committedOffset)
	}

	t.Logf("soak=%v produced=%d (native=%d kafka=%d) consumed_live=%d verified_after_restart=%d heap_inuse=%.2fMiB goroutines=%d->%d",
		dur, totalProduced, produced.Load(), kafkaProduced.Load(), consumed.Load(), readAfterRestart, heapInUseMB, baseGoroutines, afterGoroutines)
}
