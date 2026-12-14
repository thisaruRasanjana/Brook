package test

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/broker"
	"github.com/brook/internal/server"
	"github.com/brook/pkg/client"
)

type testBrokerInstance struct {
	broker *broker.Broker
	server *server.Server
	addr   string
	cancel context.CancelFunc
	errCh  chan error
}

func startTestBroker(t *testing.T, dataDir string) *testBrokerInstance {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	addr := ln.Addr().String()

	bCfg := broker.DefaultConfig()
	bCfg.DataDir = dataDir
	bCfg.ListenAddr = addr

	b, err := broker.Open(bCfg)
	if err != nil {
		_ = ln.Close()
		t.Fatalf("broker.Open failed: %v", err)
	}

	sCfg := server.DefaultConfig()
	sCfg.ListenAddr = addr
	sCfg.MaxFrameSize = 1024 * 1024
	srv := server.New(sCfg, b, slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()

	return &testBrokerInstance{
		broker: b,
		server: srv,
		addr:   addr,
		cancel: cancel,
		errCh:  errCh,
	}
}

func (tb *testBrokerInstance) stop(t *testing.T) {
	t.Helper()
	tb.cancel()
	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := tb.server.Shutdown(shutCtx); err != nil {
		t.Fatalf("server.Shutdown failed: %v", err)
	}
	if err := <-tb.errCh; err != nil {
		t.Fatalf("server.Serve error: %v", err)
	}
	if err := tb.broker.Close(); err != nil {
		t.Fatalf("broker.Close failed: %v", err)
	}
}

func TestPhase2EndToEndOrderingRestartLongPollAndMalformedFrames(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// --- Phase A: Start broker, create 3-partition topic, produce & consume in order ---
	inst := startTestBroker(t, dataDir)
	c1, err := client.Dial(ctx, inst.addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}

	apis, err := c1.ApiVersions(ctx)
	if err != nil || len(apis) < 6 {
		t.Fatalf("ApiVersions failed: apis=%+v err=%v", apis, err)
	}

	if err := c1.CreateTopic(ctx, "events", 3); err != nil {
		t.Fatalf("CreateTopic failed: %v", err)
	}

	meta, err := c1.Metadata(ctx, "events")
	if err != nil {
		t.Fatalf("Metadata failed: %v", err)
	}
	if len(meta.Topics) != 1 || len(meta.Topics[0].Partitions) != 3 {
		t.Fatalf("expected 3 partitions for events, got %+v", meta.Topics)
	}

	prod := client.NewProducer(c1, "events", 1)
	const msgsPerPart = 10
	for p := int32(0); p < 3; p++ {
		for i := 0; i < msgsPerPart; i++ {
			off, err := prod.Send(ctx, p, client.Record{
				Key:   []byte(fmt.Sprintf("k-%d-%d", p, i)),
				Value: []byte(fmt.Sprintf("v-%d-%d", p, i)),
			})
			if err != nil {
				t.Fatalf("Send p=%d i=%d failed: %v", p, i, err)
			}
			if off != int64(i) {
				t.Fatalf("p=%d i=%d expected offset %d, got %d", p, i, i, off)
			}
		}
	}

	for p := int32(0); p < 3; p++ {
		cons := client.NewConsumer(c1, "events", p, 0)
		recs, err := cons.Poll(ctx, 0)
		if err != nil {
			t.Fatalf("Poll p=%d failed: %v", p, err)
		}
		if len(recs) != msgsPerPart {
			t.Fatalf("p=%d expected %d records, got %d", p, msgsPerPart, len(recs))
		}
		for i, rec := range recs {
			want := fmt.Sprintf("v-%d-%d", p, i)
			if rec.Offset != int64(i) || string(rec.Value) != want {
				t.Fatalf("p=%d rec %d mismatch: got off=%d val=%q, want off=%d val=%q",
					p, i, rec.Offset, string(rec.Value), i, want)
			}
		}
	}
	_ = c1.Close()

	// --- Phase B: Restart broker on same dataDir and verify offsets & records survive ---
	inst.stop(t)
	inst = startTestBroker(t, dataDir)
	defer inst.stop(t)

	c2, err := client.Dial(ctx, inst.addr)
	if err != nil {
		t.Fatalf("Dial after restart failed: %v", err)
	}
	defer c2.Close()

	latest0, err := c2.ListOffsets(ctx, "events", 0, client.OffsetLatest)
	if err != nil || latest0 != msgsPerPart {
		t.Fatalf("expected latest offset %d after restart, got %d (err=%v)", msgsPerPart, latest0, err)
	}

	// Verify previously persisted records still fetch cleanly.
	fetched, err := c2.Fetch(ctx, "events", 0, 0, 1024*1024, 1, 0)
	if err != nil || len(fetched.Records) != msgsPerPart {
		t.Fatalf("expected %d persisted records after restart, got %d (err=%v)", msgsPerPart, len(fetched.Records), err)
	}

	// --- Phase C: Long-poll Fetch wakes immediately on new Produce & times out cleanly ---
	cLongPoll, err := client.Dial(ctx, inst.addr)
	if err != nil {
		t.Fatalf("Dial cLongPoll failed: %v", err)
	}
	defer cLongPoll.Close()

	type pollRes struct {
		res *client.FetchResult
		err error
	}
	wakeCh := make(chan pollRes, 1)
	go func() {
		res, err := cLongPoll.Fetch(ctx, "events", 0, latest0, 65536, 1, 2*time.Second)
		wakeCh <- pollRes{res: res, err: err}
	}()

	time.Sleep(50 * time.Millisecond)
	wakeStart := time.Now()
	newOff, err := c2.Produce(ctx, "events", 0, 1, client.Record{Value: []byte("after-restart")})
	if err != nil || newOff != latest0 {
		t.Fatalf("post-restart Produce got off=%d err=%v (want %d)", newOff, err, latest0)
	}

	woke := <-wakeCh
	if woke.err != nil {
		t.Fatalf("long-poll Fetch error: %v", woke.err)
	}
	if time.Since(wakeStart) > 500*time.Millisecond {
		t.Fatalf("long-poll took too long to wake: %v", time.Since(wakeStart))
	}
	if len(woke.res.Records) != 1 || string(woke.res.Records[0].Value) != "after-restart" || woke.res.Records[0].Offset != latest0 {
		t.Fatalf("unexpected long-poll records: %+v", woke.res.Records)
	}

	// Timeout expiry when no data arrives.
	timeoutStart := time.Now()
	emptyRes, err := cLongPoll.Fetch(ctx, "events", 0, woke.res.NextOffset, 65536, 1, 80*time.Millisecond)
	if err != nil {
		t.Fatalf("long-poll timeout returned error: %v", err)
	}
	if len(emptyRes.Records) != 0 || time.Since(timeoutStart) < 60*time.Millisecond {
		t.Fatalf("expected empty result after ~80ms, got %d records in %v", len(emptyRes.Records), time.Since(timeoutStart))
	}

	// --- Phase D: Malformed frames never crash or wedge the server ---
	malformedPayloads := [][]byte{
		{0x7f, 0xff, 0xff, 0xff},                                           // oversized frame
		{0x00, 0x00, 0x00, 0x00},                                           // zero frame size
		{0x00, 0x00, 0x00, 0x04, 0x01, 0x02},                               // truncated frame
		{0x00, 0x00, 0x00, 0x0a, 0x00, 0x63, 0x00, 0x00, 0, 0, 0, 1, 0, 0}, // unknown API key 99
	}
	for i, payload := range malformedPayloads {
		rawConn, err := net.DialTimeout("tcp", inst.addr, time.Second)
		if err != nil {
			t.Fatalf("raw dial %d failed: %v", i, err)
		}
		_, _ = rawConn.Write(payload)
		_ = rawConn.Close()
	}

	// Also test oversized declared length with valid prefix header.
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 2*1024*1024)
	if rawConn, err := net.DialTimeout("tcp", inst.addr, time.Second); err == nil {
		_, _ = rawConn.Write(hdr[:])
		_ = rawConn.Close()
	}

	// Valid client must still work cleanly afterward.
	if _, err := c2.Metadata(ctx, "events"); err != nil {
		t.Fatalf("Metadata after malformed frames failed: %v", err)
	}
	_ = api.ErrNone
}
