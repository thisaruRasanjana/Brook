package server_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/server"
	"github.com/brook/internal/wire/native"
)

type stubHandler struct{}

func (stubHandler) Handle(_ context.Context, _ api.RequestHeader, req api.Request) (api.Response, error) {
	switch req.(type) {
	case *api.ApiVersionsRequest:
		return &api.ApiVersionsResponse{
			ErrorCode: api.ErrNone,
			APIs:      []api.APIVersionRange{{APIKey: api.APIApiVersions, MinVersion: 0, MaxVersion: 0}},
		}, nil
	default:
		return &api.MetadataResponse{}, nil
	}
}

func TestServerHandlesMalformedAndValidRequests(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	cfg := server.DefaultConfig()
	cfg.MaxFrameSize = 1024
	srv := server.New(cfg, stubHandler{}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx, ln)
	}()

	addr := ln.Addr().String()

	// 1. Send an oversized frame length prefix -> server closes that connection without crashing.
	badConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial badConn failed: %v", err)
	}
	_, _ = badConn.Write([]byte{0x7f, 0xff, 0xff, 0xff})
	_ = badConn.Close()

	// 2. Send random garbage bytes -> server closes that connection cleanly.
	garbageConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial garbageConn failed: %v", err)
	}
	_, _ = garbageConn.Write([]byte{0, 0, 0, 12, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12})
	_ = garbageConn.Close()

	// 3. Valid client request must still succeed.
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial valid failed: %v", err)
	}
	defer conn.Close()

	reqBytes, err := native.EncodeRequest(
		api.RequestHeader{APIKey: api.APIApiVersions, APIVersion: 0, CorrelationID: 99, ClientID: "srv-test"},
		&api.ApiVersionsRequest{},
	)
	if err != nil {
		t.Fatalf("EncodeRequest failed: %v", err)
	}
	if err := native.WriteFrame(conn, reqBytes); err != nil {
		t.Fatalf("WriteFrame failed: %v", err)
	}
	frame, err := native.ReadFrame(conn, cfg.MaxFrameSize)
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	corrID, resp, err := native.DecodeResponse(api.APIApiVersions, frame)
	if err != nil {
		t.Fatalf("DecodeResponse failed: %v", err)
	}
	if corrID != 99 || resp.(*api.ApiVersionsResponse).ErrorCode != api.ErrNone {
		t.Fatalf("unexpected response corr=%d resp=%+v", corrID, resp)
	}

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	if err := <-serveErr; err != nil {
		t.Fatalf("Serve returned error: %v", err)
	}
}
