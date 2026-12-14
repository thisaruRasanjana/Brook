package native_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/wire/native"
)

func sampleRawBatch(t testing.TB, baseOff int64, msg string) []byte {
	t.Helper()
	raw, err := batch.Encode(&batch.Batch{
		BaseOffset:    baseOff,
		BaseTimestamp: 1700000000000,
		MaxTimestamp:  1700000000000,
		ProducerID:    -1,
		ProducerEpoch: -1,
		BaseSequence:  -1,
		Records: []batch.Record{
			{OffsetDelta: 0, Key: []byte("k"), Value: []byte(msg)},
		},
	})
	if err != nil {
		t.Fatalf("batch.Encode failed: %v", err)
	}
	return raw
}

func TestRequestRoundTripAllAPIs(t *testing.T) {
	raw := sampleRawBatch(t, 0, "hello")
	cases := []struct {
		name string
		hdr  api.RequestHeader
		req  api.Request
	}{
		{
			name: "ApiVersions",
			hdr:  api.RequestHeader{APIKey: api.APIApiVersions, APIVersion: 0, CorrelationID: 1, ClientID: "cli"},
			req:  &api.ApiVersionsRequest{},
		},
		{
			name: "CreateTopics",
			hdr:  api.RequestHeader{APIKey: api.APICreateTopics, APIVersion: 0, CorrelationID: 2, ClientID: ""},
			req: &api.CreateTopicsRequest{
				Topics: []api.CreateTopicSpec{{Name: "events", NumPartitions: 3, ReplicationFactor: 1}},
			},
		},
		{
			name: "Metadata",
			hdr:  api.RequestHeader{APIKey: api.APIMetadata, APIVersion: 0, CorrelationID: 3, ClientID: "test"},
			req:  &api.MetadataRequest{Topics: []string{"events", "logs"}},
		},
		{
			name: "Produce",
			hdr:  api.RequestHeader{APIKey: api.APIProduce, APIVersion: 0, CorrelationID: 4, ClientID: "prod"},
			req: &api.ProduceRequest{
				Acks:      1,
				TimeoutMs: 5000,
				Topics: []api.ProduceTopic{
					{Topic: "events", Partitions: []api.ProducePartition{{Partition: 0, Batch: raw}}},
				},
			},
		},
		{
			name: "Fetch",
			hdr:  api.RequestHeader{APIKey: api.APIFetch, APIVersion: 0, CorrelationID: 5, ClientID: "cons"},
			req: &api.FetchRequest{
				MaxWaitMs: 500,
				MinBytes:  1,
				MaxBytes:  1024 * 1024,
				Topics: []api.FetchTopic{
					{Topic: "events", Partitions: []api.FetchPartition{{Partition: 0, FetchOffset: 10, MaxBytes: 65536}}},
				},
			},
		},
		{
			name: "ListOffsets",
			hdr:  api.RequestHeader{APIKey: api.APIListOffsets, APIVersion: 0, CorrelationID: 6, ClientID: "cons"},
			req: &api.ListOffsetsRequest{
				Topics: []api.ListOffsetsTopic{
					{Topic: "events", Partitions: []api.ListOffsetsPartition{{Partition: 0, Timestamp: api.OffsetLatest}}},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			frame, err := native.EncodeRequest(tc.hdr, tc.req)
			if err != nil {
				t.Fatalf("EncodeRequest failed: %v", err)
			}
			var wire bytes.Buffer
			if err := native.WriteFrame(&wire, frame); err != nil {
				t.Fatalf("WriteFrame failed: %v", err)
			}
			readBack, err := native.ReadFrame(&wire, native.DefaultMaxFrameSize)
			if err != nil {
				t.Fatalf("ReadFrame failed: %v", err)
			}
			gotHdr, gotReq, err := native.DecodeRequest(readBack)
			if err != nil {
				t.Fatalf("DecodeRequest failed: %v", err)
			}
			if gotHdr != tc.hdr {
				t.Fatalf("header mismatch: got %+v, want %+v", gotHdr, tc.hdr)
			}
			if !reflect.DeepEqual(gotReq, tc.req) {
				t.Fatalf("request mismatch:\n got: %+v\nwant: %+v", gotReq, tc.req)
			}
		})
	}
}

func TestResponseRoundTripAllAPIs(t *testing.T) {
	b1 := sampleRawBatch(t, 0, "m1")
	b2 := sampleRawBatch(t, 1, "m2")

	// Also test FetchResponse backed by a FileRange on disk.
	segPath := filepath.Join(t.TempDir(), "00000000000000000000.log")
	combined := append(append([]byte(nil), b1...), b2...)
	prefix := []byte("prefix-junk")
	if err := os.WriteFile(segPath, append(append([]byte(nil), prefix...), combined...), 0o644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	cases := []struct {
		name   string
		corrID int32
		resp   api.Response
		want   api.Response
	}{
		{
			name:   "ApiVersions",
			corrID: 11,
			resp: &api.ApiVersionsResponse{
				ErrorCode: api.ErrNone,
				APIs:      []api.APIVersionRange{{APIKey: api.APIProduce, MinVersion: 0, MaxVersion: 0}},
			},
		},
		{
			name:   "CreateTopics",
			corrID: 12,
			resp: &api.CreateTopicsResponse{
				Topics: []api.CreateTopicResult{{Name: "events", ErrorCode: api.ErrNone}},
			},
		},
		{
			name:   "Metadata",
			corrID: 13,
			resp: &api.MetadataResponse{
				Brokers: []api.BrokerMetadata{{NodeID: 1, Host: "127.0.0.1", Port: 9092}},
				Topics: []api.TopicMetadata{
					{
						Name:      "events",
						ErrorCode: api.ErrNone,
						Partitions: []api.PartitionMetadata{
							{ID: 0, ErrorCode: api.ErrNone, LeaderID: 1, Replicas: []int32{1}, ISR: []int32{1}},
						},
					},
				},
			},
		},
		{
			name:   "Produce",
			corrID: 14,
			resp: &api.ProduceResponse{
				Topics: []api.ProduceTopicResult{
					{Topic: "events", Partitions: []api.ProducePartitionResult{{Partition: 0, ErrorCode: api.ErrNone, BaseOffset: 42}}},
				},
			},
		},
		{
			name:   "FetchBatches",
			corrID: 15,
			resp: &api.FetchResponse{
				Topics: []api.FetchTopicResult{
					{
						Topic: "events",
						Partitions: []api.FetchPartitionResult{
							{Partition: 0, ErrorCode: api.ErrNone, HighWatermark: 2, LogStartOffset: 0, Batches: [][]byte{b1, b2}},
						},
					},
				},
			},
		},
		{
			name:   "FetchFileRange",
			corrID: 16,
			resp: &api.FetchResponse{
				Topics: []api.FetchTopicResult{
					{
						Topic: "events",
						Partitions: []api.FetchPartitionResult{
							{
								Partition:      0,
								ErrorCode:      api.ErrNone,
								HighWatermark:  2,
								LogStartOffset: 0,
								FileRange:      &api.FileRange{Path: segPath, Offset: int64(len(prefix)), Length: int64(len(combined))},
							},
						},
					},
				},
			},
			want: &api.FetchResponse{
				Topics: []api.FetchTopicResult{
					{
						Topic: "events",
						Partitions: []api.FetchPartitionResult{
							{Partition: 0, ErrorCode: api.ErrNone, HighWatermark: 2, LogStartOffset: 0, Batches: [][]byte{b1, b2}},
						},
					},
				},
			},
		},
		{
			name:   "ListOffsets",
			corrID: 17,
			resp: &api.ListOffsetsResponse{
				Topics: []api.ListOffsetsTopicResult{
					{Topic: "events", Partitions: []api.ListOffsetsPartitionResult{{Partition: 0, ErrorCode: api.ErrNone, Timestamp: -1, Offset: 100}}},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var wire bytes.Buffer
			if err := native.WriteResponse(&wire, tc.corrID, tc.resp); err != nil {
				t.Fatalf("WriteResponse failed: %v", err)
			}
			frame, err := native.ReadFrame(&wire, native.DefaultMaxFrameSize)
			if err != nil {
				t.Fatalf("ReadFrame failed: %v", err)
			}
			gotCorr, gotResp, err := native.DecodeResponse(tc.resp.APIKey(), frame)
			if err != nil {
				t.Fatalf("DecodeResponse failed: %v", err)
			}
			if gotCorr != tc.corrID {
				t.Fatalf("correlationID mismatch: got %d, want %d", gotCorr, tc.corrID)
			}
			want := tc.want
			if want == nil {
				want = tc.resp
			}
			if !reflect.DeepEqual(gotResp, want) {
				t.Fatalf("response mismatch:\n got: %+v\nwant: %+v", gotResp, want)
			}
		})
	}
}

func TestReadFrameRejectsMalformedAndOversized(t *testing.T) {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], 1024)
	if _, err := native.ReadFrame(bytes.NewReader(buf[:]), 512); !errors.Is(err, native.ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}

	binary.BigEndian.PutUint32(buf[:], 0)
	if _, err := native.ReadFrame(bytes.NewReader(buf[:]), 512); !errors.Is(err, native.ErrInvalidFrame) {
		t.Fatalf("expected ErrInvalidFrame for size 0, got %v", err)
	}
}

func FuzzDecodeRequest(f *testing.F) {
	reqFrame, err := native.EncodeRequest(
		api.RequestHeader{APIKey: api.APIProduce, APIVersion: 0, CorrelationID: 7, ClientID: "fuzz"},
		&api.ProduceRequest{
			Acks:      1,
			TimeoutMs: 1000,
			Topics:    []api.ProduceTopic{{Topic: "t", Partitions: []api.ProducePartition{{Partition: 0, Batch: []byte{1, 2, 3}}}}},
		},
	)
	if err == nil {
		f.Add(reqFrame)
	}
	f.Add([]byte{})
	f.Add([]byte{0, 18, 0, 0, 0, 0, 0, 1, 255, 255})

	f.Fuzz(func(t *testing.T, data []byte) {
		hdr, req, err := native.DecodeRequest(data)
		if err == nil {
			reencoded, err := native.EncodeRequest(hdr, req)
			if err != nil {
				t.Fatalf("re-encode failed after valid decode: %v", err)
			}
			_, _, err = native.DecodeRequest(reencoded)
			if err != nil {
				t.Fatalf("re-decode failed: %v", err)
			}
		}
	})
}
