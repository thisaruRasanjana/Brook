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
				ReplicaID: -1,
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
		{
			name: "FindCoordinator",
			hdr:  api.RequestHeader{APIKey: api.APIFindCoordinator, APIVersion: 0, CorrelationID: 7, ClientID: "cons"},
			req:  &api.FindCoordinatorRequest{Key: "grp-1"},
		},
		{
			name: "JoinGroup",
			hdr:  api.RequestHeader{APIKey: api.APIJoinGroup, APIVersion: 0, CorrelationID: 8, ClientID: "cons"},
			req: &api.JoinGroupRequest{
				GroupID:            "grp-1",
				SessionTimeoutMs:   6000,
				RebalanceTimeoutMs: 10000,
				MemberID:           "m-1",
				ProtocolType:       "consumer",
				Protocols: []api.GroupProtocol{
					{Name: "range", Metadata: []byte{1, 2, 3}},
					{Name: "roundrobin", Metadata: []byte{4, 5}},
				},
			},
		},
		{
			name: "SyncGroup",
			hdr:  api.RequestHeader{APIKey: api.APISyncGroup, APIVersion: 0, CorrelationID: 9, ClientID: "cons"},
			req: &api.SyncGroupRequest{
				GroupID:      "grp-1",
				GenerationID: 2,
				MemberID:     "m-1",
				Assignments: []api.GroupAssignment{
					{MemberID: "m-1", Assignment: []byte{10, 20}},
				},
			},
		},
		{
			name: "Heartbeat",
			hdr:  api.RequestHeader{APIKey: api.APIHeartbeat, APIVersion: 0, CorrelationID: 10, ClientID: "cons"},
			req:  &api.HeartbeatRequest{GroupID: "grp-1", GenerationID: 2, MemberID: "m-1"},
		},
		{
			name: "LeaveGroup",
			hdr:  api.RequestHeader{APIKey: api.APILeaveGroup, APIVersion: 0, CorrelationID: 11, ClientID: "cons"},
			req:  &api.LeaveGroupRequest{GroupID: "grp-1", MemberID: "m-1"},
		},
		{
			name: "OffsetCommit",
			hdr:  api.RequestHeader{APIKey: api.APIOffsetCommit, APIVersion: 0, CorrelationID: 12, ClientID: "cons"},
			req: &api.OffsetCommitRequest{
				GroupID:      "grp-1",
				GenerationID: 2,
				MemberID:     "m-1",
				Topics: []api.OffsetCommitTopic{
					{Topic: "events", Partitions: []api.OffsetCommitPartition{{Partition: 0, Offset: 42, Metadata: "ok"}}},
				},
			},
		},
		{
			name: "OffsetFetch",
			hdr:  api.RequestHeader{APIKey: api.APIOffsetFetch, APIVersion: 0, CorrelationID: 13, ClientID: "cons"},
			req: &api.OffsetFetchRequest{
				GroupID: "grp-1",
				Topics:  []api.OffsetFetchTopic{{Topic: "events", Partitions: []int32{0, 1}}},
			},
		},
		{
			name: "BrokerRegistration",
			hdr:  api.RequestHeader{APIKey: api.APIBrokerRegistration, APIVersion: 0, CorrelationID: 14, ClientID: "b1"},
			req:  &api.BrokerRegistrationRequest{NodeID: 1, Host: "127.0.0.1", Port: 9092},
		},
		{
			name: "BrokerHeartbeat",
			hdr:  api.RequestHeader{APIKey: api.APIBrokerHeartbeat, APIVersion: 0, CorrelationID: 15, ClientID: "b1"},
			req:  &api.BrokerHeartbeatRequest{NodeID: 1, BrokerEpoch: 42},
		},
		{
			name: "OffsetForLeaderEpoch",
			hdr:  api.RequestHeader{APIKey: api.APIOffsetForLeaderEpoch, APIVersion: 0, CorrelationID: 16, ClientID: "b2"},
			req: &api.OffsetForLeaderEpochRequest{
				Topics: []api.OffsetForLeaderEpochTopic{
					{Topic: "events", Partitions: []api.OffsetForLeaderEpochPartition{{Partition: 0, LeaderEpoch: 2}}},
				},
			},
		},
		{
			name: "AlterPartition",
			hdr:  api.RequestHeader{APIKey: api.APIAlterPartition, APIVersion: 0, CorrelationID: 17, ClientID: "b1"},
			req:  &api.AlterPartitionRequest{Topic: "events", Partition: 0, LeaderEpoch: 2, NewISR: []int32{1, 2}},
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
		{
			name:   "FindCoordinator",
			corrID: 18,
			resp:   &api.FindCoordinatorResponse{ErrorCode: api.ErrNone, NodeID: 1, Host: "127.0.0.1", Port: 9092},
		},
		{
			name:   "JoinGroup",
			corrID: 19,
			resp: &api.JoinGroupResponse{
				ErrorCode:    api.ErrNone,
				GenerationID: 3,
				ProtocolName: "range",
				LeaderID:     "m-1",
				MemberID:     "m-1",
				Members:      []api.JoinedMember{{MemberID: "m-1", Metadata: []byte{1, 2}}},
			},
		},
		{
			name:   "SyncGroup",
			corrID: 20,
			resp:   &api.SyncGroupResponse{ErrorCode: api.ErrNone, Assignment: []byte{9, 8, 7}},
		},
		{
			name:   "Heartbeat",
			corrID: 21,
			resp:   &api.HeartbeatResponse{ErrorCode: api.ErrRebalanceInProgress},
		},
		{
			name:   "LeaveGroup",
			corrID: 22,
			resp:   &api.LeaveGroupResponse{ErrorCode: api.ErrNone},
		},
		{
			name:   "OffsetCommit",
			corrID: 23,
			resp: &api.OffsetCommitResponse{
				Topics: []api.OffsetCommitTopicResult{
					{Topic: "events", Partitions: []api.OffsetCommitPartitionResult{{Partition: 0, ErrorCode: api.ErrNone}}},
				},
			},
		},
		{
			name:   "OffsetFetch",
			corrID: 24,
			resp: &api.OffsetFetchResponse{
				ErrorCode: api.ErrNone,
				Topics: []api.OffsetFetchTopicResult{
					{Topic: "events", Partitions: []api.OffsetFetchPartitionResult{
						{Partition: 0, Offset: 42, Metadata: "ok", ErrorCode: api.ErrNone},
						{Partition: 1, Offset: -1, Metadata: "", ErrorCode: api.ErrNone},
					}},
				},
			},
		},
		{
			name:   "BrokerRegistration",
			corrID: 25,
			resp:   &api.BrokerRegistrationResponse{ErrorCode: api.ErrNone, ControllerID: 2, BrokerEpoch: 11},
		},
		{
			name:   "BrokerHeartbeat",
			corrID: 26,
			resp:   &api.BrokerHeartbeatResponse{ErrorCode: api.ErrNone, ControllerID: 2, Fenced: false},
		},
		{
			name:   "OffsetForLeaderEpoch",
			corrID: 27,
			resp: &api.OffsetForLeaderEpochResponse{
				Topics: []api.OffsetForLeaderEpochTopicResult{
					{Topic: "events", Partitions: []api.OffsetForLeaderEpochPartitionResult{{Partition: 0, ErrorCode: api.ErrNone, LeaderEpoch: 2, EndOffset: 100}}},
				},
			},
		},
		{
			name:   "AlterPartition",
			corrID: 28,
			resp:   &api.AlterPartitionResponse{ErrorCode: api.ErrNone, ControllerID: 1, LeaderEpoch: 2, ISR: []int32{1, 2}},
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
