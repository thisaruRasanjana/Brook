package kafka

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/brook/internal/api"
)

func TestRoundTripAllAPIs(t *testing.T) {
	cases := []struct {
		name string
		hdr  api.RequestHeader
		req  api.Request
		resp api.Response
	}{
		{
			name: "Produce_v3",
			hdr:  api.RequestHeader{APIKey: api.APIProduce, APIVersion: 3, CorrelationID: 1, ClientID: "test-client"},
			req: &api.ProduceRequest{
				Acks:      1,
				TimeoutMs: 5000,
				Topics: []api.ProduceTopic{{
					Topic: "orders",
					Partitions: []api.ProducePartition{{
						Partition: 0,
						Batch:     []byte("raw-record-batch-v2-bytes"),
					}},
				}},
			},
			resp: &api.ProduceResponse{
				Topics: []api.ProduceTopicResult{{
					Topic: "orders",
					Partitions: []api.ProducePartitionResult{{
						Partition:  0,
						ErrorCode:  api.ErrNone,
						BaseOffset: 42,
					}},
				}},
			},
		},
		{
			name: "Fetch_v4",
			hdr:  api.RequestHeader{APIKey: api.APIFetch, APIVersion: 4, CorrelationID: 2, ClientID: "consumer"},
			req: &api.FetchRequest{
				ReplicaID: -1,
				MaxWaitMs: 250,
				MinBytes:  1,
				MaxBytes:  1024 * 1024,
				Topics: []api.FetchTopic{{
					Topic: "orders",
					Partitions: []api.FetchPartition{{
						Partition:   0,
						FetchOffset: 10,
						MaxBytes:    65536,
					}},
				}},
			},
			resp: &api.FetchResponse{
				Topics: []api.FetchTopicResult{{
					Topic: "orders",
					Partitions: []api.FetchPartitionResult{{
						Partition:     0,
						ErrorCode:     api.ErrNone,
						HighWatermark: 50,
						Batches:       [][]byte{[]byte("batch-payload")},
					}},
				}},
			},
		},
		{
			name: "ListOffsets_v1",
			hdr:  api.RequestHeader{APIKey: api.APIListOffsets, APIVersion: 1, CorrelationID: 3, ClientID: "c"},
			req: &api.ListOffsetsRequest{
				Topics: []api.ListOffsetsTopic{{
					Topic:      "orders",
					Partitions: []api.ListOffsetsPartition{{Partition: 0, Timestamp: api.OffsetLatest}},
				}},
			},
			resp: &api.ListOffsetsResponse{
				Topics: []api.ListOffsetsTopicResult{{
					Topic: "orders",
					Partitions: []api.ListOffsetsPartitionResult{{
						Partition: 0,
						ErrorCode: api.ErrNone,
						Timestamp: -1,
						Offset:    99,
					}},
				}},
			},
		},
		{
			name: "Metadata_v1",
			hdr:  api.RequestHeader{APIKey: api.APIMetadata, APIVersion: 1, CorrelationID: 4, ClientID: "c"},
			req:  &api.MetadataRequest{Topics: []string{"orders"}},
			resp: &api.MetadataResponse{
				Brokers: []api.BrokerMetadata{{NodeID: 1, Host: "127.0.0.1", Port: 9095}},
				Topics: []api.TopicMetadata{{
					Name:      "orders",
					ErrorCode: api.ErrNone,
					Partitions: []api.PartitionMetadata{{
						ID:        0,
						ErrorCode: api.ErrNone,
						LeaderID:  1,
						Replicas:  []int32{1},
						ISR:       []int32{1},
					}},
				}},
			},
		},
		{
			name: "Metadata_v2",
			hdr:  api.RequestHeader{APIKey: api.APIMetadata, APIVersion: 2, CorrelationID: 5, ClientID: ""},
			req:  &api.MetadataRequest{},
			resp: &api.MetadataResponse{
				Brokers: []api.BrokerMetadata{{NodeID: 1, Host: "localhost", Port: 9095}},
				Topics:  []api.TopicMetadata{},
			},
		},
		{
			name: "OffsetCommit_v2",
			hdr:  api.RequestHeader{APIKey: api.APIOffsetCommit, APIVersion: 2, CorrelationID: 6, ClientID: "g"},
			req: &api.OffsetCommitRequest{
				GroupID:      "cg-1",
				GenerationID: 3,
				MemberID:     "m-1",
				Topics: []api.OffsetCommitTopic{{
					Topic:      "orders",
					Partitions: []api.OffsetCommitPartition{{Partition: 0, Offset: 12, Metadata: "ok"}},
				}},
			},
			resp: &api.OffsetCommitResponse{
				Topics: []api.OffsetCommitTopicResult{{
					Topic:      "orders",
					Partitions: []api.OffsetCommitPartitionResult{{Partition: 0, ErrorCode: api.ErrNone}},
				}},
			},
		},
		{
			name: "OffsetFetch_v1",
			hdr:  api.RequestHeader{APIKey: api.APIOffsetFetch, APIVersion: 1, CorrelationID: 7, ClientID: "g"},
			req: &api.OffsetFetchRequest{
				GroupID: "cg-1",
				Topics:  []api.OffsetFetchTopic{{Topic: "orders", Partitions: []int32{0, 1}}},
			},
			resp: &api.OffsetFetchResponse{
				Topics: []api.OffsetFetchTopicResult{{
					Topic: "orders",
					Partitions: []api.OffsetFetchPartitionResult{
						{Partition: 0, Offset: 12, Metadata: "ok", ErrorCode: api.ErrNone},
						{Partition: 1, Offset: -1, Metadata: "", ErrorCode: api.ErrNone},
					},
				}},
			},
		},
		{
			name: "OffsetFetch_v2",
			hdr:  api.RequestHeader{APIKey: api.APIOffsetFetch, APIVersion: 2, CorrelationID: 8, ClientID: "g"},
			req:  &api.OffsetFetchRequest{GroupID: "cg-1"},
			resp: &api.OffsetFetchResponse{
				ErrorCode: api.ErrNone,
				Topics:    []api.OffsetFetchTopicResult{},
			},
		},
		{
			name: "FindCoordinator_v0",
			hdr:  api.RequestHeader{APIKey: api.APIFindCoordinator, APIVersion: 0, CorrelationID: 9, ClientID: "g"},
			req:  &api.FindCoordinatorRequest{Key: "cg-1"},
			resp: &api.FindCoordinatorResponse{ErrorCode: api.ErrNone, NodeID: 1, Host: "127.0.0.1", Port: 9095},
		},
		{
			name: "FindCoordinator_v1",
			hdr:  api.RequestHeader{APIKey: api.APIFindCoordinator, APIVersion: 1, CorrelationID: 10, ClientID: "g"},
			req:  &api.FindCoordinatorRequest{Key: "cg-1"},
			resp: &api.FindCoordinatorResponse{ErrorCode: api.ErrNone, NodeID: 2, Host: "127.0.0.1", Port: 9096},
		},
		{
			name: "JoinGroup_v1",
			hdr:  api.RequestHeader{APIKey: api.APIJoinGroup, APIVersion: 1, CorrelationID: 11, ClientID: "g"},
			req: &api.JoinGroupRequest{
				GroupID:            "cg-1",
				SessionTimeoutMs:   10000,
				RebalanceTimeoutMs: 15000,
				MemberID:           "m-1",
				ProtocolType:       "consumer",
				Protocols:          []api.GroupProtocol{{Name: "range", Metadata: []byte{1, 2, 3}}},
			},
			resp: &api.JoinGroupResponse{
				ErrorCode:    api.ErrNone,
				GenerationID: 1,
				ProtocolName: "range",
				LeaderID:     "m-1",
				MemberID:     "m-1",
				Members:      []api.JoinedMember{{MemberID: "m-1", Metadata: []byte{1, 2, 3}}},
			},
		},
		{
			name: "Heartbeat_v0",
			hdr:  api.RequestHeader{APIKey: api.APIHeartbeat, APIVersion: 0, CorrelationID: 12, ClientID: "g"},
			req:  &api.HeartbeatRequest{GroupID: "cg-1", GenerationID: 1, MemberID: "m-1"},
			resp: &api.HeartbeatResponse{ErrorCode: api.ErrNone},
		},
		{
			name: "LeaveGroup_v0",
			hdr:  api.RequestHeader{APIKey: api.APILeaveGroup, APIVersion: 0, CorrelationID: 13, ClientID: "g"},
			req:  &api.LeaveGroupRequest{GroupID: "cg-1", MemberID: "m-1"},
			resp: &api.LeaveGroupResponse{ErrorCode: api.ErrNone},
		},
		{
			name: "SyncGroup_v0",
			hdr:  api.RequestHeader{APIKey: api.APISyncGroup, APIVersion: 0, CorrelationID: 14, ClientID: "g"},
			req: &api.SyncGroupRequest{
				GroupID:      "cg-1",
				GenerationID: 1,
				MemberID:     "m-1",
				Assignments:  []api.GroupAssignment{{MemberID: "m-1", Assignment: []byte{9, 8, 7}}},
			},
			resp: &api.SyncGroupResponse{ErrorCode: api.ErrNone, Assignment: []byte{9, 8, 7}},
		},
		{
			name: "ApiVersions_v0",
			hdr:  api.RequestHeader{APIKey: api.APIApiVersions, APIVersion: 0, CorrelationID: 15, ClientID: "c"},
			req:  &api.ApiVersionsRequest{},
			resp: &api.ApiVersionsResponse{ErrorCode: api.ErrNone, APIs: SupportedAPIVersions()},
		},
		{
			name: "ApiVersions_v2",
			hdr:  api.RequestHeader{APIKey: api.APIApiVersions, APIVersion: 2, CorrelationID: 16, ClientID: "c"},
			req:  &api.ApiVersionsRequest{},
			resp: &api.ApiVersionsResponse{ErrorCode: api.ErrNone, APIs: SupportedAPIVersions()},
		},
		{
			name: "CreateTopics_v0",
			hdr:  api.RequestHeader{APIKey: api.APICreateTopics, APIVersion: 0, CorrelationID: 17, ClientID: "admin"},
			req: &api.CreateTopicsRequest{
				Topics: []api.CreateTopicSpec{{Name: "events", NumPartitions: 3, ReplicationFactor: 1}},
			},
			resp: &api.CreateTopicsResponse{
				Topics: []api.CreateTopicResult{{Name: "events", ErrorCode: api.ErrNone}},
			},
		},
		{
			name: "InitProducerId_v0",
			hdr:  api.RequestHeader{APIKey: api.APIInitProducerId, APIVersion: 0, CorrelationID: 18, ClientID: "p"},
			req:  &api.InitProducerIdRequest{TransactionalID: "txn-1", TransactionTimeoutMs: 60000},
			resp: &api.InitProducerIdResponse{ErrorCode: api.ErrNone, ProducerID: 7, ProducerEpoch: 0},
		},
	}

	codec := NewCodec()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reqBytes, err := EncodeRequest(tc.hdr, tc.req)
			if err != nil {
				t.Fatalf("EncodeRequest: %v", err)
			}
			gotHdr, gotReq, err := codec.DecodeRequest(reqBytes)
			if err != nil {
				t.Fatalf("DecodeRequest: %v", err)
			}
			if gotHdr != tc.hdr {
				t.Fatalf("header mismatch: got %+v want %+v", gotHdr, tc.hdr)
			}
			if !reflect.DeepEqual(gotReq, tc.req) {
				t.Fatalf("request mismatch:\ngot:  %#v\nwant: %#v", gotReq, tc.req)
			}

			var buf bytes.Buffer
			if err := codec.WriteResponse(&buf, tc.hdr, tc.req, tc.resp); err != nil {
				t.Fatalf("WriteResponse: %v", err)
			}
			frame, err := ReadFrame(&buf, DefaultMaxFrameSize)
			if err != nil {
				t.Fatalf("ReadFrame: %v", err)
			}
			gotCorr, gotResp, err := DecodeResponse(frame, tc.hdr.APIKey, tc.hdr.APIVersion)
			if err != nil {
				t.Fatalf("DecodeResponse: %v", err)
			}
			if gotCorr != tc.hdr.CorrelationID {
				t.Fatalf("corrID mismatch: got %d want %d", gotCorr, tc.hdr.CorrelationID)
			}
			if !reflect.DeepEqual(gotResp, tc.resp) {
				t.Fatalf("response mismatch:\ngot:  %#v\nwant: %#v", gotResp, tc.resp)
			}
		})
	}
}

func TestProduceAcksZeroSuppressesResponse(t *testing.T) {
	codec := NewCodec()
	hdr := api.RequestHeader{APIKey: api.APIProduce, APIVersion: 3, CorrelationID: 99, ClientID: "fire-and-forget"}
	req := &api.ProduceRequest{Acks: 0}
	resp := &api.ProduceResponse{}

	var buf bytes.Buffer
	if err := codec.WriteResponse(&buf, hdr, req, resp); err != nil {
		t.Fatalf("WriteResponse: %v", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("expected 0 bytes for acks=0 Produce, got %d", buf.Len())
	}
}

func TestFetchResponseStreamsFileRange(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "00000000000000000000.log")
	content := []byte("HEADER-SKIPPED--STREAMED-RECORD-BATCH-BYTES--TAIL")
	if err := os.WriteFile(segPath, content, 0o600); err != nil {
		t.Fatal(err)
	}

	const offset = int64(16)
	const length = int64(27)
	want := content[offset : offset+length]

	resp := &api.FetchResponse{
		Topics: []api.FetchTopicResult{{
			Topic: "stream",
			Partitions: []api.FetchPartitionResult{{
				Partition:     0,
				ErrorCode:     api.ErrNone,
				HighWatermark: 5,
				FileRange:     &api.FileRange{Path: segPath, Offset: offset, Length: length},
			}},
		}},
	}

	var buf bytes.Buffer
	if err := WriteResponse(&buf, 4, 77, resp); err != nil {
		t.Fatalf("WriteResponse: %v", err)
	}
	frame, err := ReadFrame(&buf, DefaultMaxFrameSize)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	corrID, decoded, err := DecodeResponse(frame, api.APIFetch, 4)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	if corrID != 77 {
		t.Fatalf("corrID = %d, want 77", corrID)
	}
	got := decoded.(*api.FetchResponse).Topics[0].Partitions[0].Batches[0]
	if !bytes.Equal(got, want) {
		t.Fatalf("streamed bytes mismatch: got %q want %q", got, want)
	}
}

func TestMalformedInputs(t *testing.T) {
	t.Run("truncated header", func(t *testing.T) {
		_, _, err := DecodeRequest([]byte{0, 1, 0})
		if !errors.Is(err, ErrTruncated) {
			t.Fatalf("got %v, want ErrTruncated", err)
		}
	})

	t.Run("unsupported API", func(t *testing.T) {
		var buf bytes.Buffer
		binary.Write(&buf, binary.BigEndian, int16(99)) // unknown key
		binary.Write(&buf, binary.BigEndian, int16(0))
		binary.Write(&buf, binary.BigEndian, int32(1))
		binary.Write(&buf, binary.BigEndian, int16(-1)) // null client_id
		_, _, err := DecodeRequest(buf.Bytes())
		if !errors.Is(err, ErrUnsupportedAPI) {
			t.Fatalf("got %v, want ErrUnsupportedAPI", err)
		}
	})

	t.Run("unsupported version", func(t *testing.T) {
		var buf bytes.Buffer
		binary.Write(&buf, binary.BigEndian, int16(api.APIProduce))
		binary.Write(&buf, binary.BigEndian, int16(9)) // unsupported v9
		binary.Write(&buf, binary.BigEndian, int32(1))
		binary.Write(&buf, binary.BigEndian, int16(-1))
		_, _, err := DecodeRequest(buf.Bytes())
		if !errors.Is(err, ErrUnsupportedVersion) {
			t.Fatalf("got %v, want ErrUnsupportedVersion", err)
		}
	})

	t.Run("oversized array count", func(t *testing.T) {
		var buf bytes.Buffer
		binary.Write(&buf, binary.BigEndian, int16(api.APIMetadata))
		binary.Write(&buf, binary.BigEndian, int16(1))
		binary.Write(&buf, binary.BigEndian, int32(1))
		binary.Write(&buf, binary.BigEndian, int16(-1))
		binary.Write(&buf, binary.BigEndian, int32(0x7FFFFFFF)) // huge array count
		_, _, err := DecodeRequest(buf.Bytes())
		if !errors.Is(err, ErrInvalidLength) {
			t.Fatalf("got %v, want ErrInvalidLength", err)
		}
	})

	t.Run("negative string length", func(t *testing.T) {
		var buf bytes.Buffer
		binary.Write(&buf, binary.BigEndian, int16(api.APIFindCoordinator))
		binary.Write(&buf, binary.BigEndian, int16(0))
		binary.Write(&buf, binary.BigEndian, int32(1))
		binary.Write(&buf, binary.BigEndian, int16(-1))
		binary.Write(&buf, binary.BigEndian, int16(-5)) // invalid length
		_, _, err := DecodeRequest(buf.Bytes())
		if !errors.Is(err, ErrInvalidLength) {
			t.Fatalf("got %v, want ErrInvalidLength", err)
		}
	})
}

func FuzzDecodeKafkaRequest(f *testing.F) {
	hdr := api.RequestHeader{APIKey: api.APIProduce, APIVersion: 3, CorrelationID: 1, ClientID: "fz"}
	seed, err := EncodeRequest(hdr, &api.ProduceRequest{Acks: 1, TimeoutMs: 100})
	if err == nil {
		f.Add(seed)
	}
	f.Add([]byte{})
	f.Add([]byte{0, 18, 0, 2, 0, 0, 0, 1, 255, 255})
	f.Add([]byte{0, 3, 0, 1, 0, 0, 0, 1, 255, 255, 0x7f, 0xff, 0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _ = DecodeRequest(data)
	})
}
