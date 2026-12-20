package native

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
)

const minRequestHeaderSize = 10 // api_key(2) + api_version(2) + correlation_id(4) + client_id_len(2)

// SupportedVersion returns true if (key, version) is supported by the native codec.
func SupportedVersion(key api.APIKey, version int16) bool {
	if version != 0 {
		return false
	}
	switch key {
	case api.APIProduce, api.APIFetch, api.APIListOffsets, api.APIMetadata,
		api.APIOffsetCommit, api.APIOffsetFetch, api.APIFindCoordinator,
		api.APIJoinGroup, api.APIHeartbeat, api.APILeaveGroup, api.APISyncGroup,
		api.APIApiVersions, api.APICreateTopics,
		api.APIOffsetForLeaderEpoch, api.APIAlterPartition,
		api.APIBrokerRegistration, api.APIBrokerHeartbeat:
		return true
	default:
		return false
	}
}

// DecodeRequestHeader decodes the common request header prefix and returns the remaining payload bytes.
func DecodeRequestHeader(frame []byte) (api.RequestHeader, []byte, error) {
	if len(frame) < minRequestHeaderSize {
		return api.RequestHeader{}, nil, fmt.Errorf("%w: request header shorter than %d bytes", ErrInvalidFrame, minRequestHeaderSize)
	}
	r := byteReader{buf: frame}
	key := api.APIKey(r.readInt16())
	ver := r.readInt16()
	corrID := r.readInt32()
	clientID, err := r.readNullableString()
	if err != nil {
		return api.RequestHeader{}, nil, err
	}
	return api.RequestHeader{
		APIKey:        key,
		APIVersion:    ver,
		CorrelationID: corrID,
		ClientID:      clientID,
	}, r.rest(), nil
}

// DecodeRequest decodes a request frame (after the 4-byte size prefix) into header and Request struct.
func DecodeRequest(frame []byte) (api.RequestHeader, api.Request, error) {
	hdr, payload, err := DecodeRequestHeader(frame)
	if err != nil {
		return api.RequestHeader{}, nil, err
	}
	if !SupportedVersion(hdr.APIKey, hdr.APIVersion) {
		return hdr, nil, fmt.Errorf("%w: key=%d version=%d", ErrUnsupportedAPI, hdr.APIKey, hdr.APIVersion)
	}

	r := byteReader{buf: payload}
	var req api.Request

	switch hdr.APIKey {
	case api.APIApiVersions:
		req = &api.ApiVersionsRequest{}
	case api.APICreateTopics:
		req, err = decodeCreateTopicsRequest(&r)
	case api.APIMetadata:
		req, err = decodeMetadataRequest(&r)
	case api.APIProduce:
		req, err = decodeProduceRequest(&r)
	case api.APIFetch:
		req, err = decodeFetchRequest(&r)
	case api.APIListOffsets:
		req, err = decodeListOffsetsRequest(&r)
	case api.APIFindCoordinator:
		req, err = decodeFindCoordinatorRequest(&r)
	case api.APIJoinGroup:
		req, err = decodeJoinGroupRequest(&r)
	case api.APISyncGroup:
		req, err = decodeSyncGroupRequest(&r)
	case api.APIHeartbeat:
		req, err = decodeHeartbeatRequest(&r)
	case api.APILeaveGroup:
		req, err = decodeLeaveGroupRequest(&r)
	case api.APIOffsetCommit:
		req, err = decodeOffsetCommitRequest(&r)
	case api.APIOffsetFetch:
		req, err = decodeOffsetFetchRequest(&r)
	case api.APIOffsetForLeaderEpoch:
		req, err = decodeOffsetForLeaderEpochRequest(&r)
	case api.APIAlterPartition:
		req, err = decodeAlterPartitionRequest(&r)
	case api.APIBrokerRegistration:
		req, err = decodeBrokerRegistrationRequest(&r)
	case api.APIBrokerHeartbeat:
		req, err = decodeBrokerHeartbeatRequest(&r)
	default:
		return hdr, nil, fmt.Errorf("%w: key=%d", ErrUnsupportedAPI, hdr.APIKey)
	}
	if err != nil {
		return hdr, nil, err
	}
	if r.remaining() != 0 {
		return hdr, nil, fmt.Errorf("%w: %d trailing bytes in request %s", ErrInvalidFrame, r.remaining(), hdr.APIKey)
	}
	return hdr, req, nil
}

// EncodeRequest encodes hdr + req into a frame body (without the 4-byte size prefix).
func EncodeRequest(hdr api.RequestHeader, req api.Request) ([]byte, error) {
	if !SupportedVersion(hdr.APIKey, hdr.APIVersion) {
		return nil, fmt.Errorf("%w: key=%d version=%d", ErrUnsupportedAPI, hdr.APIKey, hdr.APIVersion)
	}
	var w byteWriter
	w.writeInt16(int16(hdr.APIKey))
	w.writeInt16(hdr.APIVersion)
	w.writeInt32(hdr.CorrelationID)
	w.writeNullableString(hdr.ClientID)

	switch r := req.(type) {
	case *api.ApiVersionsRequest:
	case *api.CreateTopicsRequest:
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Name)
			w.writeInt32(t.NumPartitions)
			w.writeInt16(t.ReplicationFactor)
		}
	case *api.MetadataRequest:
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t)
		}
	case *api.ProduceRequest:
		w.writeInt16(r.Acks)
		w.writeInt32(r.TimeoutMs)
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeBytes(p.Batch)
			}
		}
	case *api.FetchRequest:
		w.writeInt32(r.ReplicaID)
		w.writeInt32(r.MaxWaitMs)
		w.writeInt32(r.MinBytes)
		w.writeInt32(r.MaxBytes)
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeInt64(p.FetchOffset)
				w.writeInt32(p.MaxBytes)
			}
		}
	case *api.ListOffsetsRequest:
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeInt64(p.Timestamp)
			}
		}
	case *api.FindCoordinatorRequest:
		w.writeString(r.Key)
	case *api.JoinGroupRequest:
		w.writeString(r.GroupID)
		w.writeInt32(r.SessionTimeoutMs)
		w.writeInt32(r.RebalanceTimeoutMs)
		w.writeString(r.MemberID)
		w.writeString(r.ProtocolType)
		w.writeInt32(int32(len(r.Protocols)))
		for _, p := range r.Protocols {
			w.writeString(p.Name)
			w.writeBytes(p.Metadata)
		}
	case *api.SyncGroupRequest:
		w.writeString(r.GroupID)
		w.writeInt32(r.GenerationID)
		w.writeString(r.MemberID)
		w.writeInt32(int32(len(r.Assignments)))
		for _, a := range r.Assignments {
			w.writeString(a.MemberID)
			w.writeBytes(a.Assignment)
		}
	case *api.HeartbeatRequest:
		w.writeString(r.GroupID)
		w.writeInt32(r.GenerationID)
		w.writeString(r.MemberID)
	case *api.LeaveGroupRequest:
		w.writeString(r.GroupID)
		w.writeString(r.MemberID)
	case *api.OffsetCommitRequest:
		w.writeString(r.GroupID)
		w.writeInt32(r.GenerationID)
		w.writeString(r.MemberID)
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeInt64(p.Offset)
				w.writeNullableString(p.Metadata)
			}
		}
	case *api.OffsetFetchRequest:
		w.writeString(r.GroupID)
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, pid := range t.Partitions {
				w.writeInt32(pid)
			}
		}
	case *api.OffsetForLeaderEpochRequest:
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeInt32(p.LeaderEpoch)
			}
		}
	case *api.AlterPartitionRequest:
		w.writeString(r.Topic)
		w.writeInt32(r.Partition)
		w.writeInt32(r.LeaderEpoch)
		w.writeInt32(int32(len(r.NewISR)))
		for _, id := range r.NewISR {
			w.writeInt32(id)
		}
	case *api.BrokerRegistrationRequest:
		w.writeInt32(r.NodeID)
		w.writeString(r.Host)
		w.writeInt32(r.Port)
	case *api.BrokerHeartbeatRequest:
		w.writeInt32(r.NodeID)
		w.writeInt64(r.BrokerEpoch)
	default:
		return nil, fmt.Errorf("%w: unknown request type %T", ErrUnsupportedAPI, req)
	}
	return w.buf, nil
}

// WriteResponse writes a full response frame ([4B size][4B correlation_id][payload]) to dst.
// For FetchResponse backed by FileRange, batch bytes are streamed straight from disk via Seek + io.CopyN.
func WriteResponse(dst io.Writer, correlationID int32, resp api.Response) error {
	if fr, ok := resp.(*api.FetchResponse); ok {
		return writeFetchResponse(dst, correlationID, fr)
	}

	var w byteWriter
	w.writeInt32(correlationID)

	switch r := resp.(type) {
	case *api.ApiVersionsResponse:
		w.writeInt16(int16(r.ErrorCode))
		w.writeInt32(int32(len(r.APIs)))
		for _, a := range r.APIs {
			w.writeInt16(int16(a.APIKey))
			w.writeInt16(a.MinVersion)
			w.writeInt16(a.MaxVersion)
		}
	case *api.CreateTopicsResponse:
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Name)
			w.writeInt16(int16(t.ErrorCode))
			w.writeNullableString(t.ErrorMessage)
		}
	case *api.MetadataResponse:
		w.writeInt32(int32(len(r.Brokers)))
		for _, b := range r.Brokers {
			w.writeInt32(b.NodeID)
			w.writeString(b.Host)
			w.writeInt32(b.Port)
		}
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Name)
			w.writeInt16(int16(t.ErrorCode))
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.ID)
				w.writeInt16(int16(p.ErrorCode))
				w.writeInt32(p.LeaderID)
				w.writeInt32(int32(len(p.Replicas)))
				for _, id := range p.Replicas {
					w.writeInt32(id)
				}
				w.writeInt32(int32(len(p.ISR)))
				for _, id := range p.ISR {
					w.writeInt32(id)
				}
			}
		}
	case *api.ProduceResponse:
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeInt16(int16(p.ErrorCode))
				w.writeInt64(p.BaseOffset)
			}
		}
	case *api.ListOffsetsResponse:
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeInt16(int16(p.ErrorCode))
				w.writeInt64(p.Timestamp)
				w.writeInt64(p.Offset)
			}
		}
	case *api.FindCoordinatorResponse:
		w.writeInt16(int16(r.ErrorCode))
		w.writeInt32(r.NodeID)
		w.writeString(r.Host)
		w.writeInt32(r.Port)
	case *api.JoinGroupResponse:
		w.writeInt16(int16(r.ErrorCode))
		w.writeInt32(r.GenerationID)
		w.writeString(r.ProtocolName)
		w.writeString(r.LeaderID)
		w.writeString(r.MemberID)
		w.writeInt32(int32(len(r.Members)))
		for _, m := range r.Members {
			w.writeString(m.MemberID)
			w.writeBytes(m.Metadata)
		}
	case *api.SyncGroupResponse:
		w.writeInt16(int16(r.ErrorCode))
		w.writeBytes(r.Assignment)
	case *api.HeartbeatResponse:
		w.writeInt16(int16(r.ErrorCode))
	case *api.LeaveGroupResponse:
		w.writeInt16(int16(r.ErrorCode))
	case *api.OffsetCommitResponse:
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeInt16(int16(p.ErrorCode))
			}
		}
	case *api.OffsetFetchResponse:
		w.writeInt16(int16(r.ErrorCode))
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeInt64(p.Offset)
				w.writeNullableString(p.Metadata)
				w.writeInt16(int16(p.ErrorCode))
			}
		}
	case *api.OffsetForLeaderEpochResponse:
		w.writeInt32(int32(len(r.Topics)))
		for _, t := range r.Topics {
			w.writeString(t.Topic)
			w.writeInt32(int32(len(t.Partitions)))
			for _, p := range t.Partitions {
				w.writeInt32(p.Partition)
				w.writeInt16(int16(p.ErrorCode))
				w.writeInt32(p.LeaderEpoch)
				w.writeInt64(p.EndOffset)
			}
		}
	case *api.AlterPartitionResponse:
		w.writeInt16(int16(r.ErrorCode))
		w.writeInt32(r.ControllerID)
		w.writeInt32(r.LeaderEpoch)
		w.writeInt32(int32(len(r.ISR)))
		for _, id := range r.ISR {
			w.writeInt32(id)
		}
	case *api.BrokerRegistrationResponse:
		w.writeInt16(int16(r.ErrorCode))
		w.writeInt32(r.ControllerID)
		w.writeInt64(r.BrokerEpoch)
	case *api.BrokerHeartbeatResponse:
		w.writeInt16(int16(r.ErrorCode))
		w.writeInt32(r.ControllerID)
		if r.Fenced {
			w.buf = append(w.buf, 1)
		} else {
			w.buf = append(w.buf, 0)
		}
	default:
		return fmt.Errorf("%w: unknown response type %T", ErrUnsupportedAPI, resp)
	}

	return WriteFrame(dst, w.buf)
}

func writeFetchResponse(dst io.Writer, correlationID int32, r *api.FetchResponse) error {
	// Pre-compute total payload size so the 4-byte frame length can be written first.
	totalSize := int64(4) // correlationID
	totalSize += 4        // topicsCount
	for _, t := range r.Topics {
		totalSize += 2 + int64(len(t.Topic)) + 4 // topic string + partitionsCount
		for _, p := range t.Partitions {
			totalSize += 4 + 2 + 8 + 8 + 4 // partition + error + HW + logStartOffset + recordsLen
			dataLen, err := fetchPartitionDataLen(p)
			if err != nil {
				return err
			}
			totalSize += dataLen
		}
	}
	if totalSize > math.MaxInt32 {
		return fmt.Errorf("%w: fetch response size %d overflows int32", ErrFrameTooLarge, totalSize)
	}

	var w byteWriter
	w.writeInt32(int32(totalSize))
	w.writeInt32(correlationID)
	w.writeInt32(int32(len(r.Topics)))

	for _, t := range r.Topics {
		w.writeString(t.Topic)
		w.writeInt32(int32(len(t.Partitions)))
		for _, p := range t.Partitions {
			dataLen, err := fetchPartitionDataLen(p)
			if err != nil {
				return err
			}
			w.writeInt32(p.Partition)
			w.writeInt16(int16(p.ErrorCode))
			w.writeInt64(p.HighWatermark)
			w.writeInt64(p.LogStartOffset)
			w.writeInt32(int32(dataLen))

			if p.FileRange != nil && p.FileRange.Length > 0 {
				if _, err := dst.Write(w.buf); err != nil {
					return err
				}
				w.buf = w.buf[:0]
				if err := streamFileRange(dst, p.FileRange); err != nil {
					return err
				}
			} else {
				for _, b := range p.Batches {
					w.buf = append(w.buf, b...)
				}
			}
		}
	}

	if len(w.buf) > 0 {
		if _, err := dst.Write(w.buf); err != nil {
			return err
		}
	}
	return nil
}

func fetchPartitionDataLen(p api.FetchPartitionResult) (int64, error) {
	if p.FileRange != nil {
		if p.FileRange.Length < 0 || p.FileRange.Length > math.MaxInt32 {
			return 0, fmt.Errorf("%w: invalid file range length %d", ErrInvalidFrame, p.FileRange.Length)
		}
		return p.FileRange.Length, nil
	}
	var total int64
	for _, b := range p.Batches {
		total += int64(len(b))
	}
	if total > math.MaxInt32 {
		return 0, fmt.Errorf("%w: partition batches exceed int32", ErrFrameTooLarge)
	}
	return total, nil
}

func streamFileRange(dst io.Writer, fr *api.FileRange) error {
	f, err := os.Open(fr.Path)
	if err != nil {
		return err
	}
	defer f.Close()

	if _, err := f.Seek(fr.Offset, io.SeekStart); err != nil {
		return err
	}
	n, err := io.CopyN(dst, f, fr.Length)
	if err != nil {
		return err
	}
	if n != fr.Length {
		return fmt.Errorf("%w: copied %d bytes, expected %d", io.ErrUnexpectedEOF, n, fr.Length)
	}
	return nil
}

// DecodeResponse decodes a response frame (without the 4-byte size prefix) for apiKey.
func DecodeResponse(apiKey api.APIKey, frame []byte) (int32, api.Response, error) {
	if len(frame) < 4 {
		return 0, nil, fmt.Errorf("%w: response shorter than 4 bytes", ErrInvalidFrame)
	}
	r := byteReader{buf: frame}
	corrID := r.readInt32()

	var resp api.Response
	var err error
	switch apiKey {
	case api.APIApiVersions:
		resp, err = decodeApiVersionsResponse(&r)
	case api.APICreateTopics:
		resp, err = decodeCreateTopicsResponse(&r)
	case api.APIMetadata:
		resp, err = decodeMetadataResponse(&r)
	case api.APIProduce:
		resp, err = decodeProduceResponse(&r)
	case api.APIFetch:
		resp, err = decodeFetchResponse(&r)
	case api.APIListOffsets:
		resp, err = decodeListOffsetsResponse(&r)
	case api.APIFindCoordinator:
		resp, err = decodeFindCoordinatorResponse(&r)
	case api.APIJoinGroup:
		resp, err = decodeJoinGroupResponse(&r)
	case api.APISyncGroup:
		resp, err = decodeSyncGroupResponse(&r)
	case api.APIHeartbeat:
		resp, err = decodeHeartbeatResponse(&r)
	case api.APILeaveGroup:
		resp, err = decodeLeaveGroupResponse(&r)
	case api.APIOffsetCommit:
		resp, err = decodeOffsetCommitResponse(&r)
	case api.APIOffsetFetch:
		resp, err = decodeOffsetFetchResponse(&r)
	case api.APIOffsetForLeaderEpoch:
		resp, err = decodeOffsetForLeaderEpochResponse(&r)
	case api.APIAlterPartition:
		resp, err = decodeAlterPartitionResponse(&r)
	case api.APIBrokerRegistration:
		resp, err = decodeBrokerRegistrationResponse(&r)
	case api.APIBrokerHeartbeat:
		resp, err = decodeBrokerHeartbeatResponse(&r)
	default:
		return corrID, nil, fmt.Errorf("%w: unknown APIKey %d", ErrUnsupportedAPI, apiKey)
	}
	if err != nil {
		return corrID, nil, err
	}
	if r.remaining() != 0 {
		return corrID, nil, fmt.Errorf("%w: %d trailing bytes in response %s", ErrInvalidFrame, r.remaining(), apiKey)
	}
	return corrID, resp, nil
}

func decodeCreateTopicsRequest(r *byteReader) (*api.CreateTopicsRequest, error) {
	count, err := r.readArrayLen(6) // min topic entry: 2B len + 4B partitions + 2B rf
	if err != nil {
		return nil, err
	}
	topics := make([]api.CreateTopicSpec, count)
	for i := 0; i < count; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		parts, err := r.readInt32Err()
		if err != nil {
			return nil, err
		}
		rf, err := r.readInt16Err()
		if err != nil {
			return nil, err
		}
		topics[i] = api.CreateTopicSpec{Name: name, NumPartitions: parts, ReplicationFactor: rf}
	}
	return &api.CreateTopicsRequest{Topics: topics}, nil
}

func decodeMetadataRequest(r *byteReader) (*api.MetadataRequest, error) {
	count, err := r.readArrayLen(2)
	if err != nil {
		return nil, err
	}
	topics := make([]string, count)
	for i := 0; i < count; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		topics[i] = name
	}
	return &api.MetadataRequest{Topics: topics}, nil
}

func decodeProduceRequest(r *byteReader) (*api.ProduceRequest, error) {
	acks, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	timeoutMs, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.ProduceTopic, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(8)
		if err != nil {
			return nil, err
		}
		parts := make([]api.ProducePartition, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			parts[j] = api.ProducePartition{Partition: pid, Batch: b}
		}
		topics[i] = api.ProduceTopic{Topic: topic, Partitions: parts}
	}
	return &api.ProduceRequest{Acks: acks, TimeoutMs: timeoutMs, Topics: topics}, nil
}

func decodeFetchRequest(r *byteReader) (*api.FetchRequest, error) {
	replicaID, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	maxWaitMs, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	minBytes, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	maxBytes, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.FetchTopic, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(16)
		if err != nil {
			return nil, err
		}
		parts := make([]api.FetchPartition, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			off, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			pMax, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			parts[j] = api.FetchPartition{Partition: pid, FetchOffset: off, MaxBytes: pMax}
		}
		topics[i] = api.FetchTopic{Topic: topic, Partitions: parts}
	}
	return &api.FetchRequest{ReplicaID: replicaID, MaxWaitMs: maxWaitMs, MinBytes: minBytes, MaxBytes: maxBytes, Topics: topics}, nil
}

func decodeListOffsetsRequest(r *byteReader) (*api.ListOffsetsRequest, error) {
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.ListOffsetsTopic, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(12)
		if err != nil {
			return nil, err
		}
		parts := make([]api.ListOffsetsPartition, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			ts, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			parts[j] = api.ListOffsetsPartition{Partition: pid, Timestamp: ts}
		}
		topics[i] = api.ListOffsetsTopic{Topic: topic, Partitions: parts}
	}
	return &api.ListOffsetsRequest{Topics: topics}, nil
}

func decodeApiVersionsResponse(r *byteReader) (*api.ApiVersionsResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	count, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	apis := make([]api.APIVersionRange, count)
	for i := 0; i < count; i++ {
		key, err := r.readInt16Err()
		if err != nil {
			return nil, err
		}
		minV, err := r.readInt16Err()
		if err != nil {
			return nil, err
		}
		maxV, err := r.readInt16Err()
		if err != nil {
			return nil, err
		}
		apis[i] = api.APIVersionRange{APIKey: api.APIKey(key), MinVersion: minV, MaxVersion: maxV}
	}
	return &api.ApiVersionsResponse{ErrorCode: api.ErrorCode(code), APIs: apis}, nil
}

func decodeCreateTopicsResponse(r *byteReader) (*api.CreateTopicsResponse, error) {
	count, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.CreateTopicResult, count)
	for i := 0; i < count; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		code, err := r.readInt16Err()
		if err != nil {
			return nil, err
		}
		msg, err := r.readNullableString()
		if err != nil {
			return nil, err
		}
		topics[i] = api.CreateTopicResult{Name: name, ErrorCode: api.ErrorCode(code), ErrorMessage: msg}
	}
	return &api.CreateTopicsResponse{Topics: topics}, nil
}

func decodeMetadataResponse(r *byteReader) (*api.MetadataResponse, error) {
	bCount, err := r.readArrayLen(10)
	if err != nil {
		return nil, err
	}
	brokers := make([]api.BrokerMetadata, bCount)
	for i := 0; i < bCount; i++ {
		id, err := r.readInt32Err()
		if err != nil {
			return nil, err
		}
		host, err := r.readString()
		if err != nil {
			return nil, err
		}
		port, err := r.readInt32Err()
		if err != nil {
			return nil, err
		}
		brokers[i] = api.BrokerMetadata{NodeID: id, Host: host, Port: port}
	}
	tCount, err := r.readArrayLen(8)
	if err != nil {
		return nil, err
	}
	topics := make([]api.TopicMetadata, tCount)
	for i := 0; i < tCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		tErr, err := r.readInt16Err()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(18)
		if err != nil {
			return nil, err
		}
		parts := make([]api.PartitionMetadata, pCount)
		for j := 0; j < pCount; j++ {
			id, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			pErr, err := r.readInt16Err()
			if err != nil {
				return nil, err
			}
			leader, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			repCount, err := r.readArrayLen(4)
			if err != nil {
				return nil, err
			}
			reps := make([]int32, repCount)
			for k := 0; k < repCount; k++ {
				reps[k], err = r.readInt32Err()
				if err != nil {
					return nil, err
				}
			}
			isrCount, err := r.readArrayLen(4)
			if err != nil {
				return nil, err
			}
			isr := make([]int32, isrCount)
			for k := 0; k < isrCount; k++ {
				isr[k], err = r.readInt32Err()
				if err != nil {
					return nil, err
				}
			}
			parts[j] = api.PartitionMetadata{ID: id, ErrorCode: api.ErrorCode(pErr), LeaderID: leader, Replicas: reps, ISR: isr}
		}
		topics[i] = api.TopicMetadata{Name: name, ErrorCode: api.ErrorCode(tErr), Partitions: parts}
	}
	return &api.MetadataResponse{Brokers: brokers, Topics: topics}, nil
}

func decodeProduceResponse(r *byteReader) (*api.ProduceResponse, error) {
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.ProduceTopicResult, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(14)
		if err != nil {
			return nil, err
		}
		parts := make([]api.ProducePartitionResult, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16Err()
			if err != nil {
				return nil, err
			}
			baseOff, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			parts[j] = api.ProducePartitionResult{Partition: pid, ErrorCode: api.ErrorCode(code), BaseOffset: baseOff}
		}
		topics[i] = api.ProduceTopicResult{Topic: topic, Partitions: parts}
	}
	return &api.ProduceResponse{Topics: topics}, nil
}

func decodeFetchResponse(r *byteReader) (*api.FetchResponse, error) {
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.FetchTopicResult, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(26)
		if err != nil {
			return nil, err
		}
		parts := make([]api.FetchPartitionResult, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16Err()
			if err != nil {
				return nil, err
			}
			hw, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			logStart, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			rawRecords, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			batches, err := splitRecordBatches(rawRecords)
			if err != nil {
				return nil, err
			}
			parts[j] = api.FetchPartitionResult{
				Partition:      pid,
				ErrorCode:      api.ErrorCode(code),
				HighWatermark:  hw,
				LogStartOffset: logStart,
				Batches:        batches,
			}
		}
		topics[i] = api.FetchTopicResult{Topic: topic, Partitions: parts}
	}
	return &api.FetchResponse{Topics: topics}, nil
}

func splitRecordBatches(raw []byte) ([][]byte, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var batches [][]byte
	for len(raw) > 0 {
		hdr, err := batch.ParseHeader(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: fetch batch header: %v", ErrInvalidFrame, err)
		}
		total := hdr.TotalSize()
		if total <= 0 || total > len(raw) {
			return nil, fmt.Errorf("%w: fetch batch size %d > %d", ErrInvalidFrame, total, len(raw))
		}
		frame := make([]byte, total)
		copy(frame, raw[:total])
		batches = append(batches, frame)
		raw = raw[total:]
	}
	return batches, nil
}

func decodeListOffsetsResponse(r *byteReader) (*api.ListOffsetsResponse, error) {
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.ListOffsetsTopicResult, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(22)
		if err != nil {
			return nil, err
		}
		parts := make([]api.ListOffsetsPartitionResult, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16Err()
			if err != nil {
				return nil, err
			}
			ts, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			off, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			parts[j] = api.ListOffsetsPartitionResult{Partition: pid, ErrorCode: api.ErrorCode(code), Timestamp: ts, Offset: off}
		}
		topics[i] = api.ListOffsetsTopicResult{Topic: topic, Partitions: parts}
	}
	return &api.ListOffsetsResponse{Topics: topics}, nil
}

func decodeFindCoordinatorRequest(r *byteReader) (*api.FindCoordinatorRequest, error) {
	key, err := r.readString()
	if err != nil {
		return nil, err
	}
	return &api.FindCoordinatorRequest{Key: key}, nil
}

func decodeFindCoordinatorResponse(r *byteReader) (*api.FindCoordinatorResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	nodeID, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	host, err := r.readString()
	if err != nil {
		return nil, err
	}
	port, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	return &api.FindCoordinatorResponse{
		ErrorCode: api.ErrorCode(code),
		NodeID:    nodeID,
		Host:      host,
		Port:      port,
	}, nil
}

func decodeJoinGroupRequest(r *byteReader) (*api.JoinGroupRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	sessTimeout, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	rebalTimeout, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	protoType, err := r.readString()
	if err != nil {
		return nil, err
	}
	pCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	protos := make([]api.GroupProtocol, pCount)
	for i := 0; i < pCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		meta, err := r.readBytes()
		if err != nil {
			return nil, err
		}
		protos[i] = api.GroupProtocol{Name: name, Metadata: meta}
	}
	return &api.JoinGroupRequest{
		GroupID:            groupID,
		SessionTimeoutMs:   sessTimeout,
		RebalanceTimeoutMs: rebalTimeout,
		MemberID:           memberID,
		ProtocolType:       protoType,
		Protocols:          protos,
	}, nil
}

func decodeJoinGroupResponse(r *byteReader) (*api.JoinGroupResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	genID, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	protoName, err := r.readString()
	if err != nil {
		return nil, err
	}
	leaderID, err := r.readString()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	mCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	members := make([]api.JoinedMember, mCount)
	for i := 0; i < mCount; i++ {
		id, err := r.readString()
		if err != nil {
			return nil, err
		}
		meta, err := r.readBytes()
		if err != nil {
			return nil, err
		}
		members[i] = api.JoinedMember{MemberID: id, Metadata: meta}
	}
	return &api.JoinGroupResponse{
		ErrorCode:    api.ErrorCode(code),
		GenerationID: genID,
		ProtocolName: protoName,
		LeaderID:     leaderID,
		MemberID:     memberID,
		Members:      members,
	}, nil
}

func decodeSyncGroupRequest(r *byteReader) (*api.SyncGroupRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	genID, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	aCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	assigns := make([]api.GroupAssignment, aCount)
	for i := 0; i < aCount; i++ {
		id, err := r.readString()
		if err != nil {
			return nil, err
		}
		data, err := r.readBytes()
		if err != nil {
			return nil, err
		}
		assigns[i] = api.GroupAssignment{MemberID: id, Assignment: data}
	}
	return &api.SyncGroupRequest{
		GroupID:      groupID,
		GenerationID: genID,
		MemberID:     memberID,
		Assignments:  assigns,
	}, nil
}

func decodeSyncGroupResponse(r *byteReader) (*api.SyncGroupResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	assign, err := r.readBytes()
	if err != nil {
		return nil, err
	}
	return &api.SyncGroupResponse{ErrorCode: api.ErrorCode(code), Assignment: assign}, nil
}

func decodeHeartbeatRequest(r *byteReader) (*api.HeartbeatRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	genID, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	return &api.HeartbeatRequest{GroupID: groupID, GenerationID: genID, MemberID: memberID}, nil
}

func decodeHeartbeatResponse(r *byteReader) (*api.HeartbeatResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	return &api.HeartbeatResponse{ErrorCode: api.ErrorCode(code)}, nil
}

func decodeLeaveGroupRequest(r *byteReader) (*api.LeaveGroupRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	return &api.LeaveGroupRequest{GroupID: groupID, MemberID: memberID}, nil
}

func decodeLeaveGroupResponse(r *byteReader) (*api.LeaveGroupResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	return &api.LeaveGroupResponse{ErrorCode: api.ErrorCode(code)}, nil
}

func decodeOffsetCommitRequest(r *byteReader) (*api.OffsetCommitRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	genID, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.OffsetCommitTopic, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(14)
		if err != nil {
			return nil, err
		}
		parts := make([]api.OffsetCommitPartition, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			off, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			meta, err := r.readNullableString()
			if err != nil {
				return nil, err
			}
			parts[j] = api.OffsetCommitPartition{Partition: pid, Offset: off, Metadata: meta}
		}
		topics[i] = api.OffsetCommitTopic{Topic: topic, Partitions: parts}
	}
	return &api.OffsetCommitRequest{
		GroupID:      groupID,
		GenerationID: genID,
		MemberID:     memberID,
		Topics:       topics,
	}, nil
}

func decodeOffsetCommitResponse(r *byteReader) (*api.OffsetCommitResponse, error) {
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.OffsetCommitTopicResult, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(6)
		if err != nil {
			return nil, err
		}
		parts := make([]api.OffsetCommitPartitionResult, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16Err()
			if err != nil {
				return nil, err
			}
			parts[j] = api.OffsetCommitPartitionResult{Partition: pid, ErrorCode: api.ErrorCode(code)}
		}
		topics[i] = api.OffsetCommitTopicResult{Topic: topic, Partitions: parts}
	}
	return &api.OffsetCommitResponse{Topics: topics}, nil
}

func decodeOffsetFetchRequest(r *byteReader) (*api.OffsetFetchRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.OffsetFetchTopic, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(4)
		if err != nil {
			return nil, err
		}
		parts := make([]int32, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			parts[j] = pid
		}
		topics[i] = api.OffsetFetchTopic{Topic: topic, Partitions: parts}
	}
	return &api.OffsetFetchRequest{GroupID: groupID, Topics: topics}, nil
}

func decodeOffsetFetchResponse(r *byteReader) (*api.OffsetFetchResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.OffsetFetchTopicResult, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(16)
		if err != nil {
			return nil, err
		}
		parts := make([]api.OffsetFetchPartitionResult, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			off, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			meta, err := r.readNullableString()
			if err != nil {
				return nil, err
			}
			pCode, err := r.readInt16Err()
			if err != nil {
				return nil, err
			}
			parts[j] = api.OffsetFetchPartitionResult{
				Partition: pid,
				Offset:    off,
				Metadata:  meta,
				ErrorCode: api.ErrorCode(pCode),
			}
		}
		topics[i] = api.OffsetFetchTopicResult{Topic: topic, Partitions: parts}
	}
	return &api.OffsetFetchResponse{ErrorCode: api.ErrorCode(code), Topics: topics}, nil
}

func decodeBrokerRegistrationRequest(r *byteReader) (*api.BrokerRegistrationRequest, error) {
	nodeID, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	host, err := r.readString()
	if err != nil {
		return nil, err
	}
	port, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	return &api.BrokerRegistrationRequest{NodeID: nodeID, Host: host, Port: port}, nil
}

func decodeBrokerRegistrationResponse(r *byteReader) (*api.BrokerRegistrationResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	ctrl, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	epoch, err := r.readInt64Err()
	if err != nil {
		return nil, err
	}
	return &api.BrokerRegistrationResponse{
		ErrorCode:    api.ErrorCode(code),
		ControllerID: ctrl,
		BrokerEpoch:  epoch,
	}, nil
}

func decodeBrokerHeartbeatRequest(r *byteReader) (*api.BrokerHeartbeatRequest, error) {
	nodeID, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	epoch, err := r.readInt64Err()
	if err != nil {
		return nil, err
	}
	return &api.BrokerHeartbeatRequest{NodeID: nodeID, BrokerEpoch: epoch}, nil
}

func decodeBrokerHeartbeatResponse(r *byteReader) (*api.BrokerHeartbeatResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	ctrl, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	if r.remaining() < 1 {
		return nil, fmt.Errorf("%w: unexpected EOF reading fenced bool", ErrInvalidFrame)
	}
	fenced := r.buf[r.pos] != 0
	r.pos++
	return &api.BrokerHeartbeatResponse{
		ErrorCode:    api.ErrorCode(code),
		ControllerID: ctrl,
		Fenced:       fenced,
	}, nil
}

func decodeOffsetForLeaderEpochRequest(r *byteReader) (*api.OffsetForLeaderEpochRequest, error) {
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.OffsetForLeaderEpochTopic, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(8)
		if err != nil {
			return nil, err
		}
		parts := make([]api.OffsetForLeaderEpochPartition, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			epoch, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			parts[j] = api.OffsetForLeaderEpochPartition{Partition: pid, LeaderEpoch: epoch}
		}
		topics[i] = api.OffsetForLeaderEpochTopic{Topic: topic, Partitions: parts}
	}
	return &api.OffsetForLeaderEpochRequest{Topics: topics}, nil
}

func decodeOffsetForLeaderEpochResponse(r *byteReader) (*api.OffsetForLeaderEpochResponse, error) {
	tCount, err := r.readArrayLen(6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.OffsetForLeaderEpochTopicResult, tCount)
	for i := 0; i < tCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return nil, err
		}
		pCount, err := r.readArrayLen(18)
		if err != nil {
			return nil, err
		}
		parts := make([]api.OffsetForLeaderEpochPartitionResult, pCount)
		for j := 0; j < pCount; j++ {
			pid, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16Err()
			if err != nil {
				return nil, err
			}
			epoch, err := r.readInt32Err()
			if err != nil {
				return nil, err
			}
			endOff, err := r.readInt64Err()
			if err != nil {
				return nil, err
			}
			parts[j] = api.OffsetForLeaderEpochPartitionResult{
				Partition:   pid,
				ErrorCode:   api.ErrorCode(code),
				LeaderEpoch: epoch,
				EndOffset:   endOff,
			}
		}
		topics[i] = api.OffsetForLeaderEpochTopicResult{Topic: topic, Partitions: parts}
	}
	return &api.OffsetForLeaderEpochResponse{Topics: topics}, nil
}

func decodeAlterPartitionRequest(r *byteReader) (*api.AlterPartitionRequest, error) {
	topic, err := r.readString()
	if err != nil {
		return nil, err
	}
	pid, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	epoch, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	n, err := r.readArrayLen(4)
	if err != nil {
		return nil, err
	}
	isr := make([]int32, n)
	for i := 0; i < n; i++ {
		isr[i], err = r.readInt32Err()
		if err != nil {
			return nil, err
		}
	}
	return &api.AlterPartitionRequest{Topic: topic, Partition: pid, LeaderEpoch: epoch, NewISR: isr}, nil
}

func decodeAlterPartitionResponse(r *byteReader) (*api.AlterPartitionResponse, error) {
	code, err := r.readInt16Err()
	if err != nil {
		return nil, err
	}
	ctrl, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	epoch, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	n, err := r.readArrayLen(4)
	if err != nil {
		return nil, err
	}
	isr := make([]int32, n)
	for i := 0; i < n; i++ {
		isr[i], err = r.readInt32Err()
		if err != nil {
			return nil, err
		}
	}
	return &api.AlterPartitionResponse{
		ErrorCode:    api.ErrorCode(code),
		ControllerID: ctrl,
		LeaderEpoch:  epoch,
		ISR:          isr,
	}, nil
}

// --- low-level bounds-checked byte reader/writer ---

type byteReader struct {
	buf []byte
	pos int
}

func (r *byteReader) remaining() int {
	return len(r.buf) - r.pos
}

func (r *byteReader) rest() []byte {
	return r.buf[r.pos:]
}

func (r *byteReader) readInt16() int16 {
	v := int16(binary.BigEndian.Uint16(r.buf[r.pos : r.pos+2]))
	r.pos += 2
	return v
}

func (r *byteReader) readInt32() int32 {
	v := int32(binary.BigEndian.Uint32(r.buf[r.pos : r.pos+4]))
	r.pos += 4
	return v
}

func (r *byteReader) readInt16Err() (int16, error) {
	if r.remaining() < 2 {
		return 0, fmt.Errorf("%w: unexpected EOF reading int16", ErrInvalidFrame)
	}
	return r.readInt16(), nil
}

func (r *byteReader) readInt32Err() (int32, error) {
	if r.remaining() < 4 {
		return 0, fmt.Errorf("%w: unexpected EOF reading int32", ErrInvalidFrame)
	}
	return r.readInt32(), nil
}

func (r *byteReader) readInt64Err() (int64, error) {
	if r.remaining() < 8 {
		return 0, fmt.Errorf("%w: unexpected EOF reading int64", ErrInvalidFrame)
	}
	v := int64(binary.BigEndian.Uint64(r.buf[r.pos : r.pos+8]))
	r.pos += 8
	return v, nil
}

func (r *byteReader) readString() (string, error) {
	n, err := r.readInt16Err()
	if err != nil {
		return "", err
	}
	if n < 0 {
		return "", fmt.Errorf("%w: negative string length %d", ErrInvalidFrame, n)
	}
	if int(n) > r.remaining() {
		return "", fmt.Errorf("%w: string length %d exceeds remaining %d", ErrInvalidFrame, n, r.remaining())
	}
	s := string(r.buf[r.pos : r.pos+int(n)])
	r.pos += int(n)
	return s, nil
}

func (r *byteReader) readNullableString() (string, error) {
	n, err := r.readInt16Err()
	if err != nil {
		return "", err
	}
	if n == -1 {
		return "", nil
	}
	if n < -1 {
		return "", fmt.Errorf("%w: invalid nullable string length %d", ErrInvalidFrame, n)
	}
	if int(n) > r.remaining() {
		return "", fmt.Errorf("%w: nullable string length %d exceeds remaining %d", ErrInvalidFrame, n, r.remaining())
	}
	s := string(r.buf[r.pos : r.pos+int(n)])
	r.pos += int(n)
	return s, nil
}

func (r *byteReader) readBytes() ([]byte, error) {
	n, err := r.readInt32Err()
	if err != nil {
		return nil, err
	}
	if n == -1 {
		return nil, nil
	}
	if n < -1 {
		return nil, fmt.Errorf("%w: invalid bytes length %d", ErrInvalidFrame, n)
	}
	if int(n) > r.remaining() {
		return nil, fmt.Errorf("%w: bytes length %d exceeds remaining %d", ErrInvalidFrame, n, r.remaining())
	}
	out := make([]byte, n)
	copy(out, r.buf[r.pos:r.pos+int(n)])
	r.pos += int(n)
	return out, nil
}

func (r *byteReader) readArrayLen(minElemBytes int) (int, error) {
	n, err := r.readInt32Err()
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, fmt.Errorf("%w: negative array length %d", ErrInvalidFrame, n)
	}
	if int64(n)*int64(minElemBytes) > int64(r.remaining()) {
		return 0, fmt.Errorf("%w: array count %d exceeds remaining payload", ErrInvalidFrame, n)
	}
	return int(n), nil
}

type byteWriter struct {
	buf []byte
}

func (w *byteWriter) writeInt16(v int16) {
	w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(v))
}

func (w *byteWriter) writeInt32(v int32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(v))
}

func (w *byteWriter) writeInt64(v int64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(v))
}

func (w *byteWriter) writeString(s string) {
	w.writeInt16(int16(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *byteWriter) writeNullableString(s string) {
	if s == "" {
		w.writeInt16(-1)
		return
	}
	w.writeInt16(int16(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *byteWriter) writeBytes(b []byte) {
	if b == nil {
		w.writeInt32(-1)
		return
	}
	w.writeInt32(int32(len(b)))
	w.buf = append(w.buf, b...)
}
