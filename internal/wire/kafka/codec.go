package kafka

import (
	"fmt"
	"math"

	"github.com/brook/internal/api"
)

func decodeRequestBody(r *reader, hdr api.RequestHeader) (api.Request, error) {
	switch hdr.APIKey {
	case api.APIProduce:
		return decodeProduceRequest(r)
	case api.APIFetch:
		return decodeFetchRequest(r)
	case api.APIListOffsets:
		return decodeListOffsetsRequest(r)
	case api.APIMetadata:
		return decodeMetadataRequest(r)
	case api.APIOffsetCommit:
		return decodeOffsetCommitRequest(r)
	case api.APIOffsetFetch:
		return decodeOffsetFetchRequest(r)
	case api.APIFindCoordinator:
		return decodeFindCoordinatorRequest(r, hdr.APIVersion)
	case api.APIJoinGroup:
		return decodeJoinGroupRequest(r)
	case api.APIHeartbeat:
		return decodeHeartbeatRequest(r)
	case api.APILeaveGroup:
		return decodeLeaveGroupRequest(r)
	case api.APISyncGroup:
		return decodeSyncGroupRequest(r)
	case api.APIApiVersions:
		return &api.ApiVersionsRequest{}, nil
	case api.APICreateTopics:
		return decodeCreateTopicsRequest(r)
	case api.APIInitProducerId:
		return decodeInitProducerIdRequest(r)
	default:
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedAPI, int16(hdr.APIKey))
	}
}

func encodeRequestBody(w *writer, version int16, req api.Request) error {
	switch m := req.(type) {
	case *api.ProduceRequest:
		return encodeProduceRequest(w, m)
	case *api.FetchRequest:
		return encodeFetchRequest(w, m)
	case *api.ListOffsetsRequest:
		return encodeListOffsetsRequest(w, m)
	case *api.MetadataRequest:
		return encodeMetadataRequest(w, m)
	case *api.OffsetCommitRequest:
		return encodeOffsetCommitRequest(w, m)
	case *api.OffsetFetchRequest:
		return encodeOffsetFetchRequest(w, m)
	case *api.FindCoordinatorRequest:
		return encodeFindCoordinatorRequest(w, version, m)
	case *api.JoinGroupRequest:
		return encodeJoinGroupRequest(w, m)
	case *api.HeartbeatRequest:
		return encodeHeartbeatRequest(w, m)
	case *api.LeaveGroupRequest:
		return encodeLeaveGroupRequest(w, m)
	case *api.SyncGroupRequest:
		return encodeSyncGroupRequest(w, m)
	case *api.ApiVersionsRequest:
		return nil
	case *api.CreateTopicsRequest:
		return encodeCreateTopicsRequest(w, m)
	case *api.InitProducerIdRequest:
		return encodeInitProducerIdRequest(w, m)
	default:
		return fmt.Errorf("%w: %T", ErrUnsupportedAPI, req)
	}
}

func encodeResponseSegments(version int16, corrID int32, resp api.Response) ([]responseSegment, error) {
	w := newWriter(128)
	w.writeInt32(corrID)

	if fr, ok := resp.(*api.FetchResponse); ok {
		return encodeFetchResponseSegments(w, fr)
	}

	var err error
	switch m := resp.(type) {
	case *api.ProduceResponse:
		err = encodeProduceResponse(w, m)
	case *api.ListOffsetsResponse:
		err = encodeListOffsetsResponse(w, m)
	case *api.MetadataResponse:
		err = encodeMetadataResponse(w, version, m)
	case *api.OffsetCommitResponse:
		err = encodeOffsetCommitResponse(w, m)
	case *api.OffsetFetchResponse:
		err = encodeOffsetFetchResponse(w, version, m)
	case *api.FindCoordinatorResponse:
		err = encodeFindCoordinatorResponse(w, version, m)
	case *api.JoinGroupResponse:
		err = encodeJoinGroupResponse(w, m)
	case *api.HeartbeatResponse:
		w.writeInt16(int16(m.ErrorCode))
	case *api.LeaveGroupResponse:
		w.writeInt16(int16(m.ErrorCode))
	case *api.SyncGroupResponse:
		err = encodeSyncGroupResponse(w, m)
	case *api.ApiVersionsResponse:
		err = encodeApiVersionsResponse(w, version, m)
	case *api.CreateTopicsResponse:
		err = encodeCreateTopicsResponse(w, m)
	case *api.InitProducerIdResponse:
		w.writeInt32(0) // throttle_time_ms
		w.writeInt16(int16(m.ErrorCode))
		w.writeInt64(m.ProducerID)
		w.writeInt16(m.ProducerEpoch)
	default:
		return nil, fmt.Errorf("%w: %T", ErrUnsupportedAPI, resp)
	}
	if err != nil {
		return nil, err
	}
	return []responseSegment{{bytes: w.b}}, nil
}

func decodeResponseBody(r *reader, key api.APIKey, version int16) (api.Response, error) {
	switch key {
	case api.APIProduce:
		return decodeProduceResponse(r)
	case api.APIFetch:
		return decodeFetchResponse(r)
	case api.APIListOffsets:
		return decodeListOffsetsResponse(r)
	case api.APIMetadata:
		return decodeMetadataResponse(r, version)
	case api.APIOffsetCommit:
		return decodeOffsetCommitResponse(r)
	case api.APIOffsetFetch:
		return decodeOffsetFetchResponse(r, version)
	case api.APIFindCoordinator:
		return decodeFindCoordinatorResponse(r, version)
	case api.APIJoinGroup:
		return decodeJoinGroupResponse(r)
	case api.APIHeartbeat:
		code, err := r.readInt16()
		if err != nil {
			return nil, err
		}
		return &api.HeartbeatResponse{ErrorCode: api.ErrorCode(code)}, nil
	case api.APILeaveGroup:
		code, err := r.readInt16()
		if err != nil {
			return nil, err
		}
		return &api.LeaveGroupResponse{ErrorCode: api.ErrorCode(code)}, nil
	case api.APISyncGroup:
		return decodeSyncGroupResponse(r)
	case api.APIApiVersions:
		return decodeApiVersionsResponse(r, version)
	case api.APICreateTopics:
		return decodeCreateTopicsResponse(r)
	case api.APIInitProducerId:
		return decodeInitProducerIdResponse(r)
	default:
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedAPI, int16(key))
	}
}

// --- Produce (0) v3 ---

func decodeProduceRequest(r *reader) (*api.ProduceRequest, error) {
	if _, err := r.readNullableString(); err != nil { // transactional_id
		return nil, err
	}
	acks, err := r.readInt16()
	if err != nil {
		return nil, err
	}
	timeoutMs, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	topicCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.ProduceTopic, topicCount)
	for i := 0; i < topicCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 8)
		if err != nil {
			return nil, err
		}
		parts := make([]api.ProducePartition, partCount)
		for j := 0; j < partCount; j++ {
			partID, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			batch, err := r.readNullableBytes()
			if err != nil {
				return nil, err
			}
			parts[j] = api.ProducePartition{Partition: partID, Batch: batch}
		}
		topics[i] = api.ProduceTopic{Topic: name, Partitions: parts}
	}
	return &api.ProduceRequest{Acks: acks, TimeoutMs: timeoutMs, Topics: topics}, nil
}

func encodeProduceRequest(w *writer, req *api.ProduceRequest) error {
	w.writeInt16(-1) // transactional_id = null
	w.writeInt16(req.Acks)
	w.writeInt32(req.TimeoutMs)
	if err := w.writeArrayLen(len(req.Topics)); err != nil {
		return err
	}
	for _, t := range req.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p.Partition)
			if err := w.writeNullableBytes(p.Batch); err != nil {
				return err
			}
		}
	}
	return nil
}

func encodeProduceResponse(w *writer, resp *api.ProduceResponse) error {
	if err := w.writeArrayLen(len(resp.Topics)); err != nil {
		return err
	}
	for _, t := range resp.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p.Partition)
			w.writeInt16(int16(p.ErrorCode))
			w.writeInt64(p.BaseOffset)
			w.writeInt64(-1) // log_append_time_ms
		}
	}
	w.writeInt32(0) // throttle_time_ms
	return nil
}

func decodeProduceResponse(r *reader) (*api.ProduceResponse, error) {
	topicCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.ProduceTopicResult, topicCount)
	for i := 0; i < topicCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 22)
		if err != nil {
			return nil, err
		}
		parts := make([]api.ProducePartitionResult, partCount)
		for j := 0; j < partCount; j++ {
			partID, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16()
			if err != nil {
				return nil, err
			}
			baseOffset, err := r.readInt64()
			if err != nil {
				return nil, err
			}
			if _, err := r.readInt64(); err != nil { // log_append_time_ms
				return nil, err
			}
			parts[j] = api.ProducePartitionResult{
				Partition:  partID,
				ErrorCode:  api.ErrorCode(code),
				BaseOffset: baseOffset,
			}
		}
		topics[i] = api.ProduceTopicResult{Topic: name, Partitions: parts}
	}
	if _, err := r.readInt32(); err != nil { // throttle_time_ms
		return nil, err
	}
	return &api.ProduceResponse{Topics: topics}, nil
}

// --- Fetch (1) v4 ---

func decodeFetchRequest(r *reader) (*api.FetchRequest, error) {
	replicaID, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	maxWait, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	minBytes, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	maxBytes, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	if _, err := r.readInt8(); err != nil { // isolation_level
		return nil, err
	}
	topicCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.FetchTopic, topicCount)
	for i := 0; i < topicCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 16)
		if err != nil {
			return nil, err
		}
		parts := make([]api.FetchPartition, partCount)
		for j := 0; j < partCount; j++ {
			partID, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			fetchOffset, err := r.readInt64()
			if err != nil {
				return nil, err
			}
			partMaxBytes, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			parts[j] = api.FetchPartition{
				Partition:   partID,
				FetchOffset: fetchOffset,
				MaxBytes:    partMaxBytes,
			}
		}
		topics[i] = api.FetchTopic{Topic: name, Partitions: parts}
	}
	return &api.FetchRequest{
		ReplicaID: replicaID,
		MaxWaitMs: maxWait,
		MinBytes:  minBytes,
		MaxBytes:  maxBytes,
		Topics:    topics,
	}, nil
}

func encodeFetchRequest(w *writer, req *api.FetchRequest) error {
	w.writeInt32(req.ReplicaID)
	w.writeInt32(req.MaxWaitMs)
	w.writeInt32(req.MinBytes)
	w.writeInt32(req.MaxBytes)
	w.writeInt8(0) // isolation_level = READ_UNCOMMITTED (HW-capped in Brook)
	if err := w.writeArrayLen(len(req.Topics)); err != nil {
		return err
	}
	for _, t := range req.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p.Partition)
			w.writeInt64(p.FetchOffset)
			w.writeInt32(p.MaxBytes)
		}
	}
	return nil
}

func encodeFetchResponseSegments(w *writer, resp *api.FetchResponse) ([]responseSegment, error) {
	var segs []responseSegment
	flush := func() {
		if len(w.b) > 0 {
			segs = append(segs, responseSegment{bytes: w.b})
			w = newWriter(64)
		}
	}

	w.writeInt32(0) // throttle_time_ms
	if err := w.writeArrayLen(len(resp.Topics)); err != nil {
		return nil, err
	}
	for _, t := range resp.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return nil, err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return nil, err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p.Partition)
			w.writeInt16(int16(p.ErrorCode))
			w.writeInt64(p.HighWatermark)
			w.writeInt64(p.HighWatermark) // last_stable_offset
			w.writeInt32(-1)              // aborted_transactions = null

			if p.FileRange != nil {
				if p.FileRange.Length < 0 || p.FileRange.Length > math.MaxInt32 {
					return nil, fmt.Errorf("%w: fetch file range %d", ErrInvalidLength, p.FileRange.Length)
				}
				w.writeInt32(int32(p.FileRange.Length))
				flush()
				if p.FileRange.Length > 0 {
					segs = append(segs, responseSegment{file: p.FileRange})
				}
			} else {
				var total int64
				for _, b := range p.Batches {
					total += int64(len(b))
				}
				if total > math.MaxInt32 {
					return nil, fmt.Errorf("%w: fetch records %d", ErrInvalidLength, total)
				}
				w.writeInt32(int32(total))
				for _, b := range p.Batches {
					w.b = append(w.b, b...)
				}
			}
		}
	}
	flush()
	return segs, nil
}

func decodeFetchResponse(r *reader) (*api.FetchResponse, error) {
	if _, err := r.readInt32(); err != nil { // throttle_time_ms
		return nil, err
	}
	topicCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.FetchTopicResult, topicCount)
	for i := 0; i < topicCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 30)
		if err != nil {
			return nil, err
		}
		parts := make([]api.FetchPartitionResult, partCount)
		for j := 0; j < partCount; j++ {
			partID, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16()
			if err != nil {
				return nil, err
			}
			hw, err := r.readInt64()
			if err != nil {
				return nil, err
			}
			if _, err := r.readInt64(); err != nil { // last_stable_offset
				return nil, err
			}
			abortedLen, err := r.readArrayLen(true, 16)
			if err != nil {
				return nil, err
			}
			for k := 0; k < abortedLen; k++ {
				if _, err := r.readInt64(); err != nil {
					return nil, err
				}
				if _, err := r.readInt64(); err != nil {
					return nil, err
				}
			}
			rawRecords, err := r.readNullableBytes()
			if err != nil {
				return nil, err
			}
			var batches [][]byte
			if len(rawRecords) > 0 {
				batches = [][]byte{rawRecords}
			}
			parts[j] = api.FetchPartitionResult{
				Partition:     partID,
				ErrorCode:     api.ErrorCode(code),
				HighWatermark: hw,
				Batches:       batches,
			}
		}
		topics[i] = api.FetchTopicResult{Topic: name, Partitions: parts}
	}
	return &api.FetchResponse{Topics: topics}, nil
}

// --- ListOffsets (2) v1 ---

func decodeListOffsetsRequest(r *reader) (*api.ListOffsetsRequest, error) {
	if _, err := r.readInt32(); err != nil { // replica_id
		return nil, err
	}
	topicCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.ListOffsetsTopic, topicCount)
	for i := 0; i < topicCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 12)
		if err != nil {
			return nil, err
		}
		parts := make([]api.ListOffsetsPartition, partCount)
		for j := 0; j < partCount; j++ {
			partID, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			ts, err := r.readInt64()
			if err != nil {
				return nil, err
			}
			parts[j] = api.ListOffsetsPartition{Partition: partID, Timestamp: ts}
		}
		topics[i] = api.ListOffsetsTopic{Topic: name, Partitions: parts}
	}
	return &api.ListOffsetsRequest{Topics: topics}, nil
}

func encodeListOffsetsRequest(w *writer, req *api.ListOffsetsRequest) error {
	w.writeInt32(-1) // replica_id
	if err := w.writeArrayLen(len(req.Topics)); err != nil {
		return err
	}
	for _, t := range req.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p.Partition)
			w.writeInt64(p.Timestamp)
		}
	}
	return nil
}

func encodeListOffsetsResponse(w *writer, resp *api.ListOffsetsResponse) error {
	if err := w.writeArrayLen(len(resp.Topics)); err != nil {
		return err
	}
	for _, t := range resp.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p.Partition)
			w.writeInt16(int16(p.ErrorCode))
			w.writeInt64(p.Timestamp)
			w.writeInt64(p.Offset)
		}
	}
	return nil
}

func decodeListOffsetsResponse(r *reader) (*api.ListOffsetsResponse, error) {
	topicCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.ListOffsetsTopicResult, topicCount)
	for i := 0; i < topicCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 22)
		if err != nil {
			return nil, err
		}
		parts := make([]api.ListOffsetsPartitionResult, partCount)
		for j := 0; j < partCount; j++ {
			partID, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16()
			if err != nil {
				return nil, err
			}
			ts, err := r.readInt64()
			if err != nil {
				return nil, err
			}
			off, err := r.readInt64()
			if err != nil {
				return nil, err
			}
			parts[j] = api.ListOffsetsPartitionResult{
				Partition: partID,
				ErrorCode: api.ErrorCode(code),
				Timestamp: ts,
				Offset:    off,
			}
		}
		topics[i] = api.ListOffsetsTopicResult{Topic: name, Partitions: parts}
	}
	return &api.ListOffsetsResponse{Topics: topics}, nil
}

// --- Metadata (3) v1-v2 ---

func decodeMetadataRequest(r *reader) (*api.MetadataRequest, error) {
	n, err := r.readArrayLen(true, 2)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return &api.MetadataRequest{}, nil
	}
	topics := make([]string, n)
	for i := 0; i < n; i++ {
		s, err := r.readString()
		if err != nil {
			return nil, err
		}
		topics[i] = s
	}
	return &api.MetadataRequest{Topics: topics}, nil
}

func encodeMetadataRequest(w *writer, req *api.MetadataRequest) error {
	if len(req.Topics) == 0 {
		w.writeInt32(-1)
		return nil
	}
	if err := w.writeArrayLen(len(req.Topics)); err != nil {
		return err
	}
	for _, t := range req.Topics {
		if err := w.writeString(t); err != nil {
			return err
		}
	}
	return nil
}

func encodeMetadataResponse(w *writer, version int16, resp *api.MetadataResponse) error {
	if err := w.writeArrayLen(len(resp.Brokers)); err != nil {
		return err
	}
	for _, b := range resp.Brokers {
		w.writeInt32(b.NodeID)
		if err := w.writeString(b.Host); err != nil {
			return err
		}
		w.writeInt32(b.Port)
		w.writeInt16(-1) // rack = null
	}
	if version >= 2 {
		w.writeInt16(-1) // cluster_id = null
	}
	controllerID := int32(-1)
	if len(resp.Brokers) > 0 {
		controllerID = resp.Brokers[0].NodeID
	}
	w.writeInt32(controllerID)

	if err := w.writeArrayLen(len(resp.Topics)); err != nil {
		return err
	}
	for _, t := range resp.Topics {
		w.writeInt16(int16(t.ErrorCode))
		if err := w.writeString(t.Name); err != nil {
			return err
		}
		w.writeBool(false) // is_internal
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt16(int16(p.ErrorCode))
			w.writeInt32(p.ID)
			w.writeInt32(p.LeaderID)
			if err := w.writeArrayLen(len(p.Replicas)); err != nil {
				return err
			}
			for _, id := range p.Replicas {
				w.writeInt32(id)
			}
			if err := w.writeArrayLen(len(p.ISR)); err != nil {
				return err
			}
			for _, id := range p.ISR {
				w.writeInt32(id)
			}
		}
	}
	return nil
}

func decodeMetadataResponse(r *reader, version int16) (*api.MetadataResponse, error) {
	brokerCount, err := r.readArrayLen(false, 12)
	if err != nil {
		return nil, err
	}
	brokers := make([]api.BrokerMetadata, brokerCount)
	for i := 0; i < brokerCount; i++ {
		nodeID, err := r.readInt32()
		if err != nil {
			return nil, err
		}
		host, err := r.readString()
		if err != nil {
			return nil, err
		}
		port, err := r.readInt32()
		if err != nil {
			return nil, err
		}
		if _, err := r.readNullableString(); err != nil { // rack
			return nil, err
		}
		brokers[i] = api.BrokerMetadata{NodeID: nodeID, Host: host, Port: port}
	}
	if version >= 2 {
		if _, err := r.readNullableString(); err != nil { // cluster_id
			return nil, err
		}
	}
	if _, err := r.readInt32(); err != nil { // controller_id
		return nil, err
	}
	topicCount, err := r.readArrayLen(false, 9)
	if err != nil {
		return nil, err
	}
	topics := make([]api.TopicMetadata, topicCount)
	for i := 0; i < topicCount; i++ {
		tcode, err := r.readInt16()
		if err != nil {
			return nil, err
		}
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		if _, err := r.readBool(); err != nil { // is_internal
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 18)
		if err != nil {
			return nil, err
		}
		parts := make([]api.PartitionMetadata, partCount)
		for j := 0; j < partCount; j++ {
			pcode, err := r.readInt16()
			if err != nil {
				return nil, err
			}
			pid, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			leader, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			repCount, err := r.readArrayLen(false, 4)
			if err != nil {
				return nil, err
			}
			replicas := make([]int32, repCount)
			for k := 0; k < repCount; k++ {
				replicas[k], err = r.readInt32()
				if err != nil {
					return nil, err
				}
			}
			isrCount, err := r.readArrayLen(false, 4)
			if err != nil {
				return nil, err
			}
			isr := make([]int32, isrCount)
			for k := 0; k < isrCount; k++ {
				isr[k], err = r.readInt32()
				if err != nil {
					return nil, err
				}
			}
			parts[j] = api.PartitionMetadata{
				ID:        pid,
				ErrorCode: api.ErrorCode(pcode),
				LeaderID:  leader,
				Replicas:  replicas,
				ISR:       isr,
			}
		}
		topics[i] = api.TopicMetadata{
			Name:       name,
			ErrorCode:  api.ErrorCode(tcode),
			Partitions: parts,
		}
	}
	return &api.MetadataResponse{Brokers: brokers, Topics: topics}, nil
}

// --- OffsetCommit (8) v2 ---

func decodeOffsetCommitRequest(r *reader) (*api.OffsetCommitRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	genID, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	if _, err := r.readInt64(); err != nil { // retention_time_ms
		return nil, err
	}
	topicCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.OffsetCommitTopic, topicCount)
	for i := 0; i < topicCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 14)
		if err != nil {
			return nil, err
		}
		parts := make([]api.OffsetCommitPartition, partCount)
		for j := 0; j < partCount; j++ {
			pid, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			off, err := r.readInt64()
			if err != nil {
				return nil, err
			}
			meta, err := r.readNullableString()
			if err != nil {
				return nil, err
			}
			parts[j] = api.OffsetCommitPartition{Partition: pid, Offset: off, Metadata: meta}
		}
		topics[i] = api.OffsetCommitTopic{Topic: name, Partitions: parts}
	}
	return &api.OffsetCommitRequest{
		GroupID:      groupID,
		GenerationID: genID,
		MemberID:     memberID,
		Topics:       topics,
	}, nil
}

func encodeOffsetCommitRequest(w *writer, req *api.OffsetCommitRequest) error {
	if err := w.writeString(req.GroupID); err != nil {
		return err
	}
	w.writeInt32(req.GenerationID)
	if err := w.writeString(req.MemberID); err != nil {
		return err
	}
	w.writeInt64(-1) // retention_time_ms
	if err := w.writeArrayLen(len(req.Topics)); err != nil {
		return err
	}
	for _, t := range req.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p.Partition)
			w.writeInt64(p.Offset)
			if err := w.writeNullableString(p.Metadata); err != nil {
				return err
			}
		}
	}
	return nil
}

func encodeOffsetCommitResponse(w *writer, resp *api.OffsetCommitResponse) error {
	if err := w.writeArrayLen(len(resp.Topics)); err != nil {
		return err
	}
	for _, t := range resp.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p.Partition)
			w.writeInt16(int16(p.ErrorCode))
		}
	}
	return nil
}

func decodeOffsetCommitResponse(r *reader) (*api.OffsetCommitResponse, error) {
	topicCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.OffsetCommitTopicResult, topicCount)
	for i := 0; i < topicCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 6)
		if err != nil {
			return nil, err
		}
		parts := make([]api.OffsetCommitPartitionResult, partCount)
		for j := 0; j < partCount; j++ {
			pid, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16()
			if err != nil {
				return nil, err
			}
			parts[j] = api.OffsetCommitPartitionResult{Partition: pid, ErrorCode: api.ErrorCode(code)}
		}
		topics[i] = api.OffsetCommitTopicResult{Topic: name, Partitions: parts}
	}
	return &api.OffsetCommitResponse{Topics: topics}, nil
}

// --- OffsetFetch (9) v1-v2 ---

func decodeOffsetFetchRequest(r *reader) (*api.OffsetFetchRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	topicCount, err := r.readArrayLen(true, 6)
	if err != nil {
		return nil, err
	}
	var topics []api.OffsetFetchTopic
	if topicCount > 0 {
		topics = make([]api.OffsetFetchTopic, topicCount)
		for i := 0; i < topicCount; i++ {
			name, err := r.readString()
			if err != nil {
				return nil, err
			}
			partCount, err := r.readArrayLen(false, 4)
			if err != nil {
				return nil, err
			}
			parts := make([]int32, partCount)
			for j := 0; j < partCount; j++ {
				parts[j], err = r.readInt32()
				if err != nil {
					return nil, err
				}
			}
			topics[i] = api.OffsetFetchTopic{Topic: name, Partitions: parts}
		}
	}
	return &api.OffsetFetchRequest{GroupID: groupID, Topics: topics}, nil
}

func encodeOffsetFetchRequest(w *writer, req *api.OffsetFetchRequest) error {
	if err := w.writeString(req.GroupID); err != nil {
		return err
	}
	if len(req.Topics) == 0 {
		w.writeInt32(-1)
		return nil
	}
	if err := w.writeArrayLen(len(req.Topics)); err != nil {
		return err
	}
	for _, t := range req.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p)
		}
	}
	return nil
}

func encodeOffsetFetchResponse(w *writer, version int16, resp *api.OffsetFetchResponse) error {
	if err := w.writeArrayLen(len(resp.Topics)); err != nil {
		return err
	}
	for _, t := range resp.Topics {
		if err := w.writeString(t.Topic); err != nil {
			return err
		}
		if err := w.writeArrayLen(len(t.Partitions)); err != nil {
			return err
		}
		for _, p := range t.Partitions {
			w.writeInt32(p.Partition)
			w.writeInt64(p.Offset)
			if err := w.writeNullableString(p.Metadata); err != nil {
				return err
			}
			w.writeInt16(int16(p.ErrorCode))
		}
	}
	if version >= 2 {
		w.writeInt16(int16(resp.ErrorCode))
	}
	return nil
}

func decodeOffsetFetchResponse(r *reader, version int16) (*api.OffsetFetchResponse, error) {
	topicCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	topics := make([]api.OffsetFetchTopicResult, topicCount)
	for i := 0; i < topicCount; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		partCount, err := r.readArrayLen(false, 16)
		if err != nil {
			return nil, err
		}
		parts := make([]api.OffsetFetchPartitionResult, partCount)
		for j := 0; j < partCount; j++ {
			pid, err := r.readInt32()
			if err != nil {
				return nil, err
			}
			off, err := r.readInt64()
			if err != nil {
				return nil, err
			}
			meta, err := r.readNullableString()
			if err != nil {
				return nil, err
			}
			code, err := r.readInt16()
			if err != nil {
				return nil, err
			}
			parts[j] = api.OffsetFetchPartitionResult{
				Partition: pid,
				Offset:    off,
				Metadata:  meta,
				ErrorCode: api.ErrorCode(code),
			}
		}
		topics[i] = api.OffsetFetchTopicResult{Topic: name, Partitions: parts}
	}
	var topCode int16
	if version >= 2 {
		topCode, err = r.readInt16()
		if err != nil {
			return nil, err
		}
	}
	return &api.OffsetFetchResponse{
		ErrorCode: api.ErrorCode(topCode),
		Topics:    topics,
	}, nil
}

// --- FindCoordinator (10) v0-v1 ---

func decodeFindCoordinatorRequest(r *reader, version int16) (*api.FindCoordinatorRequest, error) {
	key, err := r.readString()
	if err != nil {
		return nil, err
	}
	if version >= 1 {
		if _, err := r.readInt8(); err != nil { // key_type
			return nil, err
		}
	}
	return &api.FindCoordinatorRequest{Key: key}, nil
}

func encodeFindCoordinatorRequest(w *writer, version int16, req *api.FindCoordinatorRequest) error {
	if err := w.writeString(req.Key); err != nil {
		return err
	}
	if version >= 1 {
		w.writeInt8(0) // GROUP
	}
	return nil
}

func encodeFindCoordinatorResponse(w *writer, version int16, resp *api.FindCoordinatorResponse) error {
	if version >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeInt16(int16(resp.ErrorCode))
	if version >= 1 {
		w.writeInt16(-1) // error_message = null
	}
	w.writeInt32(resp.NodeID)
	if err := w.writeString(resp.Host); err != nil {
		return err
	}
	w.writeInt32(resp.Port)
	return nil
}

func decodeFindCoordinatorResponse(r *reader, version int16) (*api.FindCoordinatorResponse, error) {
	if version >= 1 {
		if _, err := r.readInt32(); err != nil { // throttle_time_ms
			return nil, err
		}
	}
	code, err := r.readInt16()
	if err != nil {
		return nil, err
	}
	if version >= 1 {
		if _, err := r.readNullableString(); err != nil { // error_message
			return nil, err
		}
	}
	nodeID, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	host, err := r.readString()
	if err != nil {
		return nil, err
	}
	port, err := r.readInt32()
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

// --- JoinGroup (11) v1 ---

func decodeJoinGroupRequest(r *reader) (*api.JoinGroupRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	sessionTimeout, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	rebalanceTimeout, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	protocolType, err := r.readString()
	if err != nil {
		return nil, err
	}
	protoCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	protos := make([]api.GroupProtocol, protoCount)
	for i := 0; i < protoCount; i++ {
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
		SessionTimeoutMs:   sessionTimeout,
		RebalanceTimeoutMs: rebalanceTimeout,
		MemberID:           memberID,
		ProtocolType:       protocolType,
		Protocols:          protos,
	}, nil
}

func encodeJoinGroupRequest(w *writer, req *api.JoinGroupRequest) error {
	if err := w.writeString(req.GroupID); err != nil {
		return err
	}
	w.writeInt32(req.SessionTimeoutMs)
	w.writeInt32(req.RebalanceTimeoutMs)
	if err := w.writeString(req.MemberID); err != nil {
		return err
	}
	if err := w.writeString(req.ProtocolType); err != nil {
		return err
	}
	if err := w.writeArrayLen(len(req.Protocols)); err != nil {
		return err
	}
	for _, p := range req.Protocols {
		if err := w.writeString(p.Name); err != nil {
			return err
		}
		if err := w.writeBytes(p.Metadata); err != nil {
			return err
		}
	}
	return nil
}

func encodeJoinGroupResponse(w *writer, resp *api.JoinGroupResponse) error {
	w.writeInt16(int16(resp.ErrorCode))
	w.writeInt32(resp.GenerationID)
	if err := w.writeString(resp.ProtocolName); err != nil {
		return err
	}
	if err := w.writeString(resp.LeaderID); err != nil {
		return err
	}
	if err := w.writeString(resp.MemberID); err != nil {
		return err
	}
	if err := w.writeArrayLen(len(resp.Members)); err != nil {
		return err
	}
	for _, m := range resp.Members {
		if err := w.writeString(m.MemberID); err != nil {
			return err
		}
		if err := w.writeBytes(m.Metadata); err != nil {
			return err
		}
	}
	return nil
}

func decodeJoinGroupResponse(r *reader) (*api.JoinGroupResponse, error) {
	code, err := r.readInt16()
	if err != nil {
		return nil, err
	}
	genID, err := r.readInt32()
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
	memberCount, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	members := make([]api.JoinedMember, memberCount)
	for i := 0; i < memberCount; i++ {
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

// --- Heartbeat (12) v0 ---

func decodeHeartbeatRequest(r *reader) (*api.HeartbeatRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	genID, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	return &api.HeartbeatRequest{GroupID: groupID, GenerationID: genID, MemberID: memberID}, nil
}

func encodeHeartbeatRequest(w *writer, req *api.HeartbeatRequest) error {
	if err := w.writeString(req.GroupID); err != nil {
		return err
	}
	w.writeInt32(req.GenerationID)
	return w.writeString(req.MemberID)
}

// --- LeaveGroup (13) v0 ---

func decodeLeaveGroupRequest(r *reader) (*api.LeaveGroupRequest, error) {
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

func encodeLeaveGroupRequest(w *writer, req *api.LeaveGroupRequest) error {
	if err := w.writeString(req.GroupID); err != nil {
		return err
	}
	return w.writeString(req.MemberID)
}

// --- SyncGroup (14) v0 ---

func decodeSyncGroupRequest(r *reader) (*api.SyncGroupRequest, error) {
	groupID, err := r.readString()
	if err != nil {
		return nil, err
	}
	genID, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	memberID, err := r.readString()
	if err != nil {
		return nil, err
	}
	count, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	assignments := make([]api.GroupAssignment, count)
	for i := 0; i < count; i++ {
		id, err := r.readString()
		if err != nil {
			return nil, err
		}
		data, err := r.readBytes()
		if err != nil {
			return nil, err
		}
		assignments[i] = api.GroupAssignment{MemberID: id, Assignment: data}
	}
	return &api.SyncGroupRequest{
		GroupID:      groupID,
		GenerationID: genID,
		MemberID:     memberID,
		Assignments:  assignments,
	}, nil
}

func encodeSyncGroupRequest(w *writer, req *api.SyncGroupRequest) error {
	if err := w.writeString(req.GroupID); err != nil {
		return err
	}
	w.writeInt32(req.GenerationID)
	if err := w.writeString(req.MemberID); err != nil {
		return err
	}
	if err := w.writeArrayLen(len(req.Assignments)); err != nil {
		return err
	}
	for _, a := range req.Assignments {
		if err := w.writeString(a.MemberID); err != nil {
			return err
		}
		if err := w.writeBytes(a.Assignment); err != nil {
			return err
		}
	}
	return nil
}

func encodeSyncGroupResponse(w *writer, resp *api.SyncGroupResponse) error {
	w.writeInt16(int16(resp.ErrorCode))
	return w.writeBytes(resp.Assignment)
}

func decodeSyncGroupResponse(r *reader) (*api.SyncGroupResponse, error) {
	code, err := r.readInt16()
	if err != nil {
		return nil, err
	}
	data, err := r.readBytes()
	if err != nil {
		return nil, err
	}
	return &api.SyncGroupResponse{ErrorCode: api.ErrorCode(code), Assignment: data}, nil
}

// --- ApiVersions (18) v0-v2 ---

func encodeApiVersionsResponse(w *writer, version int16, resp *api.ApiVersionsResponse) error {
	w.writeInt16(int16(resp.ErrorCode))
	if err := w.writeArrayLen(len(resp.APIs)); err != nil {
		return err
	}
	for _, a := range resp.APIs {
		w.writeInt16(int16(a.APIKey))
		w.writeInt16(a.MinVersion)
		w.writeInt16(a.MaxVersion)
	}
	if version >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	return nil
}

func decodeApiVersionsResponse(r *reader, version int16) (*api.ApiVersionsResponse, error) {
	code, err := r.readInt16()
	if err != nil {
		return nil, err
	}
	count, err := r.readArrayLen(false, 6)
	if err != nil {
		return nil, err
	}
	apis := make([]api.APIVersionRange, count)
	for i := 0; i < count; i++ {
		key, err := r.readInt16()
		if err != nil {
			return nil, err
		}
		minV, err := r.readInt16()
		if err != nil {
			return nil, err
		}
		maxV, err := r.readInt16()
		if err != nil {
			return nil, err
		}
		apis[i] = api.APIVersionRange{
			APIKey:     api.APIKey(key),
			MinVersion: minV,
			MaxVersion: maxV,
		}
	}
	if version >= 1 {
		if _, err := r.readInt32(); err != nil { // throttle_time_ms
			return nil, err
		}
	}
	return &api.ApiVersionsResponse{ErrorCode: api.ErrorCode(code), APIs: apis}, nil
}

// --- CreateTopics (19) v0 ---

func decodeCreateTopicsRequest(r *reader) (*api.CreateTopicsRequest, error) {
	count, err := r.readArrayLen(false, 16)
	if err != nil {
		return nil, err
	}
	topics := make([]api.CreateTopicSpec, count)
	for i := 0; i < count; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		numParts, err := r.readInt32()
		if err != nil {
			return nil, err
		}
		rf, err := r.readInt16()
		if err != nil {
			return nil, err
		}
		assignCount, err := r.readArrayLen(false, 8)
		if err != nil {
			return nil, err
		}
		for j := 0; j < assignCount; j++ {
			if _, err := r.readInt32(); err != nil { // partition_index
				return nil, err
			}
			brokerCount, err := r.readArrayLen(false, 4)
			if err != nil {
				return nil, err
			}
			for k := 0; k < brokerCount; k++ {
				if _, err := r.readInt32(); err != nil {
					return nil, err
				}
			}
		}
		cfgCount, err := r.readArrayLen(false, 4)
		if err != nil {
			return nil, err
		}
		for j := 0; j < cfgCount; j++ {
			if _, err := r.readString(); err != nil {
				return nil, err
			}
			if _, err := r.readNullableString(); err != nil {
				return nil, err
			}
		}
		topics[i] = api.CreateTopicSpec{
			Name:              name,
			NumPartitions:     numParts,
			ReplicationFactor: rf,
		}
	}
	if _, err := r.readInt32(); err != nil { // timeout_ms
		return nil, err
	}
	return &api.CreateTopicsRequest{Topics: topics}, nil
}

func encodeCreateTopicsRequest(w *writer, req *api.CreateTopicsRequest) error {
	if err := w.writeArrayLen(len(req.Topics)); err != nil {
		return err
	}
	for _, t := range req.Topics {
		if err := w.writeString(t.Name); err != nil {
			return err
		}
		w.writeInt32(t.NumPartitions)
		w.writeInt16(t.ReplicationFactor)
		w.writeInt32(0) // assignments = []
		w.writeInt32(0) // configs = []
	}
	w.writeInt32(5000) // timeout_ms
	return nil
}

func encodeCreateTopicsResponse(w *writer, resp *api.CreateTopicsResponse) error {
	if err := w.writeArrayLen(len(resp.Topics)); err != nil {
		return err
	}
	for _, t := range resp.Topics {
		if err := w.writeString(t.Name); err != nil {
			return err
		}
		w.writeInt16(int16(t.ErrorCode))
	}
	return nil
}

func decodeCreateTopicsResponse(r *reader) (*api.CreateTopicsResponse, error) {
	count, err := r.readArrayLen(false, 4)
	if err != nil {
		return nil, err
	}
	topics := make([]api.CreateTopicResult, count)
	for i := 0; i < count; i++ {
		name, err := r.readString()
		if err != nil {
			return nil, err
		}
		code, err := r.readInt16()
		if err != nil {
			return nil, err
		}
		topics[i] = api.CreateTopicResult{Name: name, ErrorCode: api.ErrorCode(code)}
	}
	return &api.CreateTopicsResponse{Topics: topics}, nil
}

// --- InitProducerId (22) v0 ---

func decodeInitProducerIdRequest(r *reader) (*api.InitProducerIdRequest, error) {
	txnID, err := r.readNullableString()
	if err != nil {
		return nil, err
	}
	timeoutMs, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	return &api.InitProducerIdRequest{
		TransactionalID:      txnID,
		TransactionTimeoutMs: timeoutMs,
	}, nil
}

func encodeInitProducerIdRequest(w *writer, req *api.InitProducerIdRequest) error {
	if err := w.writeNullableString(req.TransactionalID); err != nil {
		return err
	}
	w.writeInt32(req.TransactionTimeoutMs)
	return nil
}

func decodeInitProducerIdResponse(r *reader) (*api.InitProducerIdResponse, error) {
	if _, err := r.readInt32(); err != nil { // throttle_time_ms
		return nil, err
	}
	code, err := r.readInt16()
	if err != nil {
		return nil, err
	}
	pid, err := r.readInt64()
	if err != nil {
		return nil, err
	}
	epoch, err := r.readInt16()
	if err != nil {
		return nil, err
	}
	return &api.InitProducerIdResponse{
		ErrorCode:     api.ErrorCode(code),
		ProducerID:    pid,
		ProducerEpoch: epoch,
	}, nil
}
