// Package api defines protocol-agnostic request and response structures and handler interfaces.
package api

import (
	"context"
	"fmt"
)

// APIKey identifies a Brook / Kafka-compatible RPC operation.
type APIKey int16

const (
	APIProduce      APIKey = 0
	APIFetch        APIKey = 1
	APIListOffsets  APIKey = 2
	APIMetadata     APIKey = 3
	APIApiVersions  APIKey = 18
	APICreateTopics APIKey = 19
)

// String returns the canonical name of the API key.
func (k APIKey) String() string {
	switch k {
	case APIProduce:
		return "Produce"
	case APIFetch:
		return "Fetch"
	case APIListOffsets:
		return "ListOffsets"
	case APIMetadata:
		return "Metadata"
	case APIApiVersions:
		return "ApiVersions"
	case APICreateTopics:
		return "CreateTopics"
	default:
		return fmt.Sprintf("APIKey(%d)", int16(k))
	}
}

// ListOffsets timestamp sentinels matching Kafka semantics.
const (
	OffsetEarliest int64 = -2
	OffsetLatest   int64 = -1
)

// RequestHeader carries decoded protocol framing metadata common to all requests.
type RequestHeader struct {
	APIKey        APIKey
	APIVersion    int16
	CorrelationID int32
	ClientID      string
}

// Request is a marker interface implemented by all protocol-agnostic request structs.
type Request interface {
	APIKey() APIKey
}

// Response is a marker interface implemented by all protocol-agnostic response structs.
type Response interface {
	APIKey() APIKey
}

// Handler processes protocol-agnostic requests.
type Handler interface {
	Handle(ctx context.Context, hdr RequestHeader, req Request) (Response, error)
}

// --- ApiVersions ---

// ApiVersionsRequest queries supported API keys and version ranges.
type ApiVersionsRequest struct{}

func (*ApiVersionsRequest) APIKey() APIKey { return APIApiVersions }

// APIVersionRange describes the inclusive version range supported for an APIKey.
type APIVersionRange struct {
	APIKey     APIKey
	MinVersion int16
	MaxVersion int16
}

// ApiVersionsResponse returns the broker's supported API versions.
type ApiVersionsResponse struct {
	ErrorCode ErrorCode
	APIs      []APIVersionRange
}

func (*ApiVersionsResponse) APIKey() APIKey { return APIApiVersions }

// --- CreateTopics ---

// CreateTopicSpec describes a single topic to create.
type CreateTopicSpec struct {
	Name              string
	NumPartitions     int32
	ReplicationFactor int16
}

// CreateTopicsRequest creates one or more topics.
type CreateTopicsRequest struct {
	Topics []CreateTopicSpec
}

func (*CreateTopicsRequest) APIKey() APIKey { return APICreateTopics }

// CreateTopicResult reports the outcome of creating a topic.
type CreateTopicResult struct {
	Name         string
	ErrorCode    ErrorCode
	ErrorMessage string
}

// CreateTopicsResponse reports per-topic creation results.
type CreateTopicsResponse struct {
	Topics []CreateTopicResult
}

func (*CreateTopicsResponse) APIKey() APIKey { return APICreateTopics }

// --- Metadata ---

// MetadataRequest queries broker and topic/partition metadata.
// An empty Topics slice requests metadata for all existing topics.
type MetadataRequest struct {
	Topics []string
}

func (*MetadataRequest) APIKey() APIKey { return APIMetadata }

// BrokerMetadata describes a single broker endpoint.
type BrokerMetadata struct {
	NodeID int32
	Host   string
	Port   int32
}

// PartitionMetadata describes a partition's leadership and replica set.
type PartitionMetadata struct {
	ID        int32
	ErrorCode ErrorCode
	LeaderID  int32
	Replicas  []int32
	ISR       []int32
}

// TopicMetadata describes a topic and its partitions.
type TopicMetadata struct {
	Name       string
	ErrorCode  ErrorCode
	Partitions []PartitionMetadata
}

// MetadataResponse returns cluster brokers and topic metadata.
type MetadataResponse struct {
	Brokers []BrokerMetadata
	Topics  []TopicMetadata
}

func (*MetadataResponse) APIKey() APIKey { return APIMetadata }

// --- Produce ---

// ProducePartition carries one raw RecordBatch v2 payload for a single partition.
type ProducePartition struct {
	Partition int32
	Batch     []byte
}

// ProduceTopic groups partition produce payloads for a topic.
type ProduceTopic struct {
	Topic      string
	Partitions []ProducePartition
}

// ProduceRequest appends batches to one or more topic-partitions.
type ProduceRequest struct {
	Acks      int16
	TimeoutMs int32
	Topics    []ProduceTopic
}

func (*ProduceRequest) APIKey() APIKey { return APIProduce }

// ProducePartitionResult reports the assigned base offset or error for one partition.
type ProducePartitionResult struct {
	Partition  int32
	ErrorCode  ErrorCode
	BaseOffset int64
}

// ProduceTopicResult groups partition produce results for a topic.
type ProduceTopicResult struct {
	Topic      string
	Partitions []ProducePartitionResult
}

// ProduceResponse returns per-partition produce results.
type ProduceResponse struct {
	Topics []ProduceTopicResult
}

func (*ProduceResponse) APIKey() APIKey { return APIProduce }

// --- Fetch ---

// FetchPartition specifies a single partition fetch cursor and max bytes.
type FetchPartition struct {
	Partition   int32
	FetchOffset int64
	MaxBytes    int32
}

// FetchTopic groups partition fetch requests for a topic.
type FetchTopic struct {
	Topic      string
	Partitions []FetchPartition
}

// FetchRequest reads batches from one or more partitions, optionally long-polling.
type FetchRequest struct {
	MaxWaitMs int32
	MinBytes  int32
	MaxBytes  int32
	Topics    []FetchTopic
}

func (*FetchRequest) APIKey() APIKey { return APIFetch }

// FileRange points to a contiguous slice of raw RecordBatch bytes in a segment file
// so transport layers can stream bytes directly via sendfile/io.CopyN.
type FileRange struct {
	Path   string
	Offset int64
	Length int64
}

// FetchPartitionResult returns fetched data or an error for one partition.
// When FileRange is non-nil, the transport streams FileRange.Length bytes from disk;
// otherwise Batches (if any) are serialized directly.
type FetchPartitionResult struct {
	Partition      int32
	ErrorCode      ErrorCode
	HighWatermark  int64
	LogStartOffset int64
	FileRange      *FileRange
	Batches        [][]byte
}

// FetchTopicResult groups partition fetch results for a topic.
type FetchTopicResult struct {
	Topic      string
	Partitions []FetchPartitionResult
}

// FetchResponse returns per-partition fetched batches.
type FetchResponse struct {
	Topics []FetchTopicResult
}

func (*FetchResponse) APIKey() APIKey { return APIFetch }

// --- ListOffsets ---

// ListOffsetsPartition requests the earliest or latest offset for one partition.
type ListOffsetsPartition struct {
	Partition int32
	Timestamp int64
}

// ListOffsetsTopic groups partition offset queries for a topic.
type ListOffsetsTopic struct {
	Topic      string
	Partitions []ListOffsetsPartition
}

// ListOffsetsRequest queries earliest/latest offsets for partitions.
type ListOffsetsRequest struct {
	Topics []ListOffsetsTopic
}

func (*ListOffsetsRequest) APIKey() APIKey { return APIListOffsets }

// ListOffsetsPartitionResult returns the resolved offset for a partition.
type ListOffsetsPartitionResult struct {
	Partition int32
	ErrorCode ErrorCode
	Timestamp int64
	Offset    int64
}

// ListOffsetsTopicResult groups partition offset query results for a topic.
type ListOffsetsTopicResult struct {
	Topic      string
	Partitions []ListOffsetsPartitionResult
}

// ListOffsetsResponse returns per-partition offset query results.
type ListOffsetsResponse struct {
	Topics []ListOffsetsTopicResult
}

func (*ListOffsetsResponse) APIKey() APIKey { return APIListOffsets }
