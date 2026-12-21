// Package api defines protocol-agnostic request and response structures and handler interfaces.
package api

import (
	"context"
	"fmt"
)

// APIKey identifies a Brook / Kafka-compatible RPC operation.
type APIKey int16

const (
	APIProduce              APIKey = 0
	APIFetch                APIKey = 1
	APIListOffsets          APIKey = 2
	APIMetadata             APIKey = 3
	APIOffsetCommit         APIKey = 8
	APIOffsetFetch          APIKey = 9
	APIFindCoordinator      APIKey = 10
	APIJoinGroup            APIKey = 11
	APIHeartbeat            APIKey = 12
	APILeaveGroup           APIKey = 13
	APISyncGroup            APIKey = 14
	APIApiVersions          APIKey = 18
	APICreateTopics         APIKey = 19
	APIInitProducerId       APIKey = 22
	APIOffsetForLeaderEpoch APIKey = 23
	APIAlterPartition       APIKey = 56
	APIBrokerRegistration   APIKey = 62
	APIBrokerHeartbeat      APIKey = 63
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
	case APIOffsetCommit:
		return "OffsetCommit"
	case APIOffsetFetch:
		return "OffsetFetch"
	case APIFindCoordinator:
		return "FindCoordinator"
	case APIJoinGroup:
		return "JoinGroup"
	case APIHeartbeat:
		return "Heartbeat"
	case APILeaveGroup:
		return "LeaveGroup"
	case APISyncGroup:
		return "SyncGroup"
	case APIApiVersions:
		return "ApiVersions"
	case APICreateTopics:
		return "CreateTopics"
	case APIInitProducerId:
		return "InitProducerId"
	case APIOffsetForLeaderEpoch:
		return "OffsetForLeaderEpoch"
	case APIAlterPartition:
		return "AlterPartition"
	case APIBrokerRegistration:
		return "BrokerRegistration"
	case APIBrokerHeartbeat:
		return "BrokerHeartbeat"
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
// ReplicaID is -1 for regular consumers and >= 0 for replica followers.
type FetchRequest struct {
	ReplicaID int32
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

// --- FindCoordinator ---

// FindCoordinatorRequest locates the broker coordinating a consumer group.
type FindCoordinatorRequest struct {
	Key string
}

func (*FindCoordinatorRequest) APIKey() APIKey { return APIFindCoordinator }

// FindCoordinatorResponse identifies the coordinator broker endpoint.
type FindCoordinatorResponse struct {
	ErrorCode ErrorCode
	NodeID    int32
	Host      string
	Port      int32
}

func (*FindCoordinatorResponse) APIKey() APIKey { return APIFindCoordinator }

// --- JoinGroup ---

// GroupProtocol pairs a protocol/assignor name with serialized subscription metadata.
type GroupProtocol struct {
	Name     string
	Metadata []byte
}

// JoinGroupRequest joins or rejoins a consumer group.
type JoinGroupRequest struct {
	GroupID            string
	SessionTimeoutMs   int32
	RebalanceTimeoutMs int32
	MemberID           string
	ProtocolType       string
	Protocols          []GroupProtocol
}

func (*JoinGroupRequest) APIKey() APIKey { return APIJoinGroup }

// JoinedMember describes a member returned to the group leader in JoinGroupResponse.
type JoinedMember struct {
	MemberID string
	Metadata []byte
}

// JoinGroupResponse returns the new generation, leader, and member list (for the leader).
type JoinGroupResponse struct {
	ErrorCode    ErrorCode
	GenerationID int32
	ProtocolName string
	LeaderID     string
	MemberID     string
	Members      []JoinedMember
}

func (*JoinGroupResponse) APIKey() APIKey { return APIJoinGroup }

// --- SyncGroup ---

// GroupAssignment pairs a member ID with its serialized partition assignment.
type GroupAssignment struct {
	MemberID   string
	Assignment []byte
}

// SyncGroupRequest distributes assignments (from leader) or awaits assignment (followers).
type SyncGroupRequest struct {
	GroupID      string
	GenerationID int32
	MemberID     string
	Assignments  []GroupAssignment
}

func (*SyncGroupRequest) APIKey() APIKey { return APISyncGroup }

// SyncGroupResponse delivers a member's partition assignment.
type SyncGroupResponse struct {
	ErrorCode  ErrorCode
	Assignment []byte
}

func (*SyncGroupResponse) APIKey() APIKey { return APISyncGroup }

// --- Heartbeat ---

// HeartbeatRequest keeps a consumer group member's session alive.
type HeartbeatRequest struct {
	GroupID      string
	GenerationID int32
	MemberID     string
}

func (*HeartbeatRequest) APIKey() APIKey { return APIHeartbeat }

// HeartbeatResponse reports group liveness or rebalance signals.
type HeartbeatResponse struct {
	ErrorCode ErrorCode
}

func (*HeartbeatResponse) APIKey() APIKey { return APIHeartbeat }

// --- LeaveGroup ---

// LeaveGroupRequest removes a member cleanly from a consumer group.
type LeaveGroupRequest struct {
	GroupID  string
	MemberID string
}

func (*LeaveGroupRequest) APIKey() APIKey { return APILeaveGroup }

// LeaveGroupResponse reports whether the member left cleanly.
type LeaveGroupResponse struct {
	ErrorCode ErrorCode
}

func (*LeaveGroupResponse) APIKey() APIKey { return APILeaveGroup }

// --- OffsetCommit ---

// OffsetCommitPartition records one committed offset for a partition.
type OffsetCommitPartition struct {
	Partition int32
	Offset    int64
	Metadata  string
}

// OffsetCommitTopic groups committed partition offsets for a topic.
type OffsetCommitTopic struct {
	Topic      string
	Partitions []OffsetCommitPartition
}

// OffsetCommitRequest commits offsets for a consumer group.
type OffsetCommitRequest struct {
	GroupID      string
	GenerationID int32
	MemberID     string
	Topics       []OffsetCommitTopic
}

func (*OffsetCommitRequest) APIKey() APIKey { return APIOffsetCommit }

// OffsetCommitPartitionResult reports commit status for one partition.
type OffsetCommitPartitionResult struct {
	Partition int32
	ErrorCode ErrorCode
}

// OffsetCommitTopicResult groups commit results for a topic.
type OffsetCommitTopicResult struct {
	Topic      string
	Partitions []OffsetCommitPartitionResult
}

// OffsetCommitResponse returns per-partition commit statuses.
type OffsetCommitResponse struct {
	Topics []OffsetCommitTopicResult
}

func (*OffsetCommitResponse) APIKey() APIKey { return APIOffsetCommit }

// --- OffsetFetch ---

// OffsetFetchTopic specifies partitions whose committed offsets should be fetched.
type OffsetFetchTopic struct {
	Topic      string
	Partitions []int32
}

// OffsetFetchRequest queries committed offsets for a consumer group.
type OffsetFetchRequest struct {
	GroupID string
	Topics  []OffsetFetchTopic
}

func (*OffsetFetchRequest) APIKey() APIKey { return APIOffsetFetch }

// OffsetFetchPartitionResult returns the committed offset (-1 if none) for a partition.
type OffsetFetchPartitionResult struct {
	Partition int32
	Offset    int64
	Metadata  string
	ErrorCode ErrorCode
}

// OffsetFetchTopicResult groups fetched offsets for a topic.
type OffsetFetchTopicResult struct {
	Topic      string
	Partitions []OffsetFetchPartitionResult
}

// OffsetFetchResponse returns committed offsets per topic-partition.
type OffsetFetchResponse struct {
	ErrorCode ErrorCode
	Topics    []OffsetFetchTopicResult
}

func (*OffsetFetchResponse) APIKey() APIKey { return APIOffsetFetch }

// --- BrokerRegistration ---

// BrokerRegistrationRequest registers a broker with the active controller.
type BrokerRegistrationRequest struct {
	NodeID int32
	Host   string
	Port   int32
}

func (*BrokerRegistrationRequest) APIKey() APIKey { return APIBrokerRegistration }

// BrokerRegistrationResponse reports registration status and current controller ID.
type BrokerRegistrationResponse struct {
	ErrorCode    ErrorCode
	ControllerID int32
	BrokerEpoch  int64
}

func (*BrokerRegistrationResponse) APIKey() APIKey { return APIBrokerRegistration }

// --- BrokerHeartbeat ---

// BrokerHeartbeatRequest keeps a registered broker alive with the active controller.
type BrokerHeartbeatRequest struct {
	NodeID      int32
	BrokerEpoch int64
}

func (*BrokerHeartbeatRequest) APIKey() APIKey { return APIBrokerHeartbeat }

// BrokerHeartbeatResponse reports heartbeat status, fencing, and current controller ID.
type BrokerHeartbeatResponse struct {
	ErrorCode    ErrorCode
	ControllerID int32
	Fenced       bool
}

func (*BrokerHeartbeatResponse) APIKey() APIKey { return APIBrokerHeartbeat }

// --- OffsetForLeaderEpoch ---

// OffsetForLeaderEpochPartition queries the end offset of a partition leader epoch.
type OffsetForLeaderEpochPartition struct {
	Partition   int32
	LeaderEpoch int32
}

// OffsetForLeaderEpochTopic groups epoch queries for a topic.
type OffsetForLeaderEpochTopic struct {
	Topic      string
	Partitions []OffsetForLeaderEpochPartition
}

// OffsetForLeaderEpochRequest queries end offsets for leader epochs to truncate divergent suffixes.
type OffsetForLeaderEpochRequest struct {
	Topics []OffsetForLeaderEpochTopic
}

func (*OffsetForLeaderEpochRequest) APIKey() APIKey { return APIOffsetForLeaderEpoch }

// OffsetForLeaderEpochPartitionResult reports the resolved epoch and end offset.
type OffsetForLeaderEpochPartitionResult struct {
	Partition   int32
	ErrorCode   ErrorCode
	LeaderEpoch int32
	EndOffset   int64
}

// OffsetForLeaderEpochTopicResult groups epoch query results for a topic.
type OffsetForLeaderEpochTopicResult struct {
	Topic      string
	Partitions []OffsetForLeaderEpochPartitionResult
}

// OffsetForLeaderEpochResponse returns resolved end offsets per topic-partition.
type OffsetForLeaderEpochResponse struct {
	Topics []OffsetForLeaderEpochTopicResult
}

func (*OffsetForLeaderEpochResponse) APIKey() APIKey { return APIOffsetForLeaderEpoch }

// --- AlterPartition ---

// AlterPartitionRequest updates a partition's ISR set on the active controller.
type AlterPartitionRequest struct {
	Topic       string
	Partition   int32
	LeaderEpoch int32
	NewISR      []int32
}

func (*AlterPartitionRequest) APIKey() APIKey { return APIAlterPartition }

// AlterPartitionResponse reports the committed ISR and leader epoch.
type AlterPartitionResponse struct {
	ErrorCode    ErrorCode
	ControllerID int32
	LeaderEpoch  int32
	ISR          []int32
}

func (*AlterPartitionResponse) APIKey() APIKey { return APIAlterPartition }

// --- InitProducerId ---

// InitProducerIdRequest allocates a producer ID (minimal stub without deduplication in v1).
type InitProducerIdRequest struct {
	TransactionalID      string
	TransactionTimeoutMs int32
}

func (*InitProducerIdRequest) APIKey() APIKey { return APIInitProducerId }

// InitProducerIdResponse returns the assigned producer ID and epoch.
type InitProducerIdResponse struct {
	ErrorCode     ErrorCode
	ProducerID    int64
	ProducerEpoch int16
}

func (*InitProducerIdResponse) APIKey() APIKey { return APIInitProducerId }
