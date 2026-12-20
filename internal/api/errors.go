package api

import "fmt"

// ErrorCode represents a protocol-agnostic error code modeled on Kafka's wire error codes.
type ErrorCode int16

const (
	ErrUnknownServerError           ErrorCode = -1
	ErrNone                         ErrorCode = 0
	ErrOffsetOutOfRange             ErrorCode = 1
	ErrCorruptMessage               ErrorCode = 2
	ErrUnknownTopicOrPartition      ErrorCode = 3
	ErrNotLeaderForPartition        ErrorCode = 6
	ErrRequestTimedOut              ErrorCode = 7
	ErrMessageTooLarge              ErrorCode = 10
	ErrCoordinatorNotAvailable      ErrorCode = 15
	ErrNotCoordinator               ErrorCode = 16
	ErrInvalidTopicException        ErrorCode = 17
	ErrNotEnoughReplicas            ErrorCode = 19
	ErrNotEnoughReplicasAfterAppend ErrorCode = 20
	ErrIllegalGeneration            ErrorCode = 22
	ErrInconsistentGroupProtocol    ErrorCode = 23
	ErrInvalidGroupID               ErrorCode = 24
	ErrUnknownMemberID              ErrorCode = 25
	ErrInvalidSessionTimeout        ErrorCode = 26
	ErrRebalanceInProgress          ErrorCode = 27
	ErrUnsupportedVersion           ErrorCode = 35
	ErrTopicAlreadyExists           ErrorCode = 36
	ErrInvalidPartitions            ErrorCode = 37
	ErrNotController                ErrorCode = 41
	ErrInvalidRequest               ErrorCode = 42
	ErrFencedLeaderEpoch            ErrorCode = 74
)

// String returns the canonical name of the error code.
func (e ErrorCode) String() string {
	switch e {
	case ErrUnknownServerError:
		return "UNKNOWN_SERVER_ERROR"
	case ErrNone:
		return "NONE"
	case ErrOffsetOutOfRange:
		return "OFFSET_OUT_OF_RANGE"
	case ErrCorruptMessage:
		return "CORRUPT_MESSAGE"
	case ErrUnknownTopicOrPartition:
		return "UNKNOWN_TOPIC_OR_PARTITION"
	case ErrNotLeaderForPartition:
		return "NOT_LEADER_FOR_PARTITION"
	case ErrRequestTimedOut:
		return "REQUEST_TIMED_OUT"
	case ErrMessageTooLarge:
		return "MESSAGE_TOO_LARGE"
	case ErrCoordinatorNotAvailable:
		return "COORDINATOR_NOT_AVAILABLE"
	case ErrNotCoordinator:
		return "NOT_COORDINATOR"
	case ErrInvalidTopicException:
		return "INVALID_TOPIC_EXCEPTION"
	case ErrNotEnoughReplicas:
		return "NOT_ENOUGH_REPLICAS"
	case ErrNotEnoughReplicasAfterAppend:
		return "NOT_ENOUGH_REPLICAS_AFTER_APPEND"
	case ErrIllegalGeneration:
		return "ILLEGAL_GENERATION"
	case ErrInconsistentGroupProtocol:
		return "INCONSISTENT_GROUP_PROTOCOL"
	case ErrInvalidGroupID:
		return "INVALID_GROUP_ID"
	case ErrUnknownMemberID:
		return "UNKNOWN_MEMBER_ID"
	case ErrInvalidSessionTimeout:
		return "INVALID_SESSION_TIMEOUT"
	case ErrRebalanceInProgress:
		return "REBALANCE_IN_PROGRESS"
	case ErrUnsupportedVersion:
		return "UNSUPPORTED_VERSION"
	case ErrTopicAlreadyExists:
		return "TOPIC_ALREADY_EXISTS"
	case ErrInvalidPartitions:
		return "INVALID_PARTITIONS"
	case ErrNotController:
		return "NOT_CONTROLLER"
	case ErrInvalidRequest:
		return "INVALID_REQUEST"
	case ErrFencedLeaderEpoch:
		return "FENCED_LEADER_EPOCH"
	default:
		return fmt.Sprintf("ERROR_CODE(%d)", int16(e))
	}
}

// Error implements the error interface.
func (e ErrorCode) Error() string {
	return e.String()
}
