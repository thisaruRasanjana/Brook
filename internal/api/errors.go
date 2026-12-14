package api

import "fmt"

// ErrorCode represents a protocol-agnostic error code modeled on Kafka's wire error codes.
type ErrorCode int16

const (
	ErrUnknownServerError      ErrorCode = -1
	ErrNone                    ErrorCode = 0
	ErrOffsetOutOfRange        ErrorCode = 1
	ErrCorruptMessage          ErrorCode = 2
	ErrUnknownTopicOrPartition ErrorCode = 3
	ErrNotLeaderForPartition   ErrorCode = 6
	ErrRequestTimedOut         ErrorCode = 7
	ErrMessageTooLarge         ErrorCode = 10
	ErrInvalidTopicException   ErrorCode = 17
	ErrUnsupportedVersion      ErrorCode = 35
	ErrTopicAlreadyExists      ErrorCode = 36
	ErrInvalidPartitions       ErrorCode = 37
	ErrInvalidRequest          ErrorCode = 42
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
	case ErrInvalidTopicException:
		return "INVALID_TOPIC_EXCEPTION"
	case ErrUnsupportedVersion:
		return "UNSUPPORTED_VERSION"
	case ErrTopicAlreadyExists:
		return "TOPIC_ALREADY_EXISTS"
	case ErrInvalidPartitions:
		return "INVALID_PARTITIONS"
	case ErrInvalidRequest:
		return "INVALID_REQUEST"
	default:
		return fmt.Sprintf("ERROR_CODE(%d)", int16(e))
	}
}

// Error implements the error interface.
func (e ErrorCode) Error() string {
	return e.String()
}
