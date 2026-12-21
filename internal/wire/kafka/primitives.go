// Package kafka implements a hand-written, non-flexible Kafka wire protocol codec
// (RecordBatch v2 compatible) using only the Go standard library.
package kafka

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

var (
	// ErrTruncated indicates a frame ended before all required fields were read.
	ErrTruncated = errors.New("kafka: truncated frame")
	// ErrInvalidLength indicates a negative or out-of-bounds length prefix.
	ErrInvalidLength = errors.New("kafka: invalid length prefix")
	// ErrTrailingBytes indicates unexpected bytes remained after decoding a request/response.
	ErrTrailingBytes = errors.New("kafka: trailing bytes in frame")
	// ErrUnsupportedAPI indicates an unimplemented Kafka API key.
	ErrUnsupportedAPI = errors.New("kafka: unsupported api key")
	// ErrUnsupportedVersion indicates an unsupported version for a known Kafka API key.
	ErrUnsupportedVersion = errors.New("kafka: unsupported api version")
	// ErrOversizedFrame indicates a frame exceeds MaxFrameSize.
	ErrOversizedFrame = errors.New("kafka: frame exceeds max size")
)

// DefaultMaxFrameSize matches the native transport default (64 MiB).
const DefaultMaxFrameSize int32 = 64 * 1024 * 1024

// reader decodes big-endian Kafka wire primitives with strict bounds checks before every allocation.
type reader struct {
	b   []byte
	pos int
}

func newReader(b []byte) *reader {
	return &reader{b: b}
}

func (r *reader) remaining() int {
	return len(r.b) - r.pos
}

func (r *reader) need(n int) error {
	if n < 0 || n > r.remaining() {
		return ErrTruncated
	}
	return nil
}

func (r *reader) readInt8() (int8, error) {
	if err := r.need(1); err != nil {
		return 0, err
	}
	v := int8(r.b[r.pos])
	r.pos++
	return v, nil
}

func (r *reader) readBool() (bool, error) {
	v, err := r.readInt8()
	if err != nil {
		return false, err
	}
	return v != 0, nil
}

func (r *reader) readInt16() (int16, error) {
	if err := r.need(2); err != nil {
		return 0, err
	}
	v := int16(binary.BigEndian.Uint16(r.b[r.pos : r.pos+2]))
	r.pos += 2
	return v, nil
}

func (r *reader) readInt32() (int32, error) {
	if err := r.need(4); err != nil {
		return 0, err
	}
	v := int32(binary.BigEndian.Uint32(r.b[r.pos : r.pos+4]))
	r.pos += 4
	return v, nil
}

func (r *reader) readInt64() (int64, error) {
	if err := r.need(8); err != nil {
		return 0, err
	}
	v := int64(binary.BigEndian.Uint64(r.b[r.pos : r.pos+8]))
	r.pos += 8
	return v, nil
}

func (r *reader) readString() (string, error) {
	n, err := r.readInt16()
	if err != nil {
		return "", err
	}
	if n < 0 {
		return "", fmt.Errorf("%w: string length %d", ErrInvalidLength, n)
	}
	if err := r.need(int(n)); err != nil {
		return "", err
	}
	s := string(r.b[r.pos : r.pos+int(n)])
	r.pos += int(n)
	return s, nil
}

func (r *reader) readNullableString() (string, error) {
	n, err := r.readInt16()
	if err != nil {
		return "", err
	}
	if n == -1 {
		return "", nil
	}
	if n < -1 {
		return "", fmt.Errorf("%w: nullable string length %d", ErrInvalidLength, n)
	}
	if err := r.need(int(n)); err != nil {
		return "", err
	}
	s := string(r.b[r.pos : r.pos+int(n)])
	r.pos += int(n)
	return s, nil
}

func (r *reader) readBytes() ([]byte, error) {
	n, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	if n < 0 {
		return nil, fmt.Errorf("%w: bytes length %d", ErrInvalidLength, n)
	}
	if err := r.need(int(n)); err != nil {
		return nil, err
	}
	if n == 0 {
		return []byte{}, nil
	}
	out := make([]byte, n)
	copy(out, r.b[r.pos:r.pos+int(n)])
	r.pos += int(n)
	return out, nil
}

func (r *reader) readNullableBytes() ([]byte, error) {
	n, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	if n == -1 {
		return nil, nil
	}
	if n < -1 {
		return nil, fmt.Errorf("%w: nullable bytes length %d", ErrInvalidLength, n)
	}
	if err := r.need(int(n)); err != nil {
		return nil, err
	}
	if n == 0 {
		return []byte{}, nil
	}
	out := make([]byte, n)
	copy(out, r.b[r.pos:r.pos+int(n)])
	r.pos += int(n)
	return out, nil
}

// readArrayLen reads an INT32 array count, verifies it against remaining bytes
// using minElemSize, and returns 0 for null (-1) arrays.
func (r *reader) readArrayLen(nullable bool, minElemSize int) (int, error) {
	n, err := r.readInt32()
	if err != nil {
		return 0, err
	}
	if n == -1 && nullable {
		return 0, nil
	}
	if n < 0 {
		return 0, fmt.Errorf("%w: array length %d", ErrInvalidLength, n)
	}
	if minElemSize > 0 && int64(n) > int64(r.remaining())/int64(minElemSize) {
		return 0, fmt.Errorf("%w: array length %d exceeds remaining %d bytes", ErrInvalidLength, n, r.remaining())
	}
	return int(n), nil
}

// writer encodes big-endian Kafka wire primitives into a byte slice.
type writer struct {
	b []byte
}

func newWriter(capHint int) *writer {
	return &writer{b: make([]byte, 0, capHint)}
}

func (w *writer) writeInt8(v int8) {
	w.b = append(w.b, byte(v))
}

func (w *writer) writeBool(v bool) {
	if v {
		w.b = append(w.b, 1)
	} else {
		w.b = append(w.b, 0)
	}
}

func (w *writer) writeInt16(v int16) {
	w.b = binary.BigEndian.AppendUint16(w.b, uint16(v))
}

func (w *writer) writeInt32(v int32) {
	w.b = binary.BigEndian.AppendUint32(w.b, uint32(v))
}

func (w *writer) writeInt64(v int64) {
	w.b = binary.BigEndian.AppendUint64(w.b, uint64(v))
}

func (w *writer) writeString(s string) error {
	if len(s) > math.MaxInt16 {
		return fmt.Errorf("%w: string length %d", ErrInvalidLength, len(s))
	}
	w.writeInt16(int16(len(s)))
	w.b = append(w.b, s...)
	return nil
}

func (w *writer) writeNullableString(s string) error {
	if s == "" {
		w.writeInt16(-1)
		return nil
	}
	return w.writeString(s)
}

func (w *writer) writeBytes(p []byte) error {
	if len(p) > math.MaxInt32 {
		return fmt.Errorf("%w: bytes length %d", ErrInvalidLength, len(p))
	}
	w.writeInt32(int32(len(p)))
	w.b = append(w.b, p...)
	return nil
}

func (w *writer) writeNullableBytes(p []byte) error {
	if p == nil {
		w.writeInt32(-1)
		return nil
	}
	return w.writeBytes(p)
}

func (w *writer) writeArrayLen(n int) error {
	if n < -1 || n > math.MaxInt32 {
		return fmt.Errorf("%w: array length %d", ErrInvalidLength, n)
	}
	w.writeInt32(int32(n))
	return nil
}
