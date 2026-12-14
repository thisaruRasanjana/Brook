// Package native implements the native wire protocol codec.
package native

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// DefaultMaxFrameSize is the default maximum allowed wire frame size (16 MiB).
const DefaultMaxFrameSize int32 = 16 * 1024 * 1024

var (
	// ErrInvalidFrame indicates malformed framing, truncated payload, or out-of-bounds length.
	ErrInvalidFrame = errors.New("native: invalid frame")
	// ErrFrameTooLarge indicates a frame exceeding the configured maximum frame size.
	ErrFrameTooLarge = errors.New("native: frame exceeds maximum size")
	// ErrUnsupportedAPI indicates an unknown APIKey or unsupported APIVersion.
	ErrUnsupportedAPI = errors.New("native: unsupported API key or version")
)

// ReadFrame reads a length-prefixed frame ([4B size][size bytes payload]) from r.
func ReadFrame(r io.Reader, maxSize int32) ([]byte, error) {
	if maxSize <= 0 {
		maxSize = DefaultMaxFrameSize
	}
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	size := int32(binary.BigEndian.Uint32(lenBuf[:]))
	if size <= 0 {
		return nil, fmt.Errorf("%w: non-positive frame size %d", ErrInvalidFrame, size)
	}
	if size > maxSize {
		return nil, fmt.Errorf("%w: size %d > max %d", ErrFrameTooLarge, size, maxSize)
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// WriteFrame writes a complete length-prefixed frame ([4B size][payload]) to w.
func WriteFrame(w io.Writer, payload []byte) error {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(payload)))
	if _, err := w.Write(lenBuf[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}
