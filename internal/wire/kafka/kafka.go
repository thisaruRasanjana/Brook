package kafka

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/brook/internal/api"
)

// supportedAPIs lists the exact non-flexible RecordBatch v2-compatible Kafka API ranges
// implemented by this package. ApiVersions advertises only this table.
var supportedAPIs = []api.APIVersionRange{
	{APIKey: api.APIProduce, MinVersion: 3, MaxVersion: 3},
	{APIKey: api.APIFetch, MinVersion: 4, MaxVersion: 4},
	{APIKey: api.APIListOffsets, MinVersion: 1, MaxVersion: 1},
	{APIKey: api.APIMetadata, MinVersion: 1, MaxVersion: 2},
	{APIKey: api.APIOffsetCommit, MinVersion: 2, MaxVersion: 2},
	{APIKey: api.APIOffsetFetch, MinVersion: 1, MaxVersion: 2},
	{APIKey: api.APIFindCoordinator, MinVersion: 0, MaxVersion: 1},
	{APIKey: api.APIJoinGroup, MinVersion: 1, MaxVersion: 1},
	{APIKey: api.APIHeartbeat, MinVersion: 0, MaxVersion: 0},
	{APIKey: api.APILeaveGroup, MinVersion: 0, MaxVersion: 0},
	{APIKey: api.APISyncGroup, MinVersion: 0, MaxVersion: 0},
	{APIKey: api.APIApiVersions, MinVersion: 0, MaxVersion: 2},
	{APIKey: api.APICreateTopics, MinVersion: 0, MaxVersion: 0},
	{APIKey: api.APIInitProducerId, MinVersion: 0, MaxVersion: 0},
}

// SupportedAPIVersions returns a copy of the exact API version ranges implemented by wire/kafka.
func SupportedAPIVersions() []api.APIVersionRange {
	out := make([]api.APIVersionRange, len(supportedAPIs))
	copy(out, supportedAPIs)
	return out
}

// SupportedVersion reports whether (key, version) is supported by this Kafka codec.
func SupportedVersion(key api.APIKey, version int16) bool {
	for _, r := range supportedAPIs {
		if r.APIKey == key {
			return version >= r.MinVersion && version <= r.MaxVersion
		}
	}
	return false
}

// Codec implements server.Codec for the Kafka wire protocol.
type Codec struct{}

// NewCodec returns a new Kafka wire protocol Codec.
func NewCodec() *Codec {
	return &Codec{}
}

// DecodeRequest decodes a single Kafka Request Header v1 + body frame (without the 4-byte length prefix).
func (c *Codec) DecodeRequest(frame []byte) (api.RequestHeader, api.Request, error) {
	return DecodeRequest(frame)
}

// WriteResponse writes a framed Kafka Response Header v0 + body to dst.
// For Produce requests with acks=0, no response bytes are emitted.
// For ApiVersions responses, the API list is filtered to the exact ranges supported by wire/kafka.
// For Fetch responses containing FileRange entries, bytes are streamed directly from disk.
func (c *Codec) WriteResponse(dst io.Writer, hdr api.RequestHeader, req api.Request, resp api.Response) error {
	if pr, ok := req.(*api.ProduceRequest); ok && pr.Acks == 0 {
		return nil
	}
	if av, ok := resp.(*api.ApiVersionsResponse); ok {
		resp = &api.ApiVersionsResponse{
			ErrorCode: av.ErrorCode,
			APIs:      SupportedAPIVersions(),
		}
	}
	return WriteResponse(dst, hdr.APIVersion, hdr.CorrelationID, resp)
}

// DecodeRequest decodes a single Kafka Request Header v1 + body frame (excluding the 4-byte frame size).
func DecodeRequest(frame []byte) (api.RequestHeader, api.Request, error) {
	r := newReader(frame)
	keyVal, err := r.readInt16()
	if err != nil {
		return api.RequestHeader{}, nil, err
	}
	ver, err := r.readInt16()
	if err != nil {
		return api.RequestHeader{}, nil, err
	}
	corrID, err := r.readInt32()
	if err != nil {
		return api.RequestHeader{}, nil, err
	}
	clientID, err := r.readNullableString()
	if err != nil {
		return api.RequestHeader{}, nil, err
	}

	hdr := api.RequestHeader{
		APIKey:        api.APIKey(keyVal),
		APIVersion:    ver,
		CorrelationID: corrID,
		ClientID:      clientID,
	}

	if !isKnownAPI(hdr.APIKey) {
		return hdr, nil, fmt.Errorf("%w: %d", ErrUnsupportedAPI, keyVal)
	}
	if !SupportedVersion(hdr.APIKey, hdr.APIVersion) {
		return hdr, nil, fmt.Errorf("%w: %s v%d", ErrUnsupportedVersion, hdr.APIKey, hdr.APIVersion)
	}

	req, err := decodeRequestBody(r, hdr)
	if err != nil {
		return hdr, nil, err
	}
	if r.remaining() != 0 {
		return hdr, nil, fmt.Errorf("%w: %d bytes left for %s v%d", ErrTrailingBytes, r.remaining(), hdr.APIKey, hdr.APIVersion)
	}
	return hdr, req, nil
}

func isKnownAPI(key api.APIKey) bool {
	for _, r := range supportedAPIs {
		if r.APIKey == key {
			return true
		}
	}
	return false
}

// EncodeRequest encodes a Request Header v1 + body into an unframed payload (no 4-byte size prefix).
func EncodeRequest(hdr api.RequestHeader, req api.Request) ([]byte, error) {
	if !isKnownAPI(hdr.APIKey) {
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedAPI, int16(hdr.APIKey))
	}
	if !SupportedVersion(hdr.APIKey, hdr.APIVersion) {
		return nil, fmt.Errorf("%w: %s v%d", ErrUnsupportedVersion, hdr.APIKey, hdr.APIVersion)
	}
	w := newWriter(128)
	w.writeInt16(int16(hdr.APIKey))
	w.writeInt16(hdr.APIVersion)
	w.writeInt32(hdr.CorrelationID)
	if err := w.writeNullableString(hdr.ClientID); err != nil {
		return nil, err
	}
	if err := encodeRequestBody(w, hdr.APIVersion, req); err != nil {
		return nil, err
	}
	return w.b, nil
}

// responseSegment is either an in-memory byte slice or a disk-backed FileRange.
type responseSegment struct {
	bytes []byte
	file  *api.FileRange
}

// WriteResponse writes a length-prefixed Kafka Response Header v0 + body to dst.
// Any FileRange inside a FetchResponse is streamed directly from disk via Seek + io.CopyN.
func WriteResponse(dst io.Writer, apiVersion int16, correlationID int32, resp api.Response) error {
	if resp == nil {
		return nil
	}
	segs, err := encodeResponseSegments(apiVersion, correlationID, resp)
	if err != nil {
		return err
	}
	var total int64
	for _, s := range segs {
		if s.file != nil {
			total += s.file.Length
		} else {
			total += int64(len(s.bytes))
		}
	}
	if total > math.MaxInt32 {
		return fmt.Errorf("%w: %d bytes", ErrOversizedFrame, total)
	}

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(total))
	if _, err := dst.Write(lenBuf[:]); err != nil {
		return err
	}
	for _, s := range segs {
		if s.file != nil {
			if err := streamFileRange(dst, s.file); err != nil {
				return err
			}
		} else if len(s.bytes) > 0 {
			if _, err := dst.Write(s.bytes); err != nil {
				return err
			}
		}
	}
	return nil
}

func streamFileRange(dst io.Writer, fr *api.FileRange) error {
	if fr.Length <= 0 {
		return nil
	}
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
		return io.ErrShortWrite
	}
	return nil
}

// DecodeResponse decodes an unframed Kafka Response Header v0 + body for the given API key and version.
func DecodeResponse(frame []byte, key api.APIKey, version int16) (int32, api.Response, error) {
	r := newReader(frame)
	corrID, err := r.readInt32()
	if err != nil {
		return 0, nil, err
	}
	resp, err := decodeResponseBody(r, key, version)
	if err != nil {
		return corrID, nil, err
	}
	if r.remaining() != 0 {
		return corrID, nil, fmt.Errorf("%w: %d bytes left for %s v%d response", ErrTrailingBytes, r.remaining(), key, version)
	}
	return corrID, resp, nil
}

// WriteFrame writes a 4-byte big-endian length prefix followed by payload.
func WriteFrame(w io.Writer, payload []byte) error {
	if len(payload) > math.MaxInt32 {
		return fmt.Errorf("%w: %d bytes", ErrOversizedFrame, len(payload))
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// ReadFrame reads a 4-byte big-endian length-prefixed frame bounded by maxSize.
func ReadFrame(r io.Reader, maxSize int32) ([]byte, error) {
	if maxSize <= 0 {
		maxSize = DefaultMaxFrameSize
	}
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := int32(binary.BigEndian.Uint32(hdr[:]))
	if n < 0 {
		return nil, fmt.Errorf("%w: negative frame size %d", ErrInvalidLength, n)
	}
	if n > maxSize {
		return nil, fmt.Errorf("%w: %d > %d", ErrOversizedFrame, n, maxSize)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
