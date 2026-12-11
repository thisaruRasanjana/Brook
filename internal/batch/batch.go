// Package batch implements Kafka RecordBatch v2 encoding, decoding, and CRC verification.
package batch

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
)

const (
	// HeaderSize is the fixed byte length of a Kafka RecordBatch v2 header.
	HeaderSize = 61
	// MinBatchLength is the minimum valid BatchLength value (HeaderSize - 12).
	MinBatchLength = HeaderSize - 12
	// MagicV2 is the Kafka RecordBatch v2 magic byte.
	MagicV2 int8 = 2

	baseOffsetPos     = 0
	batchLengthPos    = 8
	leaderEpochPos    = 12
	magicPos          = 16
	crcPos            = 17
	attributesPos     = 21
	lastOffsetPos     = 23
	baseTimestampPos  = 27
	maxTimestampPos   = 35
	producerIDPos     = 43
	producerEpochPos  = 51
	baseSequencePos   = 53
	recordCountPos    = 57
	crcStartOffset    = attributesPos
	batchLengthPrefix = 12 // bytes before the region measured by BatchLength (baseOffset + batchLength)
)

// CompressionType identifies the compression codec stored in Attributes bits 0..2.
type CompressionType int8

const (
	CompressionNone   CompressionType = 0
	CompressionGzip   CompressionType = 1
	CompressionSnappy CompressionType = 2
	CompressionLZ4    CompressionType = 3
	CompressionZstd   CompressionType = 4
)

var (
	// ErrBatchTooShort indicates the input buffer is smaller than a valid RecordBatch header.
	ErrBatchTooShort = errors.New("batch: buffer shorter than header")
	// ErrInvalidMagic indicates a magic byte other than 2.
	ErrInvalidMagic = errors.New("batch: invalid magic byte")
	// ErrInvalidBatchLength indicates a malformed or mismatched BatchLength field.
	ErrInvalidBatchLength = errors.New("batch: invalid batch length")
	// ErrCorruptCRC indicates the computed CRC-32C does not match the header CRC.
	ErrCorruptCRC = errors.New("batch: corrupt CRC")
	// ErrInvalidRecordCount indicates a negative record count.
	ErrInvalidRecordCount = errors.New("batch: invalid record count")
	// ErrInvalidOffsetDelta indicates a negative offset delta.
	ErrInvalidOffsetDelta = errors.New("batch: invalid offset delta")
	// ErrUnsupportedCompression indicates record decoding was attempted on a compressed batch.
	ErrUnsupportedCompression = errors.New("batch: unsupported compression for record decoding")
	// ErrCorruptRecord indicates malformed varint or length framing inside a record.
	ErrCorruptRecord = errors.New("batch: corrupt record payload")
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// Header represents a key-value metadata header attached to a Record.
type Header struct {
	Key   string
	Value []byte
}

// Record represents an individual record inside a RecordBatch v2.
type Record struct {
	OffsetDelta    int32
	TimestampDelta int64
	Key            []byte
	Value          []byte
	Headers        []Header
}

// BatchHeader contains the fixed 61-byte metadata prefix of a RecordBatch v2.
type BatchHeader struct {
	BaseOffset           int64
	BatchLength          int32
	PartitionLeaderEpoch int32
	Magic                int8
	CRC                  uint32
	Attributes           int16
	LastOffsetDelta      int32
	BaseTimestamp        int64
	MaxTimestamp         int64
	ProducerID           int64
	ProducerEpoch        int16
	BaseSequence         int32
	RecordCount          int32
}

// Compression returns the compression codec encoded in Attributes bits 0..2.
func (h BatchHeader) Compression() CompressionType {
	return CompressionType(h.Attributes & 0x07)
}

// LastOffset returns the last logical offset contained in this batch.
func (h BatchHeader) LastOffset() int64 {
	return h.BaseOffset + int64(h.LastOffsetDelta)
}

// NextOffset returns the first logical offset immediately following this batch.
func (h BatchHeader) NextOffset() int64 {
	return h.BaseOffset + int64(h.LastOffsetDelta) + 1
}

// TotalSize returns the full byte size of this batch including BaseOffset and BatchLength.
func (h BatchHeader) TotalSize() int {
	return batchLengthPrefix + int(h.BatchLength)
}

// Batch represents a decoded Kafka RecordBatch v2.
type Batch struct {
	BaseOffset           int64
	PartitionLeaderEpoch int32
	Attributes           int16
	LastOffsetDelta      int32
	BaseTimestamp        int64
	MaxTimestamp         int64
	ProducerID           int64
	ProducerEpoch        int16
	BaseSequence         int32
	Records              []Record
}

// ComputeCRC computes the Castagnoli CRC-32C checksum over raw[21:].
func ComputeCRC(raw []byte) uint32 {
	if len(raw) < HeaderSize {
		return 0
	}
	return crc32.Checksum(raw[crcStartOffset:], castagnoliTable)
}

// ParseHeader parses and validates the fixed 61-byte RecordBatch v2 header without allocating.
func ParseHeader(raw []byte) (BatchHeader, error) {
	if len(raw) < HeaderSize {
		return BatchHeader{}, ErrBatchTooShort
	}

	magic := int8(raw[magicPos])
	if magic != MagicV2 {
		return BatchHeader{}, fmt.Errorf("%w: got %d", ErrInvalidMagic, magic)
	}

	batchLen := int32(binary.BigEndian.Uint32(raw[batchLengthPos : batchLengthPos+4]))
	if batchLen < MinBatchLength {
		return BatchHeader{}, fmt.Errorf("%w: %d < %d", ErrInvalidBatchLength, batchLen, MinBatchLength)
	}

	lastOffsetDelta := int32(binary.BigEndian.Uint32(raw[lastOffsetPos : lastOffsetPos+4]))
	if lastOffsetDelta < 0 {
		return BatchHeader{}, fmt.Errorf("%w: %d", ErrInvalidOffsetDelta, lastOffsetDelta)
	}

	recordCount := int32(binary.BigEndian.Uint32(raw[recordCountPos : recordCountPos+4]))
	if recordCount < 0 {
		return BatchHeader{}, fmt.Errorf("%w: %d", ErrInvalidRecordCount, recordCount)
	}

	return BatchHeader{
		BaseOffset:           int64(binary.BigEndian.Uint64(raw[baseOffsetPos : baseOffsetPos+8])),
		BatchLength:          batchLen,
		PartitionLeaderEpoch: int32(binary.BigEndian.Uint32(raw[leaderEpochPos : leaderEpochPos+4])),
		Magic:                magic,
		CRC:                  binary.BigEndian.Uint32(raw[crcPos : crcPos+4]),
		Attributes:           int16(binary.BigEndian.Uint16(raw[attributesPos : attributesPos+2])),
		LastOffsetDelta:      lastOffsetDelta,
		BaseTimestamp:        int64(binary.BigEndian.Uint64(raw[baseTimestampPos : baseTimestampPos+8])),
		MaxTimestamp:         int64(binary.BigEndian.Uint64(raw[maxTimestampPos : maxTimestampPos+8])),
		ProducerID:           int64(binary.BigEndian.Uint64(raw[producerIDPos : producerIDPos+8])),
		ProducerEpoch:        int16(binary.BigEndian.Uint16(raw[producerEpochPos : producerEpochPos+2])),
		BaseSequence:         int32(binary.BigEndian.Uint32(raw[baseSequencePos : baseSequencePos+4])),
		RecordCount:          recordCount,
	}, nil
}

// Validate checks header fields, exact frame length, and CRC-32C.
// It works on both uncompressed and compressed batches without inspecting inner records.
func Validate(raw []byte) error {
	hdr, err := ParseHeader(raw)
	if err != nil {
		return err
	}
	if int64(len(raw)) != batchLengthPrefix+int64(hdr.BatchLength) {
		return fmt.Errorf("%w: frame is %d bytes, expected %d", ErrInvalidBatchLength, len(raw), batchLengthPrefix+int64(hdr.BatchLength))
	}
	if ComputeCRC(raw) != hdr.CRC {
		return ErrCorruptCRC
	}
	return nil
}

// Stamp updates BaseOffset and PartitionLeaderEpoch in-place on raw without recomputing CRC.
func Stamp(raw []byte, baseOffset int64, leaderEpoch int32) error {
	if len(raw) < HeaderSize {
		return ErrBatchTooShort
	}
	binary.BigEndian.PutUint64(raw[baseOffsetPos:baseOffsetPos+8], uint64(baseOffset))
	binary.BigEndian.PutUint32(raw[leaderEpochPos:leaderEpochPos+4], uint32(leaderEpoch))
	return nil
}

// Encode serializes b into an uncompressed Kafka RecordBatch v2 byte slice.
func Encode(b *Batch) ([]byte, error) {
	if b == nil {
		return nil, errors.New("batch: nil batch")
	}
	if CompressionType(b.Attributes&0x07) != CompressionNone {
		return nil, ErrUnsupportedCompression
	}
	if b.LastOffsetDelta < 0 {
		return nil, ErrInvalidOffsetDelta
	}

	lastOffsetDelta := b.LastOffsetDelta
	estimated := HeaderSize + len(b.Records)*24
	buf := make([]byte, HeaderSize, estimated)

	var recBody []byte
	for i := range b.Records {
		rec := &b.Records[i]
		if rec.OffsetDelta < 0 {
			return nil, fmt.Errorf("%w: record %d has delta %d", ErrInvalidOffsetDelta, i, rec.OffsetDelta)
		}
		if rec.OffsetDelta > lastOffsetDelta {
			lastOffsetDelta = rec.OffsetDelta
		}

		recBody = recBody[:0]
		recBody = append(recBody, 0) // record attributes (int8)
		recBody = binary.AppendVarint(recBody, rec.TimestampDelta)
		recBody = binary.AppendVarint(recBody, int64(rec.OffsetDelta))
		recBody = appendVarBytes(recBody, rec.Key)
		recBody = appendVarBytes(recBody, rec.Value)
		recBody = binary.AppendVarint(recBody, int64(len(rec.Headers)))
		for _, h := range rec.Headers {
			recBody = binary.AppendVarint(recBody, int64(len(h.Key)))
			recBody = append(recBody, h.Key...)
			recBody = appendVarBytes(recBody, h.Value)
		}

		buf = binary.AppendVarint(buf, int64(len(recBody)))
		buf = append(buf, recBody...)
	}

	batchLength := int32(len(buf) - batchLengthPrefix)
	binary.BigEndian.PutUint64(buf[baseOffsetPos:baseOffsetPos+8], uint64(b.BaseOffset))
	binary.BigEndian.PutUint32(buf[batchLengthPos:batchLengthPos+4], uint32(batchLength))
	binary.BigEndian.PutUint32(buf[leaderEpochPos:leaderEpochPos+4], uint32(b.PartitionLeaderEpoch))
	buf[magicPos] = byte(MagicV2)
	binary.BigEndian.PutUint16(buf[attributesPos:attributesPos+2], uint16(b.Attributes))
	binary.BigEndian.PutUint32(buf[lastOffsetPos:lastOffsetPos+4], uint32(lastOffsetDelta))
	binary.BigEndian.PutUint64(buf[baseTimestampPos:baseTimestampPos+8], uint64(b.BaseTimestamp))
	binary.BigEndian.PutUint64(buf[maxTimestampPos:maxTimestampPos+8], uint64(b.MaxTimestamp))
	binary.BigEndian.PutUint64(buf[producerIDPos:producerIDPos+8], uint64(b.ProducerID))
	binary.BigEndian.PutUint16(buf[producerEpochPos:producerEpochPos+2], uint16(b.ProducerEpoch))
	binary.BigEndian.PutUint32(buf[baseSequencePos:baseSequencePos+4], uint32(b.BaseSequence))
	binary.BigEndian.PutUint32(buf[recordCountPos:recordCountPos+4], uint32(len(b.Records)))

	crc := ComputeCRC(buf)
	binary.BigEndian.PutUint32(buf[crcPos:crcPos+4], crc)
	return buf, nil
}

// Decode validates raw and decodes an uncompressed RecordBatch v2 into a Batch struct.
func Decode(raw []byte) (*Batch, error) {
	if err := Validate(raw); err != nil {
		return nil, err
	}
	hdr, err := ParseHeader(raw)
	if err != nil {
		return nil, err
	}
	if hdr.Compression() != CompressionNone {
		return nil, ErrUnsupportedCompression
	}

	payload := raw[HeaderSize:]
	// Guard allocation against malformed RecordCount claims; each record needs at least 1 byte.
	if int(hdr.RecordCount) > len(payload) {
		return nil, ErrCorruptRecord
	}

	records := make([]Record, 0, hdr.RecordCount)
	for i := int32(0); i < hdr.RecordCount; i++ {
		recLen, n := binary.Varint(payload)
		if n <= 0 || recLen < 0 || recLen > int64(len(payload)-n) {
			return nil, ErrCorruptRecord
		}
		payload = payload[n:]
		recData := payload[:recLen]
		payload = payload[recLen:]

		rec, err := decodeRecord(recData)
		if err != nil {
			return nil, err
		}
		records = append(records, rec)
	}

	if len(payload) != 0 {
		return nil, ErrCorruptRecord
	}

	return &Batch{
		BaseOffset:           hdr.BaseOffset,
		PartitionLeaderEpoch: hdr.PartitionLeaderEpoch,
		Attributes:           hdr.Attributes,
		LastOffsetDelta:      hdr.LastOffsetDelta,
		BaseTimestamp:        hdr.BaseTimestamp,
		MaxTimestamp:         hdr.MaxTimestamp,
		ProducerID:           hdr.ProducerID,
		ProducerEpoch:        hdr.ProducerEpoch,
		BaseSequence:         hdr.BaseSequence,
		Records:              records,
	}, nil
}

func decodeRecord(data []byte) (Record, error) {
	if len(data) < 1 {
		return Record{}, ErrCorruptRecord
	}
	// data[0] is record attributes (reserved).
	data = data[1:]

	tsDelta, n := binary.Varint(data)
	if n <= 0 {
		return Record{}, ErrCorruptRecord
	}
	data = data[n:]

	offDelta, n := binary.Varint(data)
	if n <= 0 || offDelta < 0 || offDelta > math.MaxInt32 {
		return Record{}, ErrCorruptRecord
	}
	data = data[n:]

	key, rest, err := readVarBytes(data)
	if err != nil {
		return Record{}, err
	}
	data = rest

	val, rest, err := readVarBytes(data)
	if err != nil {
		return Record{}, err
	}
	data = rest

	hdrCount, n := binary.Varint(data)
	if n <= 0 || hdrCount < 0 || hdrCount > int64(len(data)-n) {
		return Record{}, ErrCorruptRecord
	}
	data = data[n:]

	var headers []Header
	if hdrCount > 0 {
		headers = make([]Header, 0, hdrCount)
		for i := int64(0); i < hdrCount; i++ {
			kLen, kn := binary.Varint(data)
			if kn <= 0 || kLen < 0 || kLen > int64(len(data)-kn) {
				return Record{}, ErrCorruptRecord
			}
			data = data[kn:]
			hKey := string(data[:kLen])
			data = data[kLen:]

			hVal, rest, err := readVarBytes(data)
			if err != nil {
				return Record{}, err
			}
			data = rest
			headers = append(headers, Header{Key: hKey, Value: hVal})
		}
	}

	if len(data) != 0 {
		return Record{}, ErrCorruptRecord
	}

	return Record{
		OffsetDelta:    int32(offDelta),
		TimestampDelta: tsDelta,
		Key:            key,
		Value:          val,
		Headers:        headers,
	}, nil
}

func appendVarBytes(dst, src []byte) []byte {
	if src == nil {
		return binary.AppendVarint(dst, -1)
	}
	dst = binary.AppendVarint(dst, int64(len(src)))
	return append(dst, src...)
}

func readVarBytes(data []byte) ([]byte, []byte, error) {
	length, n := binary.Varint(data)
	if n <= 0 || length < -1 {
		return nil, nil, ErrCorruptRecord
	}
	data = data[n:]
	if length == -1 {
		return nil, data, nil
	}
	if length > int64(len(data)) {
		return nil, nil, ErrCorruptRecord
	}
	out := make([]byte, length)
	copy(out, data[:length])
	return out, data[length:], nil
}
