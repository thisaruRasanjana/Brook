package batch_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/brook/internal/batch"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	tests := []struct {
		name  string
		input batch.Batch
	}{
		{
			name: "empty records",
			input: batch.Batch{
				BaseOffset:           100,
				PartitionLeaderEpoch: 3,
				BaseTimestamp:        1700000000000,
				MaxTimestamp:         1700000000000,
				ProducerID:           -1,
				ProducerEpoch:        -1,
				BaseSequence:         -1,
				Records:              []batch.Record{},
			},
		},
		{
			name: "single record nil key and tombstone value",
			input: batch.Batch{
				BaseOffset:           0,
				PartitionLeaderEpoch: 0,
				BaseTimestamp:        1700000000123,
				MaxTimestamp:         1700000000123,
				ProducerID:           -1,
				ProducerEpoch:        -1,
				BaseSequence:         -1,
				Records: []batch.Record{
					{
						OffsetDelta:    0,
						TimestampDelta: 0,
						Key:            nil,
						Value:          nil,
					},
				},
			},
		},
		{
			name: "empty non-nil slices vs nil",
			input: batch.Batch{
				BaseOffset:           42,
				PartitionLeaderEpoch: 7,
				LastOffsetDelta:      1,
				BaseTimestamp:        1700000001000,
				MaxTimestamp:         1700000001500,
				ProducerID:           99,
				ProducerEpoch:        2,
				BaseSequence:         15,
				Records: []batch.Record{
					{
						OffsetDelta:    0,
						TimestampDelta: 0,
						Key:            []byte{},
						Value:          []byte("hello"),
						Headers: []batch.Header{
							{Key: "k1", Value: []byte("v1")},
							{Key: "k-nil", Value: nil},
							{Key: "k-empty", Value: []byte{}},
						},
					},
					{
						OffsetDelta:    1,
						TimestampDelta: -25, // negative timestamp delta allowed
						Key:            []byte("key-2"),
						Value:          []byte{},
					},
				},
			},
		},
		{
			name: "large payload multi-record",
			input: batch.Batch{
				BaseOffset:           123456789,
				PartitionLeaderEpoch: 11,
				LastOffsetDelta:      2,
				BaseTimestamp:        1700000005000,
				MaxTimestamp:         1700000009000,
				ProducerID:           -1,
				ProducerEpoch:        -1,
				BaseSequence:         -1,
				Records: []batch.Record{
					{OffsetDelta: 0, TimestampDelta: 0, Key: []byte("k0"), Value: bytes.Repeat([]byte("a"), 4096)},
					{OffsetDelta: 1, TimestampDelta: 1000, Key: nil, Value: bytes.Repeat([]byte("b"), 8192)},
					{OffsetDelta: 2, TimestampDelta: 4000, Key: []byte("k2"), Value: []byte("tail")},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := batch.Encode(&tc.input)
			if err != nil {
				t.Fatalf("Encode failed: %v", err)
			}

			if err := batch.Validate(raw); err != nil {
				t.Fatalf("Validate failed: %v", err)
			}

			got, err := batch.Decode(raw)
			if err != nil {
				t.Fatalf("Decode failed: %v", err)
			}

			if !reflect.DeepEqual(*got, tc.input) {
				t.Fatalf("round-trip mismatch:\n got: %+v\nwant: %+v", *got, tc.input)
			}

			hdr, err := batch.ParseHeader(raw)
			if err != nil {
				t.Fatalf("ParseHeader failed: %v", err)
			}
			if hdr.TotalSize() != len(raw) {
				t.Fatalf("TotalSize()=%d, len(raw)=%d", hdr.TotalSize(), len(raw))
			}
			if hdr.NextOffset() != tc.input.BaseOffset+int64(tc.input.LastOffsetDelta)+1 {
				t.Fatalf("unexpected NextOffset=%d", hdr.NextOffset())
			}
		})
	}
}

func TestStampPreservesCRC(t *testing.T) {
	b := &batch.Batch{
		BaseOffset:           0,
		PartitionLeaderEpoch: 0,
		LastOffsetDelta:      1,
		BaseTimestamp:        1700000000000,
		MaxTimestamp:         1700000000010,
		ProducerID:           -1,
		ProducerEpoch:        -1,
		BaseSequence:         -1,
		Records: []batch.Record{
			{OffsetDelta: 0, TimestampDelta: 0, Key: []byte("a"), Value: []byte("1")},
			{OffsetDelta: 1, TimestampDelta: 10, Key: []byte("b"), Value: []byte("2")},
		},
	}

	raw, err := batch.Encode(b)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	origCRC := binary.BigEndian.Uint32(raw[17:21])

	if err := batch.Stamp(raw, 5000, 9); err != nil {
		t.Fatalf("Stamp failed: %v", err)
	}

	if err := batch.Validate(raw); err != nil {
		t.Fatalf("Validate after Stamp failed: %v", err)
	}

	newCRC := binary.BigEndian.Uint32(raw[17:21])
	if newCRC != origCRC {
		t.Fatalf("CRC changed after Stamp: %x != %x", newCRC, origCRC)
	}

	decoded, err := batch.Decode(raw)
	if err != nil {
		t.Fatalf("Decode after Stamp failed: %v", err)
	}
	if decoded.BaseOffset != 5000 || decoded.PartitionLeaderEpoch != 9 {
		t.Fatalf("expected BaseOffset=5000 Epoch=9, got %d %d", decoded.BaseOffset, decoded.PartitionLeaderEpoch)
	}
}

func TestCorruptCRCDetected(t *testing.T) {
	raw, err := batch.Encode(&batch.Batch{
		BaseTimestamp: 1700000000000,
		MaxTimestamp:  1700000000000,
		Records: []batch.Record{
			{OffsetDelta: 0, Key: []byte("k"), Value: []byte("payload")},
		},
	})
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	// Flip every byte position in the CRC-covered region (bytes 21..end) and verify detection.
	for i := 21; i < len(raw); i++ {
		corrupted := append([]byte(nil), raw...)
		corrupted[i] ^= 0x01
		err := batch.Validate(corrupted)
		if !errors.Is(err, batch.ErrCorruptCRC) {
			t.Fatalf("byte %d flip: expected ErrCorruptCRC, got %v", i, err)
		}
	}
}

func TestTruncatedAndMalformedBatches(t *testing.T) {
	raw, err := batch.Encode(&batch.Batch{
		Records: []batch.Record{
			{OffsetDelta: 0, Key: []byte("k"), Value: []byte("v")},
		},
	})
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	for n := 0; n < len(raw); n++ {
		if err := batch.Validate(raw[:n]); err == nil {
			t.Fatalf("expected error for truncated slice of length %d", n)
		}
		if _, err := batch.Decode(raw[:n]); err == nil {
			t.Fatalf("expected Decode error for truncated slice of length %d", n)
		}
	}

	// Wrong magic byte.
	badMagic := append([]byte(nil), raw...)
	badMagic[16] = 1
	if err := batch.Validate(badMagic); !errors.Is(err, batch.ErrInvalidMagic) {
		t.Fatalf("expected ErrInvalidMagic, got %v", err)
	}
}

func TestCompressedBatchValidatePassThrough(t *testing.T) {
	// Construct a synthetic compressed batch (Attributes=1 -> gzip) with opaque payload.
	payload := []byte("compressed-opaque-bytes")
	raw := make([]byte, batch.HeaderSize+len(payload))
	binary.BigEndian.PutUint32(raw[8:12], uint32(batch.MinBatchLength+len(payload)))
	raw[16] = byte(batch.MagicV2)
	binary.BigEndian.PutUint16(raw[21:23], 1) // gzip compression
	binary.BigEndian.PutUint32(raw[57:61], 5) // 5 inner records
	copy(raw[batch.HeaderSize:], payload)
	binary.BigEndian.PutUint32(raw[17:21], batch.ComputeCRC(raw))

	if err := batch.Validate(raw); err != nil {
		t.Fatalf("Validate should succeed for compressed batch: %v", err)
	}
	hdr, err := batch.ParseHeader(raw)
	if err != nil {
		t.Fatalf("ParseHeader failed: %v", err)
	}
	if hdr.Compression() != batch.CompressionGzip || hdr.RecordCount != 5 {
		t.Fatalf("unexpected header: %+v", hdr)
	}
	if _, err := batch.Decode(raw); !errors.Is(err, batch.ErrUnsupportedCompression) {
		t.Fatalf("Decode on compressed batch: expected ErrUnsupportedCompression, got %v", err)
	}
}

func FuzzDecode(f *testing.F) {
	raw, err := batch.Encode(&batch.Batch{
		BaseOffset: 10,
		Records: []batch.Record{
			{
				OffsetDelta:    0,
				TimestampDelta: 5,
				Key:            []byte("key"),
				Value:          []byte("value"),
				Headers:        []batch.Header{{Key: "h", Value: []byte("v")}},
			},
		},
	})
	if err == nil {
		f.Add(raw)
	}
	f.Add([]byte{})
	f.Add(make([]byte, batch.HeaderSize))

	f.Fuzz(func(t *testing.T, data []byte) {
		_ = batch.Validate(data)
		_, _ = batch.ParseHeader(data)
		b, err := batch.Decode(data)
		if err == nil {
			reencoded, err := batch.Encode(b)
			if err != nil {
				t.Fatalf("re-encode failed after successful Decode: %v", err)
			}
			if err := batch.Validate(reencoded); err != nil {
				t.Fatalf("re-encoded batch failed Validate: %v", err)
			}
		}
	})
}
