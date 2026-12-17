package group

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/log"
)

// OffsetsTopicName is the internal topic storing committed consumer group offsets.
const OffsetsTopicName = "__consumer_offsets"

const offsetRecordVersion uint16 = 1

// PartitionForGroup deterministically maps groupID to a __consumer_offsets partition.
func PartitionForGroup(groupID string, numPartitions int32) int32 {
	if numPartitions <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(groupID))
	pos := int32(h.Sum32() & 0x7fffffff)
	return pos % numPartitions
}

type offsetKey struct {
	groupID   string
	topic     string
	partition int32
}

type offsetEntry struct {
	offset   int64
	metadata string
}

type offsetStore struct {
	mu            sync.RWMutex
	logs          []*log.Log
	numPartitions int32
	offsets       map[offsetKey]offsetEntry
}

func newOffsetStore(logs []*log.Log) (*offsetStore, error) {
	if len(logs) == 0 {
		return nil, errors.New("group: offsetStore requires at least 1 __consumer_offsets partition")
	}
	s := &offsetStore{
		logs:          logs,
		numPartitions: int32(len(logs)),
		offsets:       make(map[offsetKey]offsetEntry),
	}
	if err := s.replay(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *offsetStore) replay() error {
	for pid, pl := range s.logs {
		if pl == nil {
			return fmt.Errorf("group: nil log for %s-%d", OffsetsTopicName, pid)
		}
		cur := pl.LogStartOffset()
		leo := pl.LEO()
		for cur < leo {
			res, err := pl.Read(cur, 1024*1024)
			if err != nil {
				return fmt.Errorf("group: replay %s-%d at %d: %w", OffsetsTopicName, pid, cur, err)
			}
			if len(res.Batches) == 0 {
				break
			}
			for _, raw := range res.Batches {
				b, err := batch.Decode(raw)
				if err != nil {
					return fmt.Errorf("group: decode %s-%d batch: %w", OffsetsTopicName, pid, err)
				}
				for _, rec := range b.Records {
					k, okK, err := decodeOffsetKey(rec.Key)
					if err != nil {
						return fmt.Errorf("group: decode offset key in %s-%d: %w", OffsetsTopicName, pid, err)
					}
					if !okK {
						continue
					}
					if rec.Value == nil {
						delete(s.offsets, k)
						continue
					}
					v, err := decodeOffsetValue(rec.Value)
					if err != nil {
						return fmt.Errorf("group: decode offset value in %s-%d: %w", OffsetsTopicName, pid, err)
					}
					s.offsets[k] = v
				}
			}
			cur = res.NextOffset
		}
	}
	return nil
}

func (s *offsetStore) commit(groupID string, topics []api.OffsetCommitTopic) ([]api.OffsetCommitTopicResult, error) {
	now := time.Now().UnixMilli()
	var records []batch.Record
	type pendingUpdate struct {
		key   offsetKey
		entry offsetEntry
	}
	var updates []pendingUpdate

	results := make([]api.OffsetCommitTopicResult, len(topics))
	for ti, t := range topics {
		tRes := api.OffsetCommitTopicResult{
			Topic:      t.Topic,
			Partitions: make([]api.OffsetCommitPartitionResult, len(t.Partitions)),
		}
		for pi, p := range t.Partitions {
			key := offsetKey{groupID: groupID, topic: t.Topic, partition: p.Partition}
			entry := offsetEntry{offset: p.Offset, metadata: p.Metadata}
			records = append(records, batch.Record{
				OffsetDelta:    int32(len(records)),
				TimestampDelta: 0,
				Key:            encodeOffsetKey(key),
				Value:          encodeOffsetValue(entry, now),
			})
			updates = append(updates, pendingUpdate{key: key, entry: entry})
			tRes.Partitions[pi] = api.OffsetCommitPartitionResult{
				Partition: p.Partition,
				ErrorCode: api.ErrNone,
			}
		}
		results[ti] = tRes
	}

	if len(records) == 0 {
		return results, nil
	}

	raw, err := batch.Encode(&batch.Batch{
		LastOffsetDelta: int32(len(records) - 1),
		BaseTimestamp:   now,
		MaxTimestamp:    now,
		ProducerID:      -1,
		ProducerEpoch:   -1,
		BaseSequence:    -1,
		Records:         records,
	})
	if err != nil {
		return nil, err
	}

	pid := PartitionForGroup(groupID, s.numPartitions)
	if _, err := s.logs[pid].Append(raw); err != nil {
		return nil, err
	}

	s.mu.Lock()
	for _, u := range updates {
		s.offsets[u.key] = u.entry
	}
	s.mu.Unlock()

	return results, nil
}

func (s *offsetStore) fetch(groupID string, topics []api.OffsetFetchTopic) []api.OffsetFetchTopicResult {
	s.mu.RLock()
	defer s.mu.RUnlock()

	results := make([]api.OffsetFetchTopicResult, len(topics))
	for ti, t := range topics {
		tRes := api.OffsetFetchTopicResult{
			Topic:      t.Topic,
			Partitions: make([]api.OffsetFetchPartitionResult, len(t.Partitions)),
		}
		for pi, pid := range t.Partitions {
			entry, ok := s.offsets[offsetKey{groupID: groupID, topic: t.Topic, partition: pid}]
			if !ok {
				tRes.Partitions[pi] = api.OffsetFetchPartitionResult{
					Partition: pid,
					Offset:    -1,
					ErrorCode: api.ErrNone,
				}
				continue
			}
			tRes.Partitions[pi] = api.OffsetFetchPartitionResult{
				Partition: pid,
				Offset:    entry.offset,
				Metadata:  entry.metadata,
				ErrorCode: api.ErrNone,
			}
		}
		results[ti] = tRes
	}
	return results
}

// CommittedOffsetSnapshot represents one committed offset entry in memory.
type CommittedOffsetSnapshot struct {
	Group     string
	Topic     string
	Partition int32
	Offset    int64
}

func (s *offsetStore) snapshot() []CommittedOffsetSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]CommittedOffsetSnapshot, 0, len(s.offsets))
	for k, v := range s.offsets {
		out = append(out, CommittedOffsetSnapshot{
			Group:     k.groupID,
			Topic:     k.topic,
			Partition: k.partition,
			Offset:    v.offset,
		})
	}
	return out
}

func encodeOffsetKey(k offsetKey) []byte {
	var buf []byte
	buf = binary.BigEndian.AppendUint16(buf, offsetRecordVersion)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(k.groupID)))
	buf = append(buf, k.groupID...)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(k.topic)))
	buf = append(buf, k.topic...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(k.partition))
	return buf
}

func decodeOffsetKey(raw []byte) (offsetKey, bool, error) {
	if len(raw) < 2 {
		return offsetKey{}, false, errors.New("offset key shorter than 2 bytes")
	}
	ver := binary.BigEndian.Uint16(raw[0:2])
	if ver != offsetRecordVersion {
		return offsetKey{}, false, nil
	}
	pos := 2
	if pos+2 > len(raw) {
		return offsetKey{}, false, errors.New("truncated group length")
	}
	gLen := int(binary.BigEndian.Uint16(raw[pos : pos+2]))
	pos += 2
	if pos+gLen+2 > len(raw) {
		return offsetKey{}, false, errors.New("truncated group id")
	}
	groupID := string(raw[pos : pos+gLen])
	pos += gLen

	tLen := int(binary.BigEndian.Uint16(raw[pos : pos+2]))
	pos += 2
	if pos+tLen+4 > len(raw) {
		return offsetKey{}, false, errors.New("truncated topic")
	}
	topic := string(raw[pos : pos+tLen])
	pos += tLen

	pid := int32(binary.BigEndian.Uint32(raw[pos : pos+4]))
	return offsetKey{groupID: groupID, topic: topic, partition: pid}, true, nil
}

func encodeOffsetValue(v offsetEntry, tsMs int64) []byte {
	var buf []byte
	buf = binary.BigEndian.AppendUint16(buf, offsetRecordVersion)
	buf = binary.BigEndian.AppendUint64(buf, uint64(v.offset))
	buf = binary.BigEndian.AppendUint64(buf, uint64(tsMs))
	if v.metadata == "" {
		buf = binary.BigEndian.AppendUint16(buf, uint16(0xffff)) // -1
	} else {
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(v.metadata)))
		buf = append(buf, v.metadata...)
	}
	return buf
}

func decodeOffsetValue(raw []byte) (offsetEntry, error) {
	if len(raw) < 20 {
		return offsetEntry{}, errors.New("offset value shorter than 20 bytes")
	}
	ver := binary.BigEndian.Uint16(raw[0:2])
	if ver != offsetRecordVersion {
		return offsetEntry{}, fmt.Errorf("unsupported offset value version %d", ver)
	}
	off := int64(binary.BigEndian.Uint64(raw[2:10]))
	mLen := int16(binary.BigEndian.Uint16(raw[18:20]))
	var meta string
	if mLen >= 0 {
		if 20+int(mLen) > len(raw) {
			return offsetEntry{}, errors.New("truncated offset metadata")
		}
		meta = string(raw[20 : 20+int(mLen)])
	}
	return offsetEntry{offset: off, metadata: meta}, nil
}
