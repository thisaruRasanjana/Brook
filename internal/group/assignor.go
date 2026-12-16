// Package group implements the consumer group coordinator state machine and partition assignment.
package group

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
)

// Subscription describes the topics a consumer group member is subscribed to.
type Subscription struct {
	Topics []string
}

// AssignedTopic pairs a topic name with the partition IDs assigned to a member.
type AssignedTopic struct {
	Topic      string
	Partitions []int32
}

// Assignment holds all topic-partition assignments for one consumer group member.
type Assignment struct {
	Topics []AssignedTopic
}

// EncodeSubscription serializes a Subscription into big-endian metadata bytes.
func EncodeSubscription(s Subscription) []byte {
	var buf []byte
	buf = binary.BigEndian.AppendUint16(buf, 1) // version 1
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(s.Topics)))
	for _, t := range s.Topics {
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(t)))
		buf = append(buf, t...)
	}
	return buf
}

// DecodeSubscription deserializes Subscription metadata bytes.
func DecodeSubscription(raw []byte) (Subscription, error) {
	if len(raw) < 6 {
		return Subscription{}, errors.New("group: subscription shorter than 6 bytes")
	}
	ver := binary.BigEndian.Uint16(raw[0:2])
	if ver != 1 {
		return Subscription{}, fmt.Errorf("group: unsupported subscription version %d", ver)
	}
	count := int(binary.BigEndian.Uint32(raw[2:6]))
	pos := 6
	if count < 0 || count*2 > len(raw)-pos {
		return Subscription{}, errors.New("group: invalid subscription topic count")
	}
	topics := make([]string, count)
	for i := 0; i < count; i++ {
		if pos+2 > len(raw) {
			return Subscription{}, errors.New("group: truncated subscription topic length")
		}
		n := int(binary.BigEndian.Uint16(raw[pos : pos+2]))
		pos += 2
		if n < 0 || pos+n > len(raw) {
			return Subscription{}, errors.New("group: truncated subscription topic name")
		}
		topics[i] = string(raw[pos : pos+n])
		pos += n
	}
	return Subscription{Topics: topics}, nil
}

// EncodeAssignment serializes an Assignment into big-endian bytes for SyncGroup.
func EncodeAssignment(a Assignment) []byte {
	var buf []byte
	buf = binary.BigEndian.AppendUint16(buf, 1) // version 1
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(a.Topics)))
	for _, t := range a.Topics {
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(t.Topic)))
		buf = append(buf, t.Topic...)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(t.Partitions)))
		for _, p := range t.Partitions {
			buf = binary.BigEndian.AppendUint32(buf, uint32(p))
		}
	}
	return buf
}

// DecodeAssignment deserializes SyncGroup assignment bytes.
func DecodeAssignment(raw []byte) (Assignment, error) {
	if len(raw) == 0 {
		return Assignment{}, nil
	}
	if len(raw) < 6 {
		return Assignment{}, errors.New("group: assignment shorter than 6 bytes")
	}
	ver := binary.BigEndian.Uint16(raw[0:2])
	if ver != 1 {
		return Assignment{}, fmt.Errorf("group: unsupported assignment version %d", ver)
	}
	tCount := int(binary.BigEndian.Uint32(raw[2:6]))
	pos := 6
	if tCount < 0 || tCount*6 > len(raw)-pos {
		return Assignment{}, errors.New("group: invalid assignment topic count")
	}
	topics := make([]AssignedTopic, tCount)
	for i := 0; i < tCount; i++ {
		if pos+2 > len(raw) {
			return Assignment{}, errors.New("group: truncated assignment topic length")
		}
		tLen := int(binary.BigEndian.Uint16(raw[pos : pos+2]))
		pos += 2
		if tLen < 0 || pos+tLen+4 > len(raw) {
			return Assignment{}, errors.New("group: truncated assignment topic")
		}
		topic := string(raw[pos : pos+tLen])
		pos += tLen
		pCount := int(binary.BigEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if pCount < 0 || pCount*4 > len(raw)-pos {
			return Assignment{}, errors.New("group: invalid assignment partition count")
		}
		parts := make([]int32, pCount)
		for j := 0; j < pCount; j++ {
			parts[j] = int32(binary.BigEndian.Uint32(raw[pos : pos+4]))
			pos += 4
		}
		topics[i] = AssignedTopic{Topic: topic, Partitions: parts}
	}
	return Assignment{Topics: topics}, nil
}

// Assignor distributes topic partitions across subscribed consumer group members.
type Assignor interface {
	Name() string
	Assign(subs map[string]Subscription, topicPartitions map[string][]int32) map[string]Assignment
}

// RangeAssignor implements Kafka's per-topic range partition assignment strategy.
type RangeAssignor struct{}

func (RangeAssignor) Name() string { return "range" }

func (RangeAssignor) Assign(subs map[string]Subscription, topicPartitions map[string][]int32) map[string]Assignment {
	out := make(map[string]Assignment, len(subs))
	for memberID := range subs {
		out[memberID] = Assignment{}
	}

	// Build topic -> sorted subscribed member IDs.
	topicMembers := make(map[string][]string)
	for memberID, sub := range subs {
		seen := make(map[string]struct{}, len(sub.Topics))
		for _, t := range sub.Topics {
			if _, ok := seen[t]; ok {
				continue
			}
			seen[t] = struct{}{}
			topicMembers[t] = append(topicMembers[t], memberID)
		}
	}

	topics := make([]string, 0, len(topicMembers))
	for t := range topicMembers {
		topics = append(topics, t)
	}
	sort.Strings(topics)

	for _, t := range topics {
		members := topicMembers[t]
		sort.Strings(members)

		rawParts := topicPartitions[t]
		if len(rawParts) == 0 || len(members) == 0 {
			continue
		}
		parts := append([]int32(nil), rawParts...)
		sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })

		n := len(parts)
		m := len(members)
		quotient := n / m
		remainder := n % m

		pos := 0
		for i, memberID := range members {
			count := quotient
			if i < remainder {
				count++
			}
			if count == 0 {
				continue
			}
			assigned := append([]int32(nil), parts[pos:pos+count]...)
			pos += count
			a := out[memberID]
			a.Topics = append(a.Topics, AssignedTopic{Topic: t, Partitions: assigned})
			out[memberID] = a
		}
	}

	return out
}

// RoundRobinAssignor distributes all subscribed (topic, partition) pairs in sorted round-robin order.
type RoundRobinAssignor struct{}

func (RoundRobinAssignor) Name() string { return "roundrobin" }

func (RoundRobinAssignor) Assign(subs map[string]Subscription, topicPartitions map[string][]int32) map[string]Assignment {
	out := make(map[string]Assignment, len(subs))
	if len(subs) == 0 {
		return out
	}

	members := make([]string, 0, len(subs))
	memberTopics := make(map[string]map[string]struct{}, len(subs))
	allTopicsSet := make(map[string]struct{})
	for memberID, sub := range subs {
		out[memberID] = Assignment{}
		members = append(members, memberID)
		set := make(map[string]struct{}, len(sub.Topics))
		for _, t := range sub.Topics {
			set[t] = struct{}{}
			allTopicsSet[t] = struct{}{}
		}
		memberTopics[memberID] = set
	}
	sort.Strings(members)

	allTopics := make([]string, 0, len(allTopicsSet))
	for t := range allTopicsSet {
		allTopics = append(allTopics, t)
	}
	sort.Strings(allTopics)

	type tp struct {
		topic string
		part  int32
	}
	var pairs []tp
	for _, t := range allTopics {
		parts := append([]int32(nil), topicPartitions[t]...)
		sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
		for _, p := range parts {
			pairs = append(pairs, tp{topic: t, part: p})
		}
	}

	perMember := make(map[string]map[string][]int32, len(members))
	for _, m := range members {
		perMember[m] = make(map[string][]int32)
	}

	cursor := 0
	for _, pair := range pairs {
		for checked := 0; checked < len(members); checked++ {
			m := members[(cursor+checked)%len(members)]
			if _, ok := memberTopics[m][pair.topic]; ok {
				perMember[m][pair.topic] = append(perMember[m][pair.topic], pair.part)
				cursor = (cursor + checked + 1) % len(members)
				break
			}
		}
	}

	for _, m := range members {
		var assigned []AssignedTopic
		for _, t := range allTopics {
			if parts := perMember[m][t]; len(parts) > 0 {
				assigned = append(assigned, AssignedTopic{Topic: t, Partitions: parts})
			}
		}
		out[m] = Assignment{Topics: assigned}
	}

	return out
}

// LookupAssignor returns the built-in Assignor for name ("range" or "roundrobin").
func LookupAssignor(name string) (Assignor, bool) {
	switch name {
	case "", "range":
		return RangeAssignor{}, true
	case "roundrobin":
		return RoundRobinAssignor{}, true
	default:
		return nil, false
	}
}
