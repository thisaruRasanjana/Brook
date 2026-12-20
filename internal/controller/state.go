package controller

import "sort"

// BrokerInfo describes a registered broker in cluster metadata.
type BrokerInfo struct {
	NodeID int32
	Host   string
	Port   int32
	Epoch  int64
	Fenced bool
}

// PartitionInfo describes a partition's replicas, leader, ISR, and epoch.
type PartitionInfo struct {
	ID          int32
	Replicas    []int32
	Leader      int32
	ISR         []int32
	LeaderEpoch int32
}

// TopicInfo describes a topic and all of its partitions.
type TopicInfo struct {
	Name       string
	Partitions map[int32]PartitionInfo
}

// MetadataImage is a point-in-time snapshot of the cluster metadata state machine.
type MetadataImage struct {
	Offset  uint64
	Brokers map[int32]BrokerInfo
	Topics  map[string]TopicInfo
}

func newMetadataImage() MetadataImage {
	return MetadataImage{
		Brokers: make(map[int32]BrokerInfo),
		Topics:  make(map[string]TopicInfo),
	}
}

// Clone returns a deep copy of the MetadataImage safe for concurrent reading.
func (img MetadataImage) Clone() MetadataImage {
	out := MetadataImage{
		Offset:  img.Offset,
		Brokers: make(map[int32]BrokerInfo, len(img.Brokers)),
		Topics:  make(map[string]TopicInfo, len(img.Topics)),
	}
	for id, b := range img.Brokers {
		out.Brokers[id] = b
	}
	for name, t := range img.Topics {
		parts := make(map[int32]PartitionInfo, len(t.Partitions))
		for pid, p := range t.Partitions {
			parts[pid] = PartitionInfo{
				ID:          p.ID,
				Replicas:    append([]int32(nil), p.Replicas...),
				Leader:      p.Leader,
				ISR:         append([]int32(nil), p.ISR...),
				LeaderEpoch: p.LeaderEpoch,
			}
		}
		out.Topics[name] = TopicInfo{Name: name, Partitions: parts}
	}
	return out
}

// Apply deterministically applies a committed Raft log command to the image.
func (img *MetadataImage) Apply(index uint64, cmd Command) {
	if index > img.Offset {
		img.Offset = index
	}
	switch cmd.Type {
	case cmdTypeRegisterBroker:
		if cmd.RegisterBroker != nil {
			img.applyRegisterBroker(*cmd.RegisterBroker)
		}
	case cmdTypeFenceBroker:
		if cmd.FenceBroker != nil {
			img.applyFenceBroker(*cmd.FenceBroker)
		}
	case cmdTypeCreateTopic:
		if cmd.CreateTopic != nil {
			img.applyCreateTopic(*cmd.CreateTopic)
		}
	case cmdTypeAlterPartition:
		if cmd.AlterPartition != nil {
			img.applyAlterPartition(*cmd.AlterPartition)
		}
	}
}

func (img *MetadataImage) applyRegisterBroker(c CmdRegisterBroker) {
	img.Brokers[c.NodeID] = BrokerInfo{
		NodeID: c.NodeID,
		Host:   c.Host,
		Port:   c.Port,
		Epoch:  c.Epoch,
		Fenced: false,
	}

	// If any partition currently has no leader (Leader == -1) and this broker is in ISR, elect it.
	topicNames := make([]string, 0, len(img.Topics))
	for name := range img.Topics {
		topicNames = append(topicNames, name)
	}
	sort.Strings(topicNames)

	for _, name := range topicNames {
		t := img.Topics[name]
		changed := false
		for pid, p := range t.Partitions {
			if p.Leader == -1 && containsNode(p.ISR, c.NodeID) {
				p.Leader = c.NodeID
				p.LeaderEpoch++
				t.Partitions[pid] = p
				changed = true
			}
		}
		if changed {
			img.Topics[name] = t
		}
	}
}

func (img *MetadataImage) applyFenceBroker(c CmdFenceBroker) {
	b, ok := img.Brokers[c.NodeID]
	if !ok {
		return
	}
	if b.Fenced {
		return
	}
	b.Fenced = true
	img.Brokers[c.NodeID] = b

	// Reelect leader from surviving ISR replicas for every partition led by c.NodeID.
	// Unclean leader election is disabled: if no unfenced ISR replica remains, Leader becomes -1.
	for name, t := range img.Topics {
		changed := false
		for pid, p := range t.Partitions {
			if p.Leader == c.NodeID {
				newLeader := int32(-1)
				for _, r := range p.ISR {
					if r == c.NodeID {
						continue
					}
					if rb, exists := img.Brokers[r]; exists && !rb.Fenced {
						newLeader = r
						break
					}
				}
				p.Leader = newLeader
				p.LeaderEpoch++
				t.Partitions[pid] = p
				changed = true
			}
		}
		if changed {
			img.Topics[name] = t
		}
	}
}

func (img *MetadataImage) applyCreateTopic(c CmdCreateTopic) {
	if _, exists := img.Topics[c.Name]; exists {
		return
	}
	parts := make(map[int32]PartitionInfo, len(c.Partitions))
	for pid, reps := range c.Partitions {
		leader := int32(-1)
		for _, r := range reps {
			if b, ok := img.Brokers[r]; !ok || !b.Fenced {
				leader = r
				break
			}
		}
		parts[pid] = PartitionInfo{
			ID:          pid,
			Replicas:    append([]int32(nil), reps...),
			Leader:      leader,
			ISR:         append([]int32(nil), reps...),
			LeaderEpoch: 1,
		}
	}
	img.Topics[c.Name] = TopicInfo{
		Name:       c.Name,
		Partitions: parts,
	}
}

func (img *MetadataImage) applyAlterPartition(c CmdAlterPartition) {
	t, ok := img.Topics[c.Topic]
	if !ok {
		return
	}
	p, ok := t.Partitions[c.Partition]
	if !ok || p.LeaderEpoch != c.LeaderEpoch {
		return
	}
	if len(c.NewISR) > 0 {
		p.ISR = append([]int32(nil), c.NewISR...)
	}
	if c.NewLeader != 0 && c.NewLeader != p.Leader {
		p.Leader = c.NewLeader
		p.LeaderEpoch++
	}
	t.Partitions[c.Partition] = p
	img.Topics[c.Topic] = t
}

func containsNode(nodes []int32, id int32) bool {
	for _, n := range nodes {
		if n == id {
			return true
		}
	}
	return false
}
