package controller

import (
	"encoding/json"
	"fmt"
)

type commandType string

const (
	cmdTypeRegisterBroker commandType = "register_broker"
	cmdTypeFenceBroker    commandType = "fence_broker"
	cmdTypeCreateTopic    commandType = "create_topic"
	cmdTypeAlterPartition commandType = "alter_partition"
)

// Command is the Raft-replicated metadata log payload.
type Command struct {
	Type           commandType        `json:"type"`
	RegisterBroker *CmdRegisterBroker `json:"register_broker,omitempty"`
	FenceBroker    *CmdFenceBroker    `json:"fence_broker,omitempty"`
	CreateTopic    *CmdCreateTopic    `json:"create_topic,omitempty"`
	AlterPartition *CmdAlterPartition `json:"alter_partition,omitempty"`
}

// CmdRegisterBroker registers or unfences a broker endpoint in cluster metadata.
type CmdRegisterBroker struct {
	NodeID int32  `json:"node_id"`
	Host   string `json:"host"`
	Port   int32  `json:"port"`
	Epoch  int64  `json:"epoch"`
}

// CmdFenceBroker marks a broker fenced and triggers leader reelection from ISR.
type CmdFenceBroker struct {
	NodeID int32 `json:"node_id"`
}

// CmdCreateTopic creates a topic with explicit per-partition replica assignments.
type CmdCreateTopic struct {
	Name       string            `json:"name"`
	Partitions map[int32][]int32 `json:"partitions"`
}

// CmdAlterPartition updates ISR and/or leader for a partition if LeaderEpoch matches.
type CmdAlterPartition struct {
	Topic       string  `json:"topic"`
	Partition   int32   `json:"partition"`
	LeaderEpoch int32   `json:"leader_epoch"`
	NewLeader   int32   `json:"new_leader"`
	NewISR      []int32 `json:"new_isr"`
}

func encodeCommand(cmd Command) ([]byte, error) {
	return json.Marshal(cmd)
}

func decodeCommand(raw []byte) (Command, error) {
	var cmd Command
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return Command{}, fmt.Errorf("controller: decode command: %w", err)
	}
	return cmd, nil
}
