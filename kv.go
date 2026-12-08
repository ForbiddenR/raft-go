package main

import (
	"encoding/json/v2"
	"fmt"
)

type KVState struct {
	kv map[string]string
}

func NewKVState() *KVState {
	return &KVState{
		kv: make(map[string]string),
	}
}

func (s *KVState) Apply(cmd KVCommand) (KVResult, error) {
	switch cmd.Kind {
	case "put":
		s.kv[cmd.Key] = cmd.Value
		return KVResult{}, nil
	case "get":
		v, ok := s.kv[cmd.Key]
		return KVResult{Value: v, Found: ok}, nil
	default:
		return KVResult{}, fmt.Errorf("invalid kind: %s", cmd.Kind)
	}
}

type KVCommand struct {
	Kind  string
	Key   string
	Value string
	ID    KVRequestID
}

type KVResult struct {
	Value string
	Found bool
}

type KVReplica struct {
	node         *Node
	state        *KVState
	results      map[KVRequestID]KVResult
	appliedCount int
}

func NewKVReplica(node *Node) *KVReplica {
	return &KVReplica{
		node:    node,
		results: make(map[KVRequestID]KVResult),
		state:   NewKVState(),
	}
}

func (p *KVReplica) Propose(cmd KVCommand) (index int, accepted bool, err error) {
	switch cmd.Kind {
	case "put", "get":
	default:
		return 0, false, fmt.Errorf("invalid command kind: %s", cmd.Kind)
	}
	b, err := json.Marshal(cmd)
	if err != nil {
		return 0, false, err
	}
	index, accepted = p.node.Propose(string(b))
	return
}

func (p *KVReplica) ApplyCommitted() error {
	for ; p.appliedCount < len(p.node.applied); p.appliedCount++ {
		var c KVCommand
		err := json.Unmarshal([]byte(p.node.applied[p.appliedCount]), &c, json.RejectUnknownMembers(true))
		if err != nil {
			return err
		}
		result, err := p.state.Apply(c)
		if err != nil {
			return err
		}
		if c.ID != (KVRequestID{}) {
			p.results[c.ID] = result
		}
	}
	return nil
}

func (p *KVReplica) Result(id KVRequestID) (KVResult, bool) {
	result, ok := p.results[id]
	return result, ok
}

type KVRequestID struct {
	ClientID int
	Sequence int
}
