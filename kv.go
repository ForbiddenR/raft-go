package main

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
)

var ErrKVTimeout = errors.New("propose: timeout")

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
	node          *Node
	state         *KVState
	results       map[KVRequestID]KVResult
	appliedCount  int
	snapshotEvery int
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
	if len(p.node.snapshotData) > 0 && p.appliedCount < p.node.logBase {
		if err := p.restoreSnapshot(p.node.snapshotData, p.node.logBase); err != nil {
			return err
		}
	}
	for ; p.appliedCount < len(p.node.applied)+p.node.appliedBase; p.appliedCount++ {
		var c KVCommand
		err := json.Unmarshal([]byte(p.node.applied[p.appliedCount-p.node.appliedBase]), &c, json.RejectUnknownMembers(true))
		if err != nil {
			return err
		}
		if _, ok := p.results[c.ID]; ok {
			continue
		}
		result, err := p.state.Apply(c)
		if err != nil {
			return err
		}
		if c.ID != (KVRequestID{}) {
			p.results[c.ID] = result
		}
	}
	if p.snapshotEvery > 0 && p.appliedCount-p.node.logBase >= p.snapshotEvery {
		if ok := p.Snapshot(); !ok {
			return errors.New("failed to sync the snapshot")
		}
	}
	return nil
}

func (p *KVReplica) Result(id KVRequestID) (KVResult, bool) {
	result, ok := p.results[id]
	return result, ok
}

func (p *KVReplica) Snapshot() bool {
	snapshot, err := p.encodeSnapshot()
	if err != nil {
		return false
	}
	return p.node.compact(p.appliedCount, snapshot)
}

type kvSnapshot struct {
	AppliedCount int
	Values       map[string]string
	Results      []kvSnapshotResult
}

type kvSnapshotResult struct {
	ID     KVRequestID
	Result KVResult
}

func (p *KVReplica) restoreSnapshot(data []byte, index int) error {
	kvSnapshot, err := decodeKVSnapshot(data)
	if err != nil {
		return err
	}
	if kvSnapshot.AppliedCount != index || p.appliedCount > index {
		return errors.New("index is out of date")
	}
	if kvSnapshot.Results == nil || kvSnapshot.Values == nil {
		return errors.New("null results or values")
	}
	results := make(map[KVRequestID]KVResult, len(kvSnapshot.Results))
	for _, result := range kvSnapshot.Results {
		results[result.ID] = result.Result
	}
	p.state.kv = kvSnapshot.Values
	p.results = results
	p.appliedCount = index
	return nil
}

func (p *KVReplica) encodeSnapshot() ([]byte, error) {
	resultSlice := make([]kvSnapshotResult, 0, len(p.results))
	for id, result := range p.results {
		resultSlice = append(resultSlice, kvSnapshotResult{ID: id, Result: result})
	}
	snapshot := kvSnapshot{
		AppliedCount: p.appliedCount,
		Values:       p.state.kv,
		Results:      resultSlice,
	}
	return json.Marshal(snapshot)
}

func decodeKVSnapshot(data []byte) (kvSnapshot, error) {
	var snapshot kvSnapshot
	err := json.Unmarshal(data, &snapshot)
	return snapshot, err
}

type KVRequestID struct {
	ClientID int
	Sequence int
}

func CallKV(replicas []*KVReplica, cmd KVCommand, maxAttempts int) (KVResult, error) {
	if cmd.ID == (KVRequestID{}) {
		return KVResult{}, errors.New("empty cmd id")
	}
	if len(replicas) == 0 {
		return KVResult{}, errors.New("empty replicas")
	}
	nodes := make([]*Node, len(replicas))
	for i, r := range replicas {
		nodes[i] = r.node
	}
	var kvResult KVResult
	var found bool
	for attempt := range maxAttempts {
		rep := replicas[attempt%len(replicas)]
		node := nodes[attempt%len(nodes)]
		if !node.isolated {
			_, _, err := rep.Propose(cmd)
			if err != nil {
				return KVResult{}, err
			}
		}
		for _, n := range nodes {
			n.Tick(100*time.Millisecond, nodes)
		}
		for _, re := range replicas {
			if re.node.isolated {
				continue
			}
			if err := re.ApplyCommitted(); err != nil {
				return KVResult{}, err
			}
			if found {
				continue
			}
			if result, ok := re.Result(cmd.ID); ok {
				kvResult, found = result, ok
			}
		}
		if found {
			return kvResult, nil
		}
	}
	return KVResult{}, ErrKVTimeout
}
