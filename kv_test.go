package main

import (
	"errors"
	"testing"
	"time"
)

func TestKVStateApply(t *testing.T) {
	state := NewKVState()

	got, err := state.Apply(KVCommand{Kind: "get", Key: "color"})
	if err != nil || got.Found {
		t.Fatalf("get missing key: result=%+v err=%v, want Found false", got, err)
	}

	for _, value := range []string{"blue", ""} {
		if _, err := state.Apply(KVCommand{Kind: "put", Key: "color", Value: value}); err != nil {
			t.Fatalf("put %q: %v", value, err)
		}

		got, err := state.Apply(KVCommand{Kind: "get", Key: "color"})
		if err != nil || !got.Found || got.Value != value {
			t.Fatalf("get after put: result=%+v err=%v, want value=%q and Found true",
				got, err, value)
		}
	}

	if _, err := state.Apply(KVCommand{Kind: "unknown"}); err == nil {
		t.Fatal("unsupported command should return an error")
	}
}

func TestKVReplicasApplyOnlyCommittedWrites(t *testing.T) {
	peers := []*Node{NewNode(0), NewNode(1), NewNode(2)}
	replicas := []*KVReplica{
		NewKVReplica(peers[0]),
		NewKVReplica(peers[1]),
		NewKVReplica(peers[2]),
	}
	peers[0].StartElection(peers)

	for i, value := range []string{"blue", "green"} {
		index, accepted, err := replicas[0].Propose(KVCommand{
			Kind: "put", Key: "color", Value: value,
		})
		if err != nil || !accepted || index != i+1 {
			t.Fatalf("propose %q: index=%d accepted=%v err=%v", value, index, accepted, err)
		}
	}

	read := KVCommand{Kind: "get", Key: "color"}
	for i, replica := range replicas {
		if err := replica.ApplyCommitted(); err != nil {
			t.Fatalf("node %d before commit: %v", i, err)
		}
		got, err := replica.state.Apply(read)
		if err != nil || got.Found {
			t.Fatalf("node %d before commit: result=%+v err=%v, want missing key", i, got, err)
		}
	}

	peers[0].Tick(0, peers)
	peers[0].Tick(100*time.Millisecond, peers)

	for i, replica := range replicas {
		for range 2 {
			if err := replica.ApplyCommitted(); err != nil {
				t.Fatalf("node %d after commit: %v", i, err)
			}
		}
		got, err := replica.state.Apply(read)
		if err != nil || !got.Found || got.Value != "green" || replica.appliedCount != 2 {
			t.Fatalf("node %d: result=%+v appliedCount=%d err=%v, want green and 2",
				i, got, replica.appliedCount, err)
		}
	}
}

func TestReplicatedGetReturnsValueAtItsLogPosition(t *testing.T) {
	node := NewNode(0)
	peers := []*Node{node, NewNode(1), NewNode(2)}
	replica := NewKVReplica(node)
	node.StartElection(peers)

	readID := KVRequestID{ClientID: 1, Sequence: 2}
	commands := []KVCommand{
		{
			ID:   KVRequestID{ClientID: 1, Sequence: 1},
			Kind: "put", Key: "color", Value: "blue",
		},
		{
			ID:   readID,
			Kind: "get", Key: "color",
		},
		{
			ID:   KVRequestID{ClientID: 1, Sequence: 3},
			Kind: "put", Key: "color", Value: "green",
		},
	}
	for _, cmd := range commands {
		if _, accepted, err := replica.Propose(cmd); err != nil || !accepted {
			t.Fatalf("propose %+v: accepted=%v err=%v", cmd, accepted, err)
		}
	}

	if err := replica.ApplyCommitted(); err != nil {
		t.Fatalf("apply before commit: %v", err)
	}
	if _, ready := replica.Result(readID); ready {
		t.Fatal("read result was available before commit")
	}

	node.Tick(0, peers)
	if err := replica.ApplyCommitted(); err != nil {
		t.Fatalf("apply after commit: %v", err)
	}

	got, ready := replica.Result(readID)
	if !ready || !got.Found || got.Value != "blue" {
		t.Fatalf("read result=%+v ready=%v, want blue and true", got, ready)
	}
	current, err := replica.state.Apply(KVCommand{Kind: "get", Key: "color"})
	if err != nil || !current.Found || current.Value != "green" {
		t.Fatalf("current value=%+v err=%v, want green", current, err)
	}
}

func TestKVRetryAfterFailoverUsesOriginalResult(t *testing.T) {
	oldLeader := NewNode(0)
	nextLeader := NewNode(1)
	peers := []*Node{oldLeader, nextLeader, NewNode(2)}
	oldReplica := NewKVReplica(oldLeader)
	nextReplica := NewKVReplica(nextLeader)
	oldLeader.StartElection(peers)

	firstWrite := KVCommand{
		ID:   KVRequestID{ClientID: 1, Sequence: 1},
		Kind: "put", Key: "color", Value: "blue",
	}
	firstRead := KVCommand{
		ID:   KVRequestID{ClientID: 1, Sequence: 2},
		Kind: "get", Key: "color",
	}
	laterWrite := KVCommand{
		ID:   KVRequestID{ClientID: 2, Sequence: 1},
		Kind: "put", Key: "color", Value: "green",
	}
	for _, cmd := range []KVCommand{firstWrite, firstRead, laterWrite} {
		if _, accepted, err := oldReplica.Propose(cmd); err != nil || !accepted {
			t.Fatalf("initial proposal %+v: accepted=%v err=%v", cmd, accepted, err)
		}
	}
	oldLeader.Tick(0, peers)
	oldLeader.Tick(100*time.Millisecond, peers)
	if oldLeader.commitIndex != 3 {
		t.Fatalf("commitIndex before failover = %d, want 3", oldLeader.commitIndex)
	}

	oldLeader.isolated = true
	nextLeader.Tick(nextLeader.electionRemaining, peers)
	for _, retry := range []KVCommand{firstWrite, firstRead} {
		if _, accepted, err := nextReplica.Propose(retry); err != nil || !accepted {
			t.Fatalf("retry %+v: accepted=%v err=%v", retry, accepted, err)
		}
	}
	nextLeader.Tick(0, peers)
	if err := nextReplica.ApplyCommitted(); err != nil {
		t.Fatalf("apply after failover: %v", err)
	}
	if nextReplica.appliedCount != 5 {
		t.Fatalf("appliedCount=%d, want 5", nextReplica.appliedCount)
	}

	got, ready := nextReplica.Result(firstRead.ID)
	if !ready || !got.Found || got.Value != "blue" {
		t.Errorf("retried read: result=%+v ready=%v, want original blue result", got, ready)
	}
	current, err := nextReplica.state.Apply(KVCommand{Kind: "get", Key: "color"})
	if err != nil || !current.Found || current.Value != "green" {
		t.Errorf("current value=%+v err=%v, want green", current, err)
	}
}

func TestCallKVTriesAnotherReplica(t *testing.T) {
	peers := []*Node{NewNode(0), NewNode(1), NewNode(2)}
	replicas := []*KVReplica{
		NewKVReplica(peers[0]),
		NewKVReplica(peers[1]),
		NewKVReplica(peers[2]),
	}
	peers[1].StartElection(peers)

	put := KVCommand{
		ID:   KVRequestID{ClientID: 1, Sequence: 1},
		Kind: "put", Key: "color", Value: "blue",
	}
	if _, err := CallKV(replicas, put, 2); err != nil {
		t.Fatalf("put through follower: %v", err)
	}

	get := KVCommand{
		ID:   KVRequestID{ClientID: 1, Sequence: 2},
		Kind: "get", Key: "color",
	}
	got, err := CallKV(replicas, get, 2)
	if err != nil || !got.Found || got.Value != "blue" {
		t.Fatalf("get: result=%+v err=%v, want blue", got, err)
	}
}

func TestCallKVTimesOutWithoutQuorum(t *testing.T) {
	peers := []*Node{NewNode(0), NewNode(1), NewNode(2)}
	replicas := []*KVReplica{
		NewKVReplica(peers[0]),
		NewKVReplica(peers[1]),
		NewKVReplica(peers[2]),
	}
	peers[0].StartElection(peers)
	peers[1].isolated = true
	peers[2].isolated = true

	cmd := KVCommand{
		ID:   KVRequestID{ClientID: 1, Sequence: 1},
		Kind: "put", Key: "color", Value: "blue",
	}
	_, err := CallKV(replicas, cmd, 3)
	if !errors.Is(err, ErrKVTimeout) {
		t.Fatalf("call error = %v, want ErrKVTimeout", err)
	}
	if peers[0].lastLogIndex() == 0 || peers[0].commitIndex != 0 {
		t.Fatalf("lastLogIndex=%d commitIndex=%d, want an uncommitted proposal",
			peers[0].lastLogIndex(), peers[0].commitIndex)
	}
}
