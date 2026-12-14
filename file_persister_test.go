package main

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"
)

func TestFilePersisterReadsMissingFile(t *testing.T) {
	store := NewFilePersister(filepath.Join(t.TempDir(), "state"))

	got, err := store.Read()
	if err != nil || len(got) != 0 {
		t.Fatalf("read missing state: data=%q err=%v, want empty state", got, err)
	}
}

func TestFilePersisterReadsLatestStateAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	store := NewFilePersister(path)

	for _, want := range [][]byte{[]byte("first saved state"), []byte("new")} {
		if err := store.Save(want); err != nil {
			t.Fatalf("save %q: %v", want, err)
		}

		reopened := NewFilePersister(path)
		got, err := reopened.Read()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("read after reopen: data=%q err=%v, want %q", got, err, want)
		}
	}
}

func TestRaftRestoresSnapshotAndLogFromFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	node, err := NewNodeWithPersister(0, NewFilePersister(path))
	if err != nil {
		t.Fatalf("create node: %v", err)
	}
	node.StartElection([]*Node{node})

	for _, command := range []string{"a", "b"} {
		if _, accepted := node.Propose(command); !accepted {
			t.Fatalf("leader rejected %q", command)
		}
	}
	if !node.Snapshot(1) {
		t.Fatal("snapshot rejected applied index 1")
	}

	restored, err := NewNodeWithPersister(0, NewFilePersister(path))
	if err != nil {
		t.Fatalf("restore node: %v", err)
	}
	if restored.currentTerm != 1 || restored.voteFor != 0 {
		t.Fatalf("restored term=%d voteFor=%d, want 1 and 0",
			restored.currentTerm, restored.voteFor)
	}
	if restored.logBase != 1 || len(restored.applied) != 1 || restored.applied[0] != "a" {
		t.Fatalf("restored logBase=%d applied=%v, want 1 and [a]",
			restored.logBase, restored.applied)
	}
	if len(restored.log) != 2 || restored.log[1].Command != "b" {
		t.Fatalf("restored log=%+v, want boundary entry followed by b", restored.log)
	}
}

func TestNewNodeWithPersisterReturnsReadError(t *testing.T) {
	store := NewFilePersister(t.TempDir())
	if _, err := NewNodeWithPersister(0, store); err == nil {
		t.Fatal("opening a directory as a state file should return an error")
	}
}

func TestKVSnapshotRestoresStateAndCachedResults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	node, err := NewNodeWithPersister(0, NewFilePersister(path))
	if err != nil {
		t.Fatalf("create node: %v", err)
	}
	node.StartElection([]*Node{node})
	replica := NewKVReplica(node)
	replicas := []*KVReplica{replica}

	firstPut := KVCommand{ID: KVRequestID{1, 1}, Kind: "put", Key: "color", Value: "blue"}
	firstGet := KVCommand{ID: KVRequestID{1, 2}, Kind: "get", Key: "color"}
	secondPut := KVCommand{ID: KVRequestID{1, 3}, Kind: "put", Key: "color", Value: "green"}
	for _, cmd := range []KVCommand{firstPut, firstGet, secondPut} {
		if _, err := CallKV(replicas, cmd, 1); err != nil {
			t.Fatalf("call %+v: %v", cmd, err)
		}
	}

	pending := KVCommand{ID: KVRequestID{1, 4}, Kind: "put", Key: "shape", Value: "circle"}
	if _, accepted, err := replica.Propose(pending); err != nil || !accepted {
		t.Fatalf("propose fourth command: accepted=%v err=%v", accepted, err)
	}
	if !replica.Snapshot() || node.logBase != 3 {
		t.Fatalf("snapshot boundary=%d, want 3", node.logBase)
	}

	restarted, err := NewNodeWithPersister(0, NewFilePersister(path))
	if err != nil {
		t.Fatalf("restart node: %v", err)
	}
	restored := NewKVReplica(restarted)
	if err := restored.ApplyCommitted(); err != nil {
		t.Fatalf("replay snapshot: %v", err)
	}
	if got, ready := restored.Result(firstGet.ID); !ready || !got.Found || got.Value != "blue" {
		t.Fatalf("restored read: result=%+v ready=%v, want blue", got, ready)
	}

	restarted.StartElection([]*Node{restarted})
	replicas = []*KVReplica{restored}
	if _, err := CallKV(replicas, firstPut, 1); err != nil {
		t.Fatalf("retry first put: %v", err)
	}
	read := KVCommand{ID: KVRequestID{1, 5}, Kind: "get", Key: "color"}
	if got, err := CallKV(replicas, read, 1); err != nil || !got.Found || got.Value != "green" {
		t.Fatalf("read after retry: result=%+v err=%v, want green", got, err)
	}
}

func TestKVRestoresSnapshotDataFromFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	node, err := NewNodeWithPersister(0, NewFilePersister(path))
	if err != nil {
		t.Fatalf("create node: %v", err)
	}
	node.StartElection([]*Node{node})
	replica := NewKVReplica(node)
	id := KVRequestID{ClientID: 1, Sequence: 1}

	cmd := KVCommand{ID: id, Kind: "put", Key: "color", Value: "green"}
	if _, err := CallKV([]*KVReplica{replica}, cmd, 1); err != nil {
		t.Fatalf("put: %v", err)
	}
	if !replica.Snapshot() {
		t.Fatal("snapshot rejected the applied command")
	}

	restarted, err := NewNodeWithPersister(0, NewFilePersister(path))
	if err != nil {
		t.Fatalf("restart node: %v", err)
	}
	if len(restarted.snapshotData) == 0 {
		t.Fatal("persisted KV snapshot data is missing")
	}
	if len(restarted.applied) > 0 {
		restarted.applied[0] = "invalid command JSON"
	}

	restored := NewKVReplica(restarted)
	if err := restored.ApplyCommitted(); err != nil {
		t.Fatalf("apply after restart: %v", err)
	}
	if restored.appliedCount != 1 || restored.state.kv["color"] != "green" {
		t.Fatalf("restored index=%d values=%v, want index 1 and color green",
			restored.appliedCount, restored.state.kv)
	}
	if _, ready := restored.Result(id); !ready {
		t.Fatal("restored snapshot lost the put result")
	}
}

func TestLaggingKVFollowerRestoresStateSnapshot(t *testing.T) {
	leader, voter := NewNode(0), NewNode(1)
	path := filepath.Join(t.TempDir(), "follower-state")
	follower, err := NewNodeWithPersister(2, NewFilePersister(path))
	if err != nil {
		t.Fatalf("create follower: %v", err)
	}
	peers := []*Node{leader, voter, follower}
	leader.StartElection(peers)
	follower.isolated = true

	replicas := []*KVReplica{
		NewKVReplica(leader),
		NewKVReplica(voter),
		NewKVReplica(follower),
	}
	replicas[0].snapshotEvery = 2
	firstPut := KVCommand{ID: KVRequestID{ClientID: 1, Sequence: 1}, Kind: "put", Key: "color", Value: "blue"}
	secondPut := KVCommand{ID: KVRequestID{ClientID: 1, Sequence: 2}, Kind: "put", Key: "color", Value: "green"}
	thirdPut := KVCommand{ID: KVRequestID{ClientID: 1, Sequence: 3}, Kind: "put", Key: "color", Value: "red"}
	for _, cmd := range []KVCommand{firstPut, secondPut} {
		if _, err := CallKV(replicas, cmd, 1); err != nil {
			t.Fatalf("put %q: %v", cmd.Value, err)
		}
	}
	if leader.logBase != 2 || len(leader.snapshotData) == 0 {
		t.Fatalf("leader boundary=%d snapshot bytes=%d, want boundary 2 and KV data",
			leader.logBase, len(leader.snapshotData))
	}
	if _, err := CallKV(replicas, thirdPut, 1); err != nil {
		t.Fatalf("put %q: %v", thirdPut.Value, err)
	}
	if leader.logBase != 2 || leader.commitIndex != 3 {
		t.Fatalf("leader boundary=%d commit=%d, want boundary 2 and commit 3",
			leader.logBase, leader.commitIndex)
	}

	follower.isolated = false
	leader.Tick(100*time.Millisecond, peers)
	if follower.logBase != 2 || follower.lastLogIndex() != 2 || len(follower.snapshotData) == 0 {
		t.Fatalf("follower boundary=%d last index=%d snapshot bytes=%d, want both indexes at 2 and KV data",
			follower.logBase, follower.lastLogIndex(), len(follower.snapshotData))
	}

	restarted, err := NewNodeWithPersister(2, NewFilePersister(path))
	if err != nil {
		t.Fatalf("restart follower: %v", err)
	}
	peers[2] = restarted
	replicas[2] = NewKVReplica(restarted)
	restored := replicas[2]
	if err := restored.ApplyCommitted(); err != nil {
		t.Fatalf("restore follower KV state: %v", err)
	}
	if got := restored.state.kv["color"]; restored.appliedCount != 2 || got != "green" {
		t.Fatalf("after restart: applied=%d color=%q, want 2 and green", restored.appliedCount, got)
	}
	for _, cmd := range []KVCommand{firstPut, secondPut} {
		if _, ready := restored.Result(cmd.ID); !ready {
			t.Fatalf("restored snapshot lost the result for put %q", cmd.Value)
		}
	}

	leader.Tick(100*time.Millisecond, peers)
	if err := restored.ApplyCommitted(); err != nil {
		t.Fatalf("apply follower log after restart: %v", err)
	}
	if got := restored.state.kv["color"]; restored.appliedCount != 3 || got != "red" {
		t.Fatalf("after catch-up: applied=%d color=%q, want 3 and red", restored.appliedCount, got)
	}
	if _, ready := restored.Result(thirdPut.ID); !ready {
		t.Fatal("follower is missing the result for the third put")
	}
}

func TestKVRetryAfterSnapshotRestoreAndFailover(t *testing.T) {
	oldLeader, voter := NewNode(0), NewNode(2)
	path := filepath.Join(t.TempDir(), "follower-state")
	follower, err := NewNodeWithPersister(1, NewFilePersister(path))
	if err != nil {
		t.Fatalf("create follower: %v", err)
	}
	peers := []*Node{oldLeader, follower, voter}
	oldLeader.StartElection(peers)
	replicas := []*KVReplica{
		NewKVReplica(oldLeader),
		NewKVReplica(follower),
		NewKVReplica(voter),
	}
	replicas[1].snapshotEvery = 2

	firstPut := KVCommand{ID: KVRequestID{ClientID: 1, Sequence: 1}, Kind: "put", Key: "color", Value: "blue"}
	firstGet := KVCommand{ID: KVRequestID{ClientID: 1, Sequence: 2}, Kind: "get", Key: "color"}
	secondPut := KVCommand{ID: KVRequestID{ClientID: 1, Sequence: 3}, Kind: "put", Key: "color", Value: "green"}
	for _, cmd := range []KVCommand{firstPut, firstGet, secondPut} {
		if _, err := CallKV(replicas, cmd, 1); err != nil {
			t.Fatalf("call %+v: %v", cmd, err)
		}
	}
	if follower.logBase != 2 || follower.lastLogIndex() != 3 {
		t.Fatalf("before restart: snapshot index=%d last log index=%d, want 2 and 3",
			follower.logBase, follower.lastLogIndex())
	}

	oldLeader.isolated = true
	restarted, err := NewNodeWithPersister(1, NewFilePersister(path))
	if err != nil {
		t.Fatalf("restart follower: %v", err)
	}
	peers[1] = restarted
	restarted.StartElection(peers)
	if restarted.role != Leader {
		t.Fatalf("restarted node role=%v, want Leader", restarted.role)
	}

	restored := NewKVReplica(restarted)
	replicas = []*KVReplica{restored, replicas[0], replicas[2]}
	if got, err := CallKV(replicas, firstGet, 1); err != nil || !got.Found || got.Value != "blue" {
		t.Fatalf("retry after failover: result=%+v err=%v, want blue", got, err)
	}
	if got, ready := restored.Result(firstGet.ID); !ready || !got.Found || got.Value != "blue" {
		t.Fatalf("new leader's cached read: result=%+v ready=%v, want blue", got, ready)
	}

	newGet := KVCommand{ID: KVRequestID{ClientID: 1, Sequence: 4}, Kind: "get", Key: "color"}
	if got, err := CallKV(replicas, newGet, 1); err != nil || !got.Found || got.Value != "green" {
		t.Fatalf("new read after failover: result=%+v err=%v, want green", got, err)
	}
}
