package main

import (
	"bytes"
	"path/filepath"
	"testing"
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
