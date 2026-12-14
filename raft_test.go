package main

import (
	"slices"
	"testing"
	"time"
)

func TestNewNode(t *testing.T) {
	n := NewNode(2)

	if n.id != 2 {
		t.Errorf("id = %d, want 2", n.id)
	}
	if n.role != Follower {
		t.Errorf("role = %v, want Follower", n.role)
	}
	if n.currentTerm != 0 || n.voteFor != -1 {
		t.Errorf("term = %d, voteFor = %d, want 0 and -1", n.currentTerm, n.voteFor)
	}
}

func TestRequestVote(t *testing.T) {
	n := NewNode(0)
	n.currentTerm = 2
	n.role = Candidate
	n.voteFor = 0

	tests := []struct {
		name      string
		args      RequestVoteArgs
		wantReply RequestVoteReply
		wantRole  Role
		wantVote  int
	}{
		{
			name:      "refuse vote requests with old term",
			args:      RequestVoteArgs{Term: 1, CandidateID: 1},
			wantReply: RequestVoteReply{Term: 2, VoteGranted: false},
			wantRole:  Candidate,
			wantVote:  0,
		},
		{
			name:      "refuse vote requests in same term",
			args:      RequestVoteArgs{Term: 2, CandidateID: 1},
			wantReply: RequestVoteReply{Term: 2, VoteGranted: false},
			wantRole:  Candidate,
			wantVote:  0,
		},
		{
			name:      "vote and enter new term",
			args:      RequestVoteArgs{Term: 3, CandidateID: 1},
			wantReply: RequestVoteReply{Term: 3, VoteGranted: true},
			wantRole:  Follower,
			wantVote:  1,
		},
		{
			name:      "agree the vote requests from the same candidate",
			args:      RequestVoteArgs{Term: 3, CandidateID: 1},
			wantReply: RequestVoteReply{Term: 3, VoteGranted: true},
			wantRole:  Follower,
			wantVote:  1,
		},
		{
			name:      "refuse other vote requests by other candidates with different id",
			args:      RequestVoteArgs{Term: 3, CandidateID: 2},
			wantReply: RequestVoteReply{Term: 3, VoteGranted: false},
			wantRole:  Follower,
			wantVote:  1,
		},
	}

	for _, tt := range tests {
		got := n.RequestVote(tt.args)
		if got != tt.wantReply {
			t.Fatalf("%s: reply = %+v, want %+v", tt.name, got, tt.wantReply)
		}
		if n.currentTerm != tt.wantReply.Term || n.role != tt.wantRole || n.voteFor != tt.wantVote {
			t.Fatalf("%s: term=%d role=%v voteFor=%d, want term=%d role=%v voteFor=%d",
				tt.name, n.currentTerm, n.role, n.voteFor,
				tt.wantReply.Term, tt.wantRole, tt.wantVote)
		}
	}
}

func TestStartElection(t *testing.T) {
	t.Run("wins a majority in a three-node cluster", func(t *testing.T) {
		n := NewNode(0)
		peers := []*Node{n, NewNode(1), NewNode(2)}

		n.StartElection(peers)

		if n.role != Leader || n.currentTerm != 1 || n.voteFor != 0 {
			t.Fatalf("got role=%v term=%d voteFor=%d, want Leader, 1, 0",
				n.role, n.currentTerm, n.voteFor)
		}
	})

	t.Run("two votes are insufficient in a four-node cluster", func(t *testing.T) {
		n := NewNode(0)
		peers := []*Node{n, NewNode(1), NewNode(2), NewNode(3)}
		for _, peer := range peers[1:3] {
			peer.currentTerm = 1
			peer.voteFor = peer.id
		}

		n.StartElection(peers)

		if n.role != Candidate || n.currentTerm != 1 || n.voteFor != 0 {
			t.Fatalf("got role=%v term=%d voteFor=%d, want Candidate, 1, 0",
				n.role, n.currentTerm, n.voteFor)
		}
	})

	t.Run("steps down after receiving a higher term", func(t *testing.T) {
		n := NewNode(0)
		ahead := NewNode(1)
		ahead.currentTerm = 3
		peers := []*Node{n, ahead, NewNode(2)}

		n.StartElection(peers)

		if n.role != Follower || n.currentTerm != 3 || n.voteFor != -1 {
			t.Fatalf("got role=%v term=%d voteFor=%d, want Follower, 3, -1",
				n.role, n.currentTerm, n.voteFor)
		}
	})
}

func TestElectionTimeout(t *testing.T) {
	n := NewNode(0)
	peers := []*Node{n, NewNode(1), NewNode(2)}
	n.electionRemaining = 400 * time.Millisecond

	n.Tick(399*time.Millisecond, peers)
	if n.role != Follower || n.currentTerm != 0 {
		t.Fatalf("before timeout: role=%v term=%d, want Follower in term 0",
			n.role, n.currentTerm)
	}

	n.Tick(time.Millisecond, peers)
	if n.role != Leader || n.currentTerm != 1 {
		t.Fatalf("at timeout: role=%v term=%d, want Leader in term 1",
			n.role, n.currentTerm)
	}

	n.Tick(time.Second, peers)
	if n.role != Leader || n.currentTerm != 1 {
		t.Fatalf("after another tick: role=%v term=%d, want Leader in term 1",
			n.role, n.currentTerm)
	}
}

func TestElectionTimeoutRetriesAfterLosing(t *testing.T) {
	n := NewNode(0)
	peers := []*Node{n, NewNode(1), NewNode(2)}
	for _, peer := range peers[1:] {
		peer.currentTerm = 1
		peer.voteFor = peer.id
	}
	n.electionRemaining = time.Millisecond

	n.Tick(time.Millisecond, peers)
	if n.role != Candidate || n.currentTerm != 1 {
		t.Fatalf("after first election: role=%v term=%d, want Candidate in term 1",
			n.role, n.currentTerm)
	}
	if n.electionRemaining < 350*time.Millisecond || n.electionRemaining >= 600*time.Millisecond {
		t.Fatalf("retry timeout = %v, want a value in [350ms, 600ms)",
			n.electionRemaining)
	}

	n.Tick(n.electionRemaining, peers)
	if n.role != Leader || n.currentTerm != 2 {
		t.Fatalf("after retry: role=%v term=%d, want Leader in term 2",
			n.role, n.currentTerm)
	}
}

func TestRequestVoteResetsElectionTimeoutOnlyOnGrant(t *testing.T) {
	n := NewNode(0)
	n.currentTerm = 1
	n.electionRemaining = time.Millisecond

	first := n.RequestVote(RequestVoteArgs{Term: 1, CandidateID: 1})
	if !first.VoteGranted || n.electionRemaining < 350*time.Millisecond {
		t.Fatalf("granted vote should reset the timeout: reply=%+v remaining=%v",
			first, n.electionRemaining)
	}

	before := n.electionRemaining
	second := n.RequestVote(RequestVoteArgs{Term: 1, CandidateID: 2})
	if second.VoteGranted || n.electionRemaining != before {
		t.Fatalf("rejected vote should preserve the timeout: reply=%+v remaining=%v, want %v",
			second, n.electionRemaining, before)
	}
}

func TestAppendEntriesHeartbeat(t *testing.T) {
	n := NewNode(0)
	n.currentTerm = 2
	n.role = Candidate
	n.voteFor = 0
	n.electionRemaining = time.Millisecond

	stale := n.AppendEntries(AppendEntriesArgs{Term: 1})
	if stale.Success || stale.Term != 2 || n.currentTerm != 2 ||
		n.role != Candidate || n.voteFor != 0 || n.electionRemaining != time.Millisecond {
		t.Fatalf("stale heartbeat: reply=%+v node=%+v", stale, n)
	}

	current := n.AppendEntries(AppendEntriesArgs{Term: 2})
	if !current.Success || current.Term != 2 || n.currentTerm != 2 ||
		n.role != Follower || n.voteFor != 0 || n.electionRemaining < 350*time.Millisecond {
		t.Fatalf("current-term heartbeat: reply=%+v node=%+v", current, n)
	}

	higher := n.AppendEntries(AppendEntriesArgs{Term: 3})
	if !higher.Success || higher.Term != 3 || n.currentTerm != 3 ||
		n.role != Follower || n.voteFor != -1 {
		t.Fatalf("higher-term heartbeat: reply=%+v node=%+v", higher, n)
	}
}

func TestHeartbeatsKeepLeaderStable(t *testing.T) {
	leader := NewNode(0)
	peers := []*Node{leader, NewNode(1), NewNode(2)}
	leader.StartElection(peers)

	// Advance the cluster by two seconds in 10 ms steps.
	for range 200 {
		for _, peer := range peers {
			peer.Tick(10*time.Millisecond, peers)
		}
	}

	for _, peer := range peers {
		wantRole := Follower
		if peer == leader {
			wantRole = Leader
		}
		if peer.role != wantRole || peer.currentTerm != 1 {
			t.Fatalf("node %d: role=%v term=%d, want role=%v term=1",
				peer.id, peer.role, peer.currentTerm, wantRole)
		}
	}
}

func TestHeartbeatReplyFromHigherTerm(t *testing.T) {
	leader := NewNode(0)
	peer := NewNode(1)
	peers := []*Node{leader, peer}
	leader.StartElection(peers)
	peer.currentTerm = 3

	leader.Tick(0, peers)

	if leader.role != Follower || leader.currentTerm != 3 || leader.voteFor != -1 {
		t.Fatalf("role=%v term=%d voteFor=%d, want Follower, 3, -1",
			leader.role, leader.currentTerm, leader.voteFor)
	}
}

func TestLeaderFailoverAfterIsolation(t *testing.T) {
	oldLeader := NewNode(0)
	nextLeader := NewNode(1)
	follower := NewNode(2)
	peers := []*Node{oldLeader, nextLeader, follower}

	oldLeader.StartElection(peers)
	oldLeader.Tick(0, peers)

	oldLeader.isolated = true
	nextLeader.electionRemaining = 150 * time.Millisecond

	// A heartbeat from the isolated leader must not reset the countdown.
	oldLeader.Tick(100*time.Millisecond, peers)
	nextLeader.Tick(150*time.Millisecond, peers)

	if nextLeader.role != Leader || nextLeader.currentTerm != 2 {
		t.Fatalf("new leader: role=%v term=%d, want Leader in term 2",
			nextLeader.role, nextLeader.currentTerm)
	}
	if follower.voteFor != nextLeader.id {
		t.Fatalf("follower voted for %d, want %d", follower.voteFor, nextLeader.id)
	}

	nextLeader.Tick(0, peers)
	if oldLeader.role != Leader || oldLeader.currentTerm != 1 {
		t.Fatalf("isolated leader: role=%v term=%d, want Leader in term 1",
			oldLeader.role, oldLeader.currentTerm)
	}

	oldLeader.isolated = false
	nextLeader.Tick(100*time.Millisecond, peers)

	if oldLeader.role != Follower || oldLeader.currentTerm != 2 {
		t.Fatalf("reconnected node: role=%v term=%d, want Follower in term 2",
			oldLeader.role, oldLeader.currentTerm)
	}
}

func TestAppendEntriesRejectsMismatchedPrefix(t *testing.T) {
	n := NewNode(0)
	n.currentTerm = 2
	n.role = Candidate
	n.electionRemaining = time.Millisecond
	original := []LogEntry{{}, {Term: 1, Command: "a"}}
	n.log = slices.Clone(original)

	reply := n.AppendEntries(AppendEntriesArgs{
		Term:         3,
		PrevLogIndex: 1,
		PrevLogTerm:  2,
		Entries:      []LogEntry{{Term: 3, Command: "b"}},
	})

	if reply.Success || reply.Term != 3 || n.currentTerm != 3 || n.role != Follower {
		t.Fatalf("reply=%+v term=%d role=%v, want rejection as a follower in term 3",
			reply, n.currentTerm, n.role)
	}
	if n.electionRemaining < 350*time.Millisecond {
		t.Fatalf("election timeout was not reset: %v", n.electionRemaining)
	}
	if !slices.Equal(n.log, original) {
		t.Fatalf("log = %+v, want unchanged log %+v", n.log, original)
	}
}

func TestAppendEntriesRepairsConflictingSuffix(t *testing.T) {
	n := NewNode(0)
	n.currentTerm = 2
	original := []LogEntry{
		{},
		{Term: 1, Command: "a"},
		{Term: 2, Command: "old"},
		{Term: 2, Command: "extra"},
	}
	n.log = slices.Clone(original)

	args := AppendEntriesArgs{Term: 3, PrevLogIndex: 1, PrevLogTerm: 1}
	reply := n.AppendEntries(args)
	if !reply.Success || !slices.Equal(n.log, original) {
		t.Fatalf("heartbeat should preserve the suffix: reply=%+v log=%+v", reply, n.log)
	}

	args.Entries = []LogEntry{{Term: 3, Command: "b"}}
	want := []LogEntry{{}, {Term: 1, Command: "a"}, {Term: 3, Command: "b"}}

	for attempt := 1; attempt <= 2; attempt++ {
		reply := n.AppendEntries(args)
		if !reply.Success || !slices.Equal(n.log, want) {
			t.Fatalf("attempt %d: reply=%+v log=%+v, want successful append with log %+v",
				attempt, reply, n.log, want)
		}
	}
}

func TestRequestVoteChecksLogFreshness(t *testing.T) {
	tests := []struct {
		name         string
		lastLogTerm  int
		lastLogIndex int
		wantGranted  bool
	}{
		{name: "rejects a longer log with an older term", lastLogTerm: 1, lastLogIndex: 5},
		{name: "rejects a shorter log with the same term", lastLogTerm: 2, lastLogIndex: 1},
		{name: "accepts an equally up-to-date log", lastLogTerm: 2, lastLogIndex: 2, wantGranted: true},
		{name: "accepts a shorter log with a newer term", lastLogTerm: 3, lastLogIndex: 1, wantGranted: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := NewNode(0)
			n.currentTerm = 3
			n.role = Candidate
			n.voteFor = 0
			n.log = []LogEntry{{}, {Term: 1, Command: "a"}, {Term: 2, Command: "b"}}
			n.electionRemaining = time.Millisecond

			reply := n.RequestVote(RequestVoteArgs{
				Term:         4,
				CandidateID:  1,
				LastLogIndex: tt.lastLogIndex,
				LastLogTerm:  tt.lastLogTerm,
			})
			if reply.Term != 4 || reply.VoteGranted != tt.wantGranted {
				t.Fatalf("reply=%+v, want term=4 and granted=%v", reply, tt.wantGranted)
			}
			if n.currentTerm != 4 || n.role != Follower {
				t.Fatalf("term=%d role=%v, want Follower in term 4", n.currentTerm, n.role)
			}
			if !tt.wantGranted && (n.voteFor != -1 || n.electionRemaining != time.Millisecond) {
				t.Fatalf("rejected vote: voteFor=%d timeout=%v, want -1 and 1ms",
					n.voteFor, n.electionRemaining)
			}
		})
	}
}

func TestLeaderReplicatesProposedCommand(t *testing.T) {
	leader := NewNode(0)
	follower := NewNode(1)
	peers := []*Node{leader, follower}
	leader.StartElection(peers)

	if _, accepted := follower.Propose("ignored"); accepted || len(follower.log) != 1 {
		t.Fatalf("follower should reject proposals: accepted=%v log=%+v",
			accepted, follower.log)
	}

	index, accepted := leader.Propose("a")
	if !accepted || index != 1 {
		t.Fatalf("proposal: index=%d accepted=%v, want 1 and true", index, accepted)
	}

	leader.Tick(0, peers)

	want := []LogEntry{{}, {Term: 1, Command: "a"}}
	if !slices.Equal(leader.log, want) || !slices.Equal(follower.log, want) {
		t.Fatalf("leader log=%+v follower log=%+v, want %+v",
			leader.log, follower.log, want)
	}
}

func TestLeaderBacktracksForLaggingFollower(t *testing.T) {
	leader := NewNode(0)
	voter := NewNode(1)
	lagging := NewNode(2)
	peers := []*Node{leader, voter, lagging}

	prefix := []LogEntry{{}, {Term: 1, Command: "a"}, {Term: 2, Command: "b"}}
	leader.log = slices.Clone(prefix)
	voter.log = slices.Clone(prefix)
	leader.currentTerm = 2
	voter.currentTerm = 2

	leader.StartElection(peers)
	t.Logf("%+v\n", leader)
	if index, accepted := leader.Propose("c"); !accepted || index != 3 {
		t.Fatalf("proposal: index=%d accepted=%v, want 3 and true", index, accepted)
	}

	leader.Tick(0, peers)
	if got := leader.nextIndex[lagging.id]; got != 2 {
		t.Fatalf("nextIndex after first rejection = %d, want 2", got)
	}

	leader.Tick(100*time.Millisecond, peers)
	if got := leader.nextIndex[lagging.id]; got != 1 {
		t.Fatalf("nextIndex after second rejection = %d, want 1", got)
	}

	leader.Tick(100*time.Millisecond, peers)
	want := append(prefix, LogEntry{Term: 3, Command: "c"})
	if !slices.Equal(lagging.log, want) || leader.nextIndex[lagging.id] != 4 {
		t.Fatalf("lagging log=%+v nextIndex=%d, want log=%+v nextIndex=4",
			lagging.log, leader.nextIndex[lagging.id], want)
	}
}

func TestLeaderCommitsOnlyWithMajority(t *testing.T) {
	leader := NewNode(0)
	follower := NewNode(1)
	other := NewNode(2)
	peers := []*Node{leader, follower, other}
	leader.StartElection(peers)

	follower.isolated = true
	other.isolated = true
	index, accepted := leader.Propose("a")
	if !accepted || index != 1 {
		t.Fatalf("proposal: index=%d accepted=%v, want 1 and true", index, accepted)
	}

	leader.Tick(0, peers)
	if leader.commitIndex != 0 {
		t.Fatalf("commitIndex without a majority = %d, want 0", leader.commitIndex)
	}

	follower.isolated = false
	leader.Tick(100*time.Millisecond, peers)
	if leader.commitIndex != 1 {
		t.Fatalf("commitIndex after majority confirmation = %d, want 1", leader.commitIndex)
	}
}

func TestLeaderCommitsPriorEntriesThroughCurrentTermEntry(t *testing.T) {
	leader := NewNode(0)
	follower := NewNode(1)
	peers := []*Node{leader, follower}

	for _, peer := range peers {
		peer.currentTerm = 1
		peer.log = []LogEntry{{}, {Term: 1, Command: "old"}}
	}

	leader.StartElection(peers)
	leader.Tick(0, peers)
	if leader.matchIndex[follower.id] != 1 || leader.commitIndex != 0 {
		t.Fatalf("after confirming the prior-term entry: matchIndex=%d commitIndex=%d, want 1 and 0",
			leader.matchIndex[follower.id], leader.commitIndex)
	}

	index, accepted := leader.Propose("new")
	if !accepted || index != 2 {
		t.Fatalf("proposal: index=%d accepted=%v, want 2 and true", index, accepted)
	}

	leader.Tick(100*time.Millisecond, peers)
	if leader.commitIndex != 2 {
		t.Fatalf("commitIndex after confirming a current-term entry = %d, want 2",
			leader.commitIndex)
	}
}

func TestSingleNodeLeaderCommitsOnProposal(t *testing.T) {
	n := NewNode(0)
	n.StartElection([]*Node{n})

	index, accepted := n.Propose("a")
	if !accepted || index != 1 || n.commitIndex != 1 {
		t.Fatalf("proposal: index=%d accepted=%v commitIndex=%d, want 1, true, 1",
			index, accepted, n.commitIndex)
	}
}

func TestBecomeLeaderInitializesMatchIndex(t *testing.T) {
	leader := NewNode(0)
	follower := NewNode(1)
	leader.currentTerm = 1
	leader.log = append(leader.log, LogEntry{Term: 1, Command: "old"})

	leader.StartElection([]*Node{leader, follower})

	if got := leader.matchIndex[leader.id]; got != 1 {
		t.Fatalf("leader matchIndex = %d, want 1", got)
	}
	if got, ok := leader.matchIndex[follower.id]; !ok || got != 0 {
		t.Fatalf("follower matchIndex = %d, present=%v, want 0 and true", got, ok)
	}
}

func TestLeaderPropagatesCommitAndAppliesInOrder(t *testing.T) {
	leader := NewNode(0)
	follower := NewNode(1)
	peers := []*Node{leader, follower}
	leader.StartElection(peers)

	for _, command := range []string{"a", "b"} {
		if _, accepted := leader.Propose(command); !accepted {
			t.Fatalf("leader rejected command %q", command)
		}
	}

	want := []string{"a", "b"}
	leader.Tick(0, peers)

	if leader.commitIndex != 2 || leader.lastApplied != 2 || !slices.Equal(leader.applied, want) {
		t.Fatalf("leader commit=%d lastApplied=%d applied=%v, want 2, 2, %v",
			leader.commitIndex, leader.lastApplied, leader.applied, want)
	}
	if len(follower.log) != 3 || follower.commitIndex != 0 || len(follower.applied) != 0 {
		t.Fatalf("follower log=%v commit=%d applied=%v, want both entries stored and none applied",
			follower.log, follower.commitIndex, follower.applied)
	}

	for round := 1; round <= 2; round++ {
		leader.Tick(100*time.Millisecond, peers)
		if follower.commitIndex != 2 || follower.lastApplied != 2 || !slices.Equal(follower.applied, want) {
			t.Fatalf("round %d: follower commit=%d lastApplied=%d applied=%v, want 2, 2, %v",
				round, follower.commitIndex, follower.lastApplied, follower.applied, want)
		}
	}
}

func TestFollowerCommitsOnlyThroughMatchedEntries(t *testing.T) {
	n := NewNode(0)
	n.currentTerm = 2
	n.log = []LogEntry{
		{},
		{Term: 1, Command: "shared"},
		{Term: 1, Command: "unconfirmed"},
	}

	args := AppendEntriesArgs{
		Term:         2,
		PrevLogIndex: 1,
		PrevLogTerm:  2,
		LeaderCommit: 2,
	}
	if reply := n.AppendEntries(args); reply.Success || n.commitIndex != 0 || len(n.applied) != 0 {
		t.Fatalf("mismatched prefix: reply=%+v commit=%d applied=%v", reply, n.commitIndex, n.applied)
	}

	args.PrevLogTerm = 1
	if reply := n.AppendEntries(args); !reply.Success {
		t.Fatalf("matching heartbeat was rejected: %+v", reply)
	}

	args.LeaderCommit = 0
	if reply := n.AppendEntries(args); !reply.Success {
		t.Fatalf("heartbeat with a lower commit index was rejected: %+v", reply)
	}

	want := []string{"shared"}
	if n.commitIndex != 1 || n.lastApplied != 1 || !slices.Equal(n.applied, want) {
		t.Fatalf("commit=%d lastApplied=%d applied=%v, want 1, 1, %v",
			n.commitIndex, n.lastApplied, n.applied, want)
	}
}

func TestFailoverOverwritesUncommittedLog(t *testing.T) {
	oldLeader := NewNode(0)
	newLeader := NewNode(1)
	peer := NewNode(2)
	peers := []*Node{oldLeader, newLeader, peer}

	oldLeader.StartElection(peers)
	if index, accepted := oldLeader.Propose("a"); index != 1 || !accepted {
		t.Fatalf("first proposal: index=%d accepted=%v, want 1 and true", index, accepted)
	}
	oldLeader.Tick(0, peers)
	oldLeader.Tick(100*time.Millisecond, peers)

	for _, n := range peers {
		if !slices.Equal(n.applied, []string{"a"}) {
			t.Fatalf("node %d before isolation: applied=%v, want [a]", n.id, n.applied)
		}
	}

	oldLeader.isolated = true
	if index, accepted := oldLeader.Propose("isolated"); index != 2 || !accepted {
		t.Fatalf("isolated proposal: index=%d accepted=%v, want 2 and true", index, accepted)
	}
	oldLeader.Tick(100*time.Millisecond, peers)
	if oldLeader.commitIndex != 1 || !slices.Equal(oldLeader.applied, []string{"a"}) {
		t.Fatalf("isolated leader: commit=%d applied=%v, want 1 and [a]",
			oldLeader.commitIndex, oldLeader.applied)
	}

	newLeader.Tick(newLeader.electionRemaining, peers)
	if newLeader.role != Leader || newLeader.currentTerm != 2 {
		t.Fatalf("node %d: role=%v term=%d, want Leader in term 2",
			newLeader.id, newLeader.role, newLeader.currentTerm)
	}
	if index, accepted := newLeader.Propose("b"); index != 2 || !accepted {
		t.Fatalf("new leader proposal: index=%d accepted=%v, want 2 and true", index, accepted)
	}
	newLeader.Tick(0, peers)

	oldLeader.isolated = false
	newLeader.Tick(100*time.Millisecond, peers)

	wantLog := []LogEntry{{}, {Term: 1, Command: "a"}, {Term: 2, Command: "b"}}
	wantApplied := []string{"a", "b"}
	for _, n := range peers {
		if !slices.Equal(n.log, wantLog) || !slices.Equal(n.applied, wantApplied) ||
			n.commitIndex != 2 || n.lastApplied != 2 {
			t.Fatalf("node %d: log=%+v applied=%v commit=%d lastApplied=%d",
				n.id, n.log, n.applied, n.commitIndex, n.lastApplied)
		}
	}
	if oldLeader.role != Follower || oldLeader.currentTerm != 2 {
		t.Fatalf("reconnected node: role=%v term=%d, want Follower in term 2",
			oldLeader.role, oldLeader.currentTerm)
	}
}

func TestRestoreNodePreservesVoteAndLog(t *testing.T) {
	n := NewNode(1)
	n.currentTerm = 4
	n.role = Candidate
	n.voteFor = n.id
	n.log = append(n.log, LogEntry{Term: 3, Command: "a"})

	data, err := n.EncodeState()
	if err != nil {
		t.Fatalf("encode state: %v", err)
	}

	restored, err := RestoreNode(1, data)
	if err != nil {
		t.Fatalf("restore state: %v", err)
	}
	if restored.currentTerm != 4 || restored.voteFor != 1 || restored.role != Follower {
		t.Fatalf("restored term=%d voteFor=%d role=%v, want 4, 1, Follower",
			restored.currentTerm, restored.voteFor, restored.role)
	}
	if !slices.Equal(restored.log, n.log) {
		t.Fatalf("restored log=%+v, want %+v", restored.log, n.log)
	}

	reply := restored.RequestVote(RequestVoteArgs{
		Term:         4,
		CandidateID:  2,
		LastLogIndex: 1,
		LastLogTerm:  3,
	})
	if reply.Term != 4 || reply.VoteGranted {
		t.Fatalf("reply=%+v, want a rejection in term 4", reply)
	}
}

func TestRestoreNodeRejectsInvalidLog(t *testing.T) {
	for _, data := range []string{
		`{"CurrentTerm":4,"VoteFor":1,"Log":[]}`,
		`{"CurrentTerm":4,"VoteFor":1,"Log":[{"Term":3,"Command":"a"}]}`,
	} {
		if _, err := RestoreNode(1, []byte(data)); err == nil {
			t.Errorf("RestoreNode accepted a log without a sentinel: %s", data)
		}
	}
}

func TestRequestVotePersistsStateBeforeReply(t *testing.T) {
	p := &Persister{}
	n, err := NewNodeWithPersister(0, p)
	if err != nil {
		t.Fatalf("create node: %v", err)
	}
	n.currentTerm = 2
	n.log = append(n.log, LogEntry{Term: 2, Command: "a"})

	reply := n.RequestVote(RequestVoteArgs{
		Term:         3,
		CandidateID:  1,
		LastLogIndex: 1,
		LastLogTerm:  2,
	})
	if !reply.VoteGranted {
		t.Fatalf("first vote was rejected: %+v", reply)
	}

	restarted, err := NewNodeWithPersister(0, p)
	if err != nil {
		t.Fatalf("restart after voting: %v", err)
	}
	if restarted.currentTerm != 3 || restarted.voteFor != 1 {
		t.Fatalf("restored term=%d voteFor=%d, want 3 and 1",
			restarted.currentTerm, restarted.voteFor)
	}

	reply = restarted.RequestVote(RequestVoteArgs{Term: 4, CandidateID: 2})
	if reply.VoteGranted || reply.Term != 4 {
		t.Fatalf("stale log should be rejected in term 4: %+v", reply)
	}

	restarted, err = NewNodeWithPersister(0, p)
	if err != nil {
		t.Fatalf("restart after observing a higher term: %v", err)
	}
	if restarted.currentTerm != 4 || restarted.voteFor != -1 {
		t.Fatalf("restored term=%d voteFor=%d, want 4 and -1",
			restarted.currentTerm, restarted.voteFor)
	}
}

func TestElectionAndReplicatedLogSurviveRestart(t *testing.T) {
	leaderStore := &Persister{}
	followerStore := &Persister{}
	leader, err := NewNodeWithPersister(0, leaderStore)
	if err != nil {
		t.Fatalf("create leader: %v", err)
	}
	follower, err := NewNodeWithPersister(1, followerStore)
	if err != nil {
		t.Fatalf("create follower: %v", err)
	}
	peers := []*Node{leader, follower}
	leader.StartElection(peers)

	restarted, err := NewNodeWithPersister(0, leaderStore)
	if err != nil {
		t.Fatalf("restart after election: %v", err)
	}
	if restarted.currentTerm != 1 || restarted.voteFor != 0 {
		t.Fatalf("restored term=%d voteFor=%d, want 1 and 0",
			restarted.currentTerm, restarted.voteFor)
	}

	if index, accepted := leader.Propose("a"); index != 1 || !accepted {
		t.Fatalf("proposal: index=%d accepted=%v, want 1 and true", index, accepted)
	}
	restarted, err = NewNodeWithPersister(0, leaderStore)
	if err != nil {
		t.Fatalf("restart after proposal: %v", err)
	}

	want := []LogEntry{{}, {Term: 1, Command: "a"}}
	if !slices.Equal(restarted.log, want) {
		t.Fatalf("restored leader log=%+v, want %+v", restarted.log, want)
	}

	leader.Tick(0, peers)
	restarted, err = NewNodeWithPersister(1, followerStore)
	if err != nil {
		t.Fatalf("restart after receiving entries: %v", err)
	}
	if !slices.Equal(restarted.log, want) {
		t.Fatalf("restored follower log=%+v, want %+v", restarted.log, want)
	}
}

func TestAppendEntriesPersistsHigherTermOnRejection(t *testing.T) {
	p := &Persister{}
	n, err := NewNodeWithPersister(0, p)
	if err != nil {
		t.Fatalf("create node: %v", err)
	}
	if reply := n.RequestVote(RequestVoteArgs{Term: 2, CandidateID: 1}); !reply.VoteGranted {
		t.Fatalf("initial vote was rejected: %+v", reply)
	}

	reply := n.AppendEntries(AppendEntriesArgs{
		Term:         3,
		PrevLogIndex: 1,
		PrevLogTerm:  2,
	})
	if reply.Success || reply.Term != 3 {
		t.Fatalf("reply=%+v, want rejection in term 3", reply)
	}

	restarted, err := NewNodeWithPersister(0, p)
	if err != nil {
		t.Fatalf("restart after rejecting append: %v", err)
	}
	if restarted.currentTerm != 3 || restarted.voteFor != -1 {
		t.Fatalf("restored term=%d voteFor=%d, want 3 and -1",
			restarted.currentTerm, restarted.voteFor)
	}
}

func TestRestartedFollowerCatchesUp(t *testing.T) {
	leader := NewNode(0)
	voter := NewNode(1)
	store := &Persister{}
	follower, err := NewNodeWithPersister(2, store)
	if err != nil {
		t.Fatalf("create follower: %v", err)
	}
	peers := []*Node{leader, voter, follower}
	leader.StartElection(peers)

	if _, accepted := leader.Propose("a"); !accepted {
		t.Fatal("leader rejected a")
	}
	leader.Tick(0, peers)
	leader.Tick(100*time.Millisecond, peers)
	if !slices.Equal(follower.applied, []string{"a"}) {
		t.Fatalf("before crash: applied=%v, want [a]", follower.applied)
	}

	follower.isolated = true
	if _, accepted := leader.Propose("b"); !accepted {
		t.Fatal("leader rejected b")
	}
	leader.Tick(100*time.Millisecond, peers)
	if leader.commitIndex != 2 {
		t.Fatalf("commitIndex while follower is down = %d, want 2", leader.commitIndex)
	}

	restarted, err := NewNodeWithPersister(2, store)
	if err != nil {
		t.Fatalf("restart follower: %v", err)
	}
	wantPrefix := []LogEntry{{}, {Term: 1, Command: "a"}}
	if !slices.Equal(restarted.log, wantPrefix) || restarted.currentTerm != 1 {
		t.Fatalf("restored log=%+v term=%d, want log=%+v term=1",
			restarted.log, restarted.currentTerm, wantPrefix)
	}
	if restarted.commitIndex != 0 || restarted.lastApplied != 0 || len(restarted.applied) != 0 {
		t.Fatalf("restored commit=%d lastApplied=%d applied=%v, want empty application state",
			restarted.commitIndex, restarted.lastApplied, restarted.applied)
	}

	peers[2] = restarted
	leader.Tick(100*time.Millisecond, peers)
	leader.Tick(100*time.Millisecond, peers)

	wantApplied := []string{"a", "b"}
	for _, n := range peers {
		if n.commitIndex != 2 || n.lastApplied != 2 || !slices.Equal(n.applied, wantApplied) {
			t.Fatalf("node %d: commit=%d lastApplied=%d applied=%v, want 2, 2, %v",
				n.id, n.commitIndex, n.lastApplied, n.applied, wantApplied)
		}
	}
}

func TestRequestVoteUsesAbsoluteLogIndex(t *testing.T) {
	n := NewNode(0)
	n.currentTerm = 4
	n.logBase = 5
	n.log = []LogEntry{{Term: 2}, {Term: 3, Command: "a"}}

	args := RequestVoteArgs{
		Term:         4,
		CandidateID:  1,
		LastLogTerm:  3,
		LastLogIndex: 5,
	}
	if reply := n.RequestVote(args); reply.VoteGranted {
		t.Fatalf("granted vote to a candidate ending at index 5: %+v", reply)
	}

	args.LastLogIndex = 6
	if reply := n.RequestVote(args); !reply.VoteGranted {
		t.Fatalf("rejected an equally up-to-date candidate ending at index 6: %+v", reply)
	}
}

func TestElectionSendsAbsoluteLogIndex(t *testing.T) {
	candidate := NewNode(0)
	voter := NewNode(1)
	peers := []*Node{candidate, voter}
	for _, n := range peers {
		n.currentTerm = 4
		n.logBase = 5
		n.log = []LogEntry{{Term: 2}, {Term: 3, Command: "a"}}
	}

	candidate.StartElection(peers)

	if candidate.role != Leader || voter.voteFor != candidate.id {
		t.Fatalf("candidate role=%v voter voteFor=%d, want Leader and vote for %d",
			candidate.role, voter.voteFor, candidate.id)
	}
}

func TestReplicateAndCommitAfterLogBase(t *testing.T) {
	leader := NewNode(0)
	follower := NewNode(1)
	peers := []*Node{leader, follower}
	prefix := []string{"a", "b", "c", "d", "e"}

	for _, n := range peers {
		n.currentTerm = 2
		n.logBase = 5
		n.log = []LogEntry{{Term: 2}}
		n.commitIndex = 5
		n.lastApplied = 5
		n.applied = slices.Clone(prefix)
	}

	leader.StartElection(peers)
	if index, accepted := leader.Propose("f"); index != 6 || !accepted {
		t.Fatalf("proposal: index=%d accepted=%v, want 6 and true", index, accepted)
	}

	leader.Tick(0, peers)
	leader.Tick(100*time.Millisecond, peers)

	want := append(prefix, "f")
	for _, n := range peers {
		if n.commitIndex != 6 || n.lastApplied != 6 || !slices.Equal(n.applied, want) {
			t.Fatalf("node %d: commit=%d lastApplied=%d applied=%v, want 6, 6, %v",
				n.id, n.commitIndex, n.lastApplied, n.applied, want)
		}
	}
	if leader.matchIndex[follower.id] != 6 || leader.nextIndex[follower.id] != 7 {
		t.Fatalf("follower matchIndex=%d nextIndex=%d, want 6 and 7",
			leader.matchIndex[follower.id], leader.nextIndex[follower.id])
	}
}

func TestAppendEntriesRejectsIndexBeforeLogBase(t *testing.T) {
	n := NewNode(0)
	n.currentTerm = 2
	n.logBase = 5
	n.log = []LogEntry{{Term: 2}}

	reply := n.AppendEntries(AppendEntriesArgs{
		Term:         2,
		PrevLogIndex: 4,
		PrevLogTerm:  2,
	})
	if reply.Success || len(n.log) != 1 {
		t.Fatalf("reply=%+v log=%+v, want rejection with the boundary entry intact",
			reply, n.log)
	}
}

func TestSnapshotCompactsLogAndRestoresAppliedPrefix(t *testing.T) {
	store := &Persister{}
	n, err := NewNodeWithPersister(0, store)
	if err != nil {
		t.Fatalf("create node: %v", err)
	}
	n.StartElection([]*Node{n})

	for _, command := range []string{"a", "b", "c"} {
		if _, accepted := n.Propose(command); !accepted {
			t.Fatalf("leader rejected %q", command)
		}
	}

	if n.Snapshot(4) {
		t.Fatal("snapshot accepted an unapplied index")
	}
	if !n.Snapshot(2) {
		t.Fatal("snapshot rejected applied index 2")
	}
	if n.Snapshot(1) {
		t.Fatal("snapshot moved the boundary backwards")
	}

	wantLog := []LogEntry{{Term: 1}, {Term: 1, Command: "c"}}
	if n.logBase != 2 || n.lastLogIndex() != 3 || !slices.Equal(n.log, wantLog) {
		t.Fatalf("compacted base=%d lastIndex=%d log=%+v, want 2, 3, %+v",
			n.logBase, n.lastLogIndex(), n.log, wantLog)
	}
	if !slices.Equal(n.applied, []string{"a", "b", "c"}) || n.lastApplied != 3 {
		t.Fatalf("live applied=%v lastApplied=%d, want [a b c] and 3", n.applied, n.lastApplied)
	}

	restarted, err := NewNodeWithPersister(0, store)
	if err != nil {
		t.Fatalf("restore snapshot: %v", err)
	}
	if restarted.logBase != 2 || !slices.Equal(restarted.log, wantLog) {
		t.Fatalf("restored base=%d log=%+v, want 2 and %+v", restarted.logBase, restarted.log, wantLog)
	}
	if restarted.commitIndex != 2 || restarted.lastApplied != 2 ||
		!slices.Equal(restarted.applied, []string{"a", "b"}) {
		t.Fatalf("restored commit=%d lastApplied=%d applied=%v, want 2, 2, [a b]",
			restarted.commitIndex, restarted.lastApplied, restarted.applied)
	}

	restarted.StartElection([]*Node{restarted})
	if index, accepted := restarted.Propose("d"); index != 4 || !accepted {
		t.Fatalf("proposal after restart: index=%d accepted=%v, want 4 and true", index, accepted)
	}
	if !slices.Equal(restarted.applied, []string{"a", "b", "c", "d"}) {
		t.Fatalf("applied after restart=%v, want [a b c d]", restarted.applied)
	}
}

func TestSnapshotCanAdvanceAcrossCompactions(t *testing.T) {
	n := NewNode(0)
	n.StartElection([]*Node{n})
	for _, command := range []string{"a", "b", "c", "d"} {
		if _, accepted := n.Propose(command); !accepted {
			t.Fatalf("leader rejected %q", command)
		}
	}

	if !n.Snapshot(1) || !n.Snapshot(3) {
		t.Fatal("failed to advance the snapshot to index 3")
	}
	if n.lastLogIndex() != 4 {
		t.Fatalf("last index after the second snapshot = %d, want 4", n.lastLogIndex())
	}
	if !n.Snapshot(4) {
		t.Fatal("snapshot rejected lastApplied")
	}
	if n.logBase != 4 || len(n.log) != 1 {
		t.Fatalf("base=%d log=%+v, want only the boundary entry at index 4", n.logBase, n.log)
	}
}

func TestSnapshotSurvivesMultipleRestarts(t *testing.T) {
	store := &Persister{}
	n, err := NewNodeWithPersister(0, store)
	if err != nil {
		t.Fatalf("create node: %v", err)
	}
	n.StartElection([]*Node{n})
	for _, command := range []string{"a", "b"} {
		if _, accepted := n.Propose(command); !accepted {
			t.Fatalf("leader rejected %q", command)
		}
	}
	if !n.Snapshot(1) {
		t.Fatal("snapshot rejected index 1")
	}

	first, err := NewNodeWithPersister(0, store)
	if err != nil {
		t.Fatalf("first restart: %v", err)
	}
	if !slices.Equal(first.snapshot, []string{"a"}) {
		t.Errorf("restored snapshot=%v, want [a]", first.snapshot)
	}

	first.StartElection([]*Node{first})
	second, err := NewNodeWithPersister(0, store)
	if err != nil {
		t.Fatalf("second restart after changing term: %v", err)
	}
	if second.currentTerm != 2 || second.log[0].Term != 1 ||
		!slices.Equal(second.applied, []string{"a"}) {
		t.Fatalf("restored term=%d boundary term=%d applied=%v, want 2, 1, [a]",
			second.currentTerm, second.log[0].Term, second.applied)
	}
}

func TestLaggingFollowerInstallsSnapshotAndCatchesUp(t *testing.T) {
	leader := NewNode(0)
	voter := NewNode(1)
	store := &Persister{}
	lagging, err := NewNodeWithPersister(2, store)
	if err != nil {
		t.Fatalf("create follower: %v", err)
	}
	peers := []*Node{leader, voter, lagging}
	leader.StartElection(peers)
	lagging.isolated = true

	for _, command := range []string{"a", "b", "c"} {
		if _, accepted := leader.Propose(command); !accepted {
			t.Fatalf("leader rejected %q", command)
		}
	}
	leader.Tick(0, peers)
	if !leader.Snapshot(2) {
		t.Fatal("leader failed to create a snapshot at index 2")
	}

	lagging.isolated = false
	leader.Tick(100*time.Millisecond, peers)

	if lagging.logBase != 2 || !slices.Equal(lagging.applied, []string{"a", "b"}) {
		t.Fatalf("after snapshot: base=%d applied=%v, want 2 and [a b]",
			lagging.logBase, lagging.applied)
	}
	if leader.matchIndex[lagging.id] != 2 || leader.nextIndex[lagging.id] != 3 {
		t.Fatalf("after snapshot: matchIndex=%d nextIndex=%d, want 2 and 3",
			leader.matchIndex[lagging.id], leader.nextIndex[lagging.id])
	}

	restarted, err := NewNodeWithPersister(2, store)
	if err != nil {
		t.Fatalf("restart after installing snapshot: %v", err)
	}
	if restarted.logBase != 2 || !slices.Equal(restarted.applied, []string{"a", "b"}) {
		t.Fatalf("after restart: base=%d applied=%v, want 2 and [a b]",
			restarted.logBase, restarted.applied)
	}

	peers[2] = restarted
	leader.Tick(100*time.Millisecond, peers)

	if restarted.commitIndex != 3 || restarted.lastApplied != 3 ||
		!slices.Equal(restarted.applied, []string{"a", "b", "c"}) {
		t.Fatalf("after catch-up: commit=%d lastApplied=%d applied=%v, want 3, 3, [a b c]",
			restarted.commitIndex, restarted.lastApplied, restarted.applied)
	}
}

func TestInstallSnapshotReconcilesLogSuffix(t *testing.T) {
	tests := []struct {
		name         string
		boundaryTerm int
		wantLog      []LogEntry
	}{
		{
			name:         "keeps suffix when boundary matches",
			boundaryTerm: 2,
			wantLog:      []LogEntry{{Term: 2}, {Term: 2, Command: "c"}},
		},
		{
			name:         "drops suffix when boundary conflicts",
			boundaryTerm: 3,
			wantLog:      []LogEntry{{Term: 3}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := NewNode(0)
			n.currentTerm = 2
			n.log = []LogEntry{
				{},
				{Term: 1, Command: "a"},
				{Term: 2, Command: "b"},
				{Term: 2, Command: "c"},
			}
			n.commitIndex = 1
			n.applyCommitted()

			reply := n.InstallSnapshot(InstallSnapshotArgs{
				Term:              3,
				LastIncludedIndex: 2,
				LastIncludedTerm:  tt.boundaryTerm,
				Snapshot:          []string{"a", "b"},
			})
			if !reply.Success || !slices.Equal(n.log, tt.wantLog) {
				t.Fatalf("reply=%+v log=%+v, want success with log %+v",
					reply, n.log, tt.wantLog)
			}

			reply = n.InstallSnapshot(InstallSnapshotArgs{
				Term:              3,
				LastIncludedIndex: 1,
				LastIncludedTerm:  1,
				Snapshot:          []string{"a"},
			})
			if !reply.Success || n.logBase != 2 || n.commitIndex != 2 ||
				n.lastApplied != 2 || !slices.Equal(n.applied, []string{"a", "b"}) {
				t.Fatalf("obsolete snapshot: reply=%+v base=%d commit=%d lastApplied=%d applied=%v",
					reply, n.logBase, n.commitIndex, n.lastApplied, n.applied)
			}
		})
	}
}

func TestKVApplyCommittedWithAppliedBase(t *testing.T) {
    node := NewNode(0)
    node.appliedBase = 3
    node.lastApplied = 6
    node.commitIndex = 6
    node.applied = []string{
        `{"Kind":"put","Key":"color","Value":"blue"}`,
        `{"Kind":"put","Key":"color","Value":"green"}`,
        `{"Kind":"put","Key":"shape","Value":"circle"}`,
    }

    replica := NewKVReplica(node)
    replica.appliedCount = 4
    replica.state.kv["color"] = "blue"

    if err := replica.ApplyCommitted(); err != nil {
        t.Fatalf("apply committed commands: %v", err)
    }

    if replica.appliedCount != 6 {
        t.Fatalf("appliedCount=%d, want 6", replica.appliedCount)
    }

    if got := replica.state.kv["color"]; got != "green" {
        t.Fatalf("color=%q, want green", got)
    }

    if got := replica.state.kv["shape"]; got != "circle" {
        t.Fatalf("shape=%q, want circle", got)
    }
}
