package main

import (
	"encoding/json/v2"
	"errors"
	"maps"
	"math/rand/v2"
	"slices"
	"time"
)

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

type Node struct {
	id                 int
	role               Role
	currentTerm        int
	voteFor            int
	electionRemaining  time.Duration
	heartbeatRemaining time.Duration

	commitIndex int
	nextIndex   map[int]int
	matchIndex  map[int]int

	lastApplied  int
	applied      []string
	snapshot     []string
	snapshotData []byte

	p RaftStore

	isolated    bool
	logBase     int
	appliedBase int
	log         []LogEntry
}

func NewNode(id int) *Node {
	return &Node{
		id:                id,
		voteFor:           -1,
		electionRemaining: randomElectionTimeout(),
		nextIndex:         make(map[int]int),
		matchIndex:        map[int]int{id: 0},
		applied:           make([]string, 0),
		log:               []LogEntry{{Term: 0, Command: ""}},
	}
}

func NewNodeWithPersister(id int, p RaftStore) (*Node, error) {
	var node *Node
	var err error
	if p == nil {
		return NewNode(id), nil
	}

	record, err := p.Read()
	if err != nil {
		return nil, err
	}
	if len(record) == 0 {
		node := NewNode(id)
		node.p = p
		return node, nil
	}
	node, err = RestoreNode(id, record)
	if err != nil {
		return nil, err
	}
	node.p = p
	return node, nil
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

func (n *Node) RequestVote(args RequestVoteArgs) RequestVoteReply {
	var increaseTerm, voteGranted bool
	if n.currentTerm < args.Term {
		n.currentTerm = args.Term
		n.role = Follower
		increaseTerm, voteGranted = true, true
	} else if n.currentTerm == args.Term && (n.voteFor == -1 || n.voteFor == args.CandidateID) {
		voteGranted = true
	}
	lastLogIndex := len(n.log) - 1
	if n.log[lastLogIndex].Term > args.LastLogTerm ||
		((n.log[lastLogIndex].Term == args.LastLogTerm) && n.lastLogIndex() > args.LastLogIndex) {
		voteGranted = false
	}
	if voteGranted {
		n.voteFor = args.CandidateID
		n.electionRemaining = randomElectionTimeout()
		n.persist()
	} else if increaseTerm {
		n.voteFor = -1
		n.persist()
	}
	return RequestVoteReply{
		Term:        n.currentTerm,
		VoteGranted: voteGranted,
	}
}

func (n *Node) StartElection(peers []*Node) {
	n.electionRemaining = randomElectionTimeout()
	n.currentTerm += 1
	n.role = Candidate
	n.voteFor = n.id
	n.persist()

	ballot := 1
	if len(peers)/2+1 <= ballot {
		n.becomeLeader(peers)
		return
	}

	if n.isolated {
		return
	}
	for _, peer := range peers {
		if peer.id == n.id || peer.isolated {
			continue
		}
		response := peer.RequestVote(RequestVoteArgs{
			Term:         n.currentTerm,
			CandidateID:  n.id,
			LastLogTerm:  n.log[len(n.log)-1].Term,
			LastLogIndex: n.lastLogIndex(),
		})
		if response.Term > n.currentTerm {
			n.currentTerm = response.Term
			n.role = Follower
			n.voteFor = -1
			n.persist()
			return
		}
		if response.VoteGranted && response.Term == n.currentTerm {
			ballot++
		}
		if len(peers)/2+1 <= ballot {
			n.becomeLeader(peers)
			return
		}
	}
}

func (n *Node) becomeLeader(peers []*Node) {
	n.role = Leader
	n.heartbeatRemaining = 0
	for i := range n.nextIndex {
		n.nextIndex[i] = len(n.log)
	}
	for i := range n.matchIndex {
		n.matchIndex[i] = 0
	}
	for _, p := range peers {
		n.nextIndex[p.id] = n.lastLogIndex() + 1
		n.matchIndex[p.id] = 0
	}
	n.matchIndex[n.id] = n.lastLogIndex()
}

func (n *Node) Propose(command string) (index int, accepted bool) {
	if n.role == Leader {
		n.log = append(n.log, LogEntry{Term: n.currentTerm, Command: command})
		n.persist()
		n.matchIndex[n.id] = n.lastLogIndex()
		n.advanceCommit()
		return n.lastLogIndex(), true
	}
	return 0, false
}

func (n *Node) Tick(elapsed time.Duration, peers []*Node) {
	if n.role == Leader {
		if n.heartbeatRemaining -= elapsed; n.heartbeatRemaining <= 0 {
			n.heartbeatRemaining = 100 * time.Millisecond
			if n.isolated {
				return
			}
			for _, peer := range peers {
				if peer.id == n.id || peer.isolated {
					continue
				}
				prevLogIndex := n.nextIndex[peer.id] - 1
				if prevLogIndex < n.logBase {
					reply := peer.InstallSnapshot(InstallSnapshotArgs{
						Term:              n.currentTerm,
						LastIncludedIndex: n.logBase,
						LastIncludedTerm:  n.log[0].Term,
						Snapshot:          n.snapshot,
						SnapshotData:      n.snapshotData,
					})
					if reply.Term > n.currentTerm {
						n.currentTerm = reply.Term
						n.voteFor = -1
						n.role = Follower
						n.persist()
						break
					}
					if reply.Success {
						n.matchIndex[peer.id] = n.logBase
						n.nextIndex[peer.id] = n.logBase + 1
					}
					continue
				}
				entries := n.log[n.logOffset(prevLogIndex+1):]
				response := peer.AppendEntries(AppendEntriesArgs{
					Term:         n.currentTerm,
					PrevLogIndex: prevLogIndex,
					PrevLogTerm:  n.log[n.logOffset(prevLogIndex)].Term,
					LeaderCommit: n.commitIndex,
					Entries:      entries,
				})
				if response.Term > n.currentTerm {
					n.role = Follower
					n.currentTerm = response.Term
					n.voteFor = -1
					n.persist()
					break
				}
				if response.Success {
					n.nextIndex[peer.id] = prevLogIndex + len(entries) + 1
					n.matchIndex[peer.id] = prevLogIndex + len(entries)
					n.advanceCommit()
				} else if prevLogIndex >= 1 {
					n.nextIndex[peer.id] = prevLogIndex
				}
			}
		}
		return
	}
	if n.electionRemaining -= elapsed; n.electionRemaining <= 0 {
		n.StartElection(peers)
	}
}

func (n *Node) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		n.applied = append(n.applied, n.log[n.logOffset(n.lastApplied)].Command)
	}
}

func (n *Node) advanceCommit() {
	matchSlice := slices.Collect(maps.Values(n.matchIndex))
	slices.Sort(matchSlice)
	quorum := len(matchSlice)/2 + 1
	quorumValue := matchSlice[len(matchSlice)-quorum]

	for i, log := range slices.Backward(n.log) {
		actualIndex := n.logBase + i
		if actualIndex <= n.commitIndex || log.Term < n.currentTerm {
			break
		}
		if quorumValue >= actualIndex {
			n.commitIndex = actualIndex
			n.applyCommitted()
			break
		}
	}
}

func randomElectionTimeout() time.Duration {
	return time.Millisecond * time.Duration((350 + rand.IntN(250)))
}

type LogEntry struct {
	Term    int
	Command string
}

type AppendEntriesArgs struct {
	Term         int
	PrevLogIndex int
	PrevLogTerm  int
	LeaderCommit int
	Entries      []LogEntry
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (n *Node) AppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	var changed, success bool
	if args.Term == n.currentTerm {
		n.role = Follower
		success = true
	} else if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.role = Follower
		n.voteFor = -1
		changed, success = true, true

	}
	if success {
		n.electionRemaining = randomElectionTimeout()
		logLen := len(n.log)
		actualArgsLen := n.logOffset(args.PrevLogIndex)
		if actualArgsLen >= 0 && actualArgsLen < logLen && args.PrevLogTerm == n.log[actualArgsLen].Term {
			for i := range args.Entries {
				currentIndex := actualArgsLen + i + 1
				if logLen <= currentIndex {
					n.log = append(n.log, args.Entries[i:]...)
					changed = true
					break
				}
				if n.log[currentIndex].Term != args.Entries[i].Term {
					n.log = append(n.log[:currentIndex], args.Entries[i:]...)
					changed = true
					break
				}
			}
			if changed {
				n.persist()
			}
			lastIndex := min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries))
			if lastIndex > n.commitIndex {
				n.commitIndex = lastIndex
				n.applyCommitted()
			}
		} else {
			if changed {
				n.persist()
			}
			success = false
		}
	}
	return AppendEntriesReply{
		Term:    n.currentTerm,
		Success: success,
	}
}

type PersistentState struct {
	CurrentTerm  int
	VoteFor      int
	LogBase      int
	Snapshot     []string
	SnapshotData []byte
	Log          []LogEntry
}

func (n *Node) EncodeState() ([]byte, error) {
	return json.Marshal(&PersistentState{
		CurrentTerm:  n.currentTerm,
		VoteFor:      n.voteFor,
		LogBase:      n.logBase,
		Snapshot:     n.snapshot,
		SnapshotData: n.snapshotData,
		Log:          n.log,
	})
}

func validateSnapshot(index int, commands []string, data []byte) bool {
	if index < 0 {
		return false
	}
	if index == 0  {
		return len(commands) == 0 && len(data) == 0
	}
	if (len(data) > 0 && (len(commands) != 0 && len(commands) != index)) ||
		(len(data) == 0 && len(commands) != index) {
		return false
	}
	return true
}

func (n *Node) Snapshot(index int) bool {
	if n.appliedBase > 0 {
		return false
	}
	return n.compact(index, nil)
}

func (n *Node) compact(index int, data []byte) bool {
	if n.logBase < index && index <= n.lastApplied {
		actualIndex := n.logOffset(index)
		n.logBase = index
		newEntries := []LogEntry{{Term: n.log[actualIndex].Term}}
		n.log = append(newEntries, slices.Clone(n.log[actualIndex+1:])...)
		if len(data) > 0 {
			actualAppliedIndex := index - n.appliedBase
			n.applied = slices.Clone(n.applied[actualAppliedIndex:])
			n.snapshot = nil
			n.snapshotData = slices.Clone(data)
			n.appliedBase = index
		} else {
			n.snapshot = slices.Clone(n.applied[:index])
			n.snapshotData = nil
		}
		n.persist()
		return true
	}
	return false
}

func (n *Node) persist() {
	if n.p == nil {
		return
	}
	state, err := n.EncodeState()
	if err != nil {
		panic(err)
	}
	err = n.p.Save(state)
	if err != nil {
		panic(err)
	}
}

func (n *Node) lastLogIndex() int {
	return n.logBase + len(n.log) - 1
}

func (n *Node) logOffset(index int) int {
	return index - n.logBase
}

func RestoreNode(id int, data []byte) (*Node, error) {
	var state PersistentState
	err := json.Unmarshal(data, &state)
	if err != nil {
		return nil, err
	}
	if !validateSnapshot(state.LogBase, state.Snapshot, state.SnapshotData) ||
		len(state.Log) < 1 ||
		((state.LogBase == 0 && state.Log[0] != (LogEntry{})) ||
			(state.LogBase != 0 && state.Log[0].Term == 0)) ||
		state.Log[0].Command != "" {
		return nil, errors.New("invalid state record")
	}
	node := NewNode(id)
	node.currentTerm = state.CurrentTerm
	node.voteFor = state.VoteFor
	node.log = state.Log
	node.logBase = state.LogBase
	node.commitIndex = state.LogBase
	node.lastApplied = state.LogBase
	if len(state.SnapshotData) > 0 {
		node.appliedBase = state.LogBase
		node.applied = []string{}
		node.snapshot = nil
		node.snapshotData = state.SnapshotData
	} else {
		node.appliedBase = 0
		node.applied = state.Snapshot
		node.snapshot = slices.Clone(state.Snapshot)
		node.snapshotData = nil
	}
	return node, nil
}

type Persister struct {
	data []byte
}

func (p *Persister) Save(data []byte) error {
	p.data = slices.Clone(data)
	return nil
}

func (p *Persister) Read() ([]byte, error) {
	return slices.Clone(p.data), nil
}

type InstallSnapshotArgs struct {
	Term              int
	LastIncludedIndex int
	LastIncludedTerm  int
	Snapshot          []string
	SnapshotData      []byte
}

type InstallSnapshotReply struct {
	Term    int
	Success bool
}

func (n *Node) InstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	if args.Term < n.currentTerm {
		return InstallSnapshotReply{Term: n.currentTerm, Success: false}
	}
	n.role = Follower
	n.electionRemaining = randomElectionTimeout()
	if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.voteFor = -1
	}
	n.persist()

	if args.LastIncludedTerm <= 0 ||
		args.LastIncludedIndex <= 0 ||
		!validateSnapshot(args.LastIncludedIndex, args.Snapshot, args.SnapshotData) {
		return InstallSnapshotReply{Term: n.currentTerm, Success: false}
	}

	if args.LastIncludedIndex <= n.commitIndex {
		return InstallSnapshotReply{Term: n.currentTerm, Success: true}
	}

	actualIndex := args.LastIncludedIndex - n.logBase
	if actualIndex+1 >= len(n.log) || n.log[actualIndex].Term != args.LastIncludedTerm {
		n.log = []LogEntry{{Term: args.LastIncludedTerm}}
	} else {
		n.log = append([]LogEntry{{Term: args.LastIncludedTerm}}, slices.Clone(n.log[actualIndex+1:])...)
	}
	n.snapshot = slices.Clone(args.Snapshot)
	n.logBase = args.LastIncludedIndex
	n.commitIndex = args.LastIncludedIndex
	n.lastApplied = args.LastIncludedIndex
	if len(args.SnapshotData) > 0 {
		n.appliedBase = n.logBase
		n.applied = []string{}
		n.snapshot = nil
		n.snapshotData = slices.Clone(args.SnapshotData)
	} else {
		n.appliedBase = 0
		n.applied = slices.Clone(args.Snapshot)
		n.snapshotData = nil
	}
	n.persist()
	return InstallSnapshotReply{Term: n.currentTerm, Success: true}
}

// TODO: implement it later
// func (n *Node) restoreSnapshotState(index int, commands []string, data []byte) {

// }

type RaftStore interface {
	Read() ([]byte, error)
	Save([]byte) error
}
