package main

import (
	"math/rand/v2"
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
	isolated           bool
	log                []LogEntry
}

func NewNode(id int) *Node {
	return &Node{
		id:                id,
		voteFor:           -1,
		electionRemaining: randomElectionTimeout(),
		log:               []LogEntry{{Term: 0, Command: ""}},
	}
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
	logLen := len(n.log)
	if n.log[logLen-1].Term > args.LastLogTerm || ((n.log[logLen-1].Term == args.LastLogTerm) && logLen-1 > args.LastLogIndex) {
		voteGranted = false
	}
	if voteGranted {
		n.voteFor = args.CandidateID
		n.electionRemaining = randomElectionTimeout()
	} else if increaseTerm {
		n.voteFor = -1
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

	ballot := 1
	if len(peers)/2+1 <= ballot {
		n.becomeLeader()
		return
	}

	if n.isolated {
		return
	}
	for _, peer := range peers {
		if peer.id == n.id || peer.isolated {
			continue
		}
		lastLogIndex := len(n.log) - 1
		response := peer.RequestVote(RequestVoteArgs{
			Term:         n.currentTerm,
			CandidateID:  n.id,
			LastLogTerm:  n.log[lastLogIndex].Term,
			LastLogIndex: lastLogIndex,
		})
		if response.Term > n.currentTerm {
			n.currentTerm = response.Term
			n.role = Follower
			n.voteFor = -1
			return
		}
		if response.VoteGranted && response.Term == n.currentTerm {
			ballot++
		}
		if len(peers)/2+1 <= ballot {
			n.becomeLeader()
			return
		}
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.heartbeatRemaining = 0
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
				response := peer.AppendEntries(AppendEntriesArgs{
					Term: n.currentTerm,
				})
				if response.Term > n.currentTerm {
					n.role = Follower
					n.currentTerm = response.Term
					n.voteFor = -1
					break
				}
			}
		}
		return
	}
	if n.electionRemaining -= elapsed; n.electionRemaining <= 0 {
		n.StartElection(peers)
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
	Entries      []LogEntry
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (n *Node) AppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	var success bool
	if args.Term == n.currentTerm {
		n.role = Follower
		success = true
	} else if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.role = Follower
		n.voteFor = -1
		success = true
	}
	if success {
		n.electionRemaining = randomElectionTimeout()
		logLen := len(n.log)
		if args.PrevLogIndex >= 0 && args.PrevLogIndex < logLen && args.PrevLogTerm == n.log[args.PrevLogIndex].Term {
			for i := range args.Entries {
				currentIndex := args.PrevLogIndex + i + 1
				if logLen <= currentIndex {
					n.log = append(n.log, args.Entries[i:]...)
					break
				}
				if n.log[currentIndex].Term != args.Entries[i].Term {
					n.log = append(n.log[:currentIndex], args.Entries[i:]...)
					break
				}
			}
		} else {
			success = false
		}
	}
	return AppendEntriesReply{
		Term:    n.currentTerm,
		Success: success,
	}
}
