// Package sim is a tick-driven, deterministic Raft core used to exercise
// election behaviour under delay, loss and partitions.
//
// Scope: terms, votes, elections and heartbeats. Log replication and
// persistence are deliberately out of scope; see the README for the
// assumptions this simulator does and does not check.
package sim

import (
	"fmt"
	"math/rand/v2"
)

// State is a Raft role.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "follower"
	}
}

// Node is the per-peer election state.
type Node struct {
	ID       int
	Term     int
	VotedFor int
	State    State
	Held     int // ticks left until this node's timer fires
	Votes    int
	Leader   int
}

// Cluster runs Raft-style elections over a Network and records every term in
// which two nodes believed they were leader.
type Cluster struct {
	Nodes      []*Node
	net        *Network
	rng        *rand.Rand
	leaders    map[int]int // term -> leader id
	violations []string
}

func NewCluster(n int, seed int64) *Cluster {
	c := &Cluster{
		net:     NewNetwork(seed),
		rng:     rand.New(rand.NewPCG(uint64(seed+1), uint64(seed)+2)),
		leaders: map[int]int{},
	}
	for i := range n {
		c.Nodes = append(c.Nodes, &Node{
			ID: i, VotedFor: -1, Leader: -1, Held: c.timeout(),
		})
	}
	return c
}

// Net exposes the message bus so callers can inject partitions.
func (c *Cluster) Net() *Network { return c.net }

// timeout draws an election timeout from [8, 14] ticks (5..11 for heartbeats
// through the same helper is not needed: leaders use a fixed period).
func (c *Cluster) timeout() int { return 8 + c.rng.IntN(7) }

// Leaders maps term to the first node that claimed leadership in it.
func (c *Cluster) Leaders() map[int]int {
	out := make(map[int]int, len(c.leaders))
	for term, id := range c.leaders {
		out[term] = id
	}
	return out
}

// Violations lists terms that ended up with more than one leader.
func (c *Cluster) Violations() []string { return c.violations }

// Tick advances one tick: fire timers in ID order, then deliver due messages
// in send order.
func (c *Cluster) Tick(now int) {
	for _, n := range c.Nodes {
		n.Held--
		if n.Held > 0 {
			continue
		}
		if n.State == Leader {
			n.Held = 3
			c.broadcast(n, AppendEntries, false, now)
			continue
		}
		c.startElection(n, now)
	}
	for _, m := range c.net.Deliver(now) {
		if m.To < 0 || m.To >= len(c.Nodes) {
			continue
		}
		c.receive(c.Nodes[m.To], m, now)
	}
}

func (c *Cluster) startElection(n *Node, now int) {
	n.Term++
	n.State = Candidate
	n.VotedFor = n.ID
	n.Votes = 1
	n.Held = c.timeout()
	c.broadcast(n, VoteRequest, false, now)
}

func (c *Cluster) broadcast(n *Node, kind Kind, grant bool, now int) {
	for _, peer := range c.Nodes {
		if peer.ID != n.ID {
			c.net.Send(n.ID, peer.ID, n.Term, kind, grant, now)
		}
	}
}

func (c *Cluster) receive(n *Node, m *Msg, now int) {
	switch m.Kind {
	case VoteRequest:
		c.handleVoteRequest(n, m, now)
	case VoteResponse:
		c.handleVoteResponse(n, m, now)
	case AppendEntries:
		c.handleAppend(n, m)
	}
}

func (c *Cluster) handleVoteRequest(n *Node, m *Msg, now int) {
	if m.Term < n.Term {
		return
	}
	if m.Term > n.Term {
		n.Term = m.Term
		n.VotedFor = -1
		n.State = Follower
	}
	grant := n.VotedFor == -1 || n.VotedFor == m.From
	if grant {
		n.VotedFor = m.From
		n.Held = c.timeout()
	}
	c.net.Send(n.ID, m.From, m.Term, VoteResponse, grant, now)
}

func (c *Cluster) handleVoteResponse(n *Node, m *Msg, now int) {
	if n.State != Candidate || m.Term != n.Term || !m.Grant {
		return
	}
	n.Votes++
	if n.Votes*2 <= len(c.Nodes) {
		return
	}
	n.State = Leader
	n.Leader = n.ID
	n.Held = 3
	if prev, ok := c.leaders[n.Term]; ok && prev != n.ID {
		c.violations = append(c.violations, fmt.Sprintf(
			"term %d: nodes %d and %d both elected leader at tick %d", n.Term, prev, n.ID, now))
		return
	}
	c.leaders[n.Term] = n.ID
}

func (c *Cluster) handleAppend(n *Node, m *Msg) {
	if m.Term < n.Term {
		return
	}
	if m.Term > n.Term {
		n.Term = m.Term
		n.VotedFor = -1
	}
	n.State = Follower
	n.Leader = m.From
	n.Held = c.timeout()
}
