package sim

import (
	"container/heap"
	"math/rand/v2"
)

// Kind enumerates the Raft RPCs the simulated network carries.
type Kind int

const (
	VoteRequest Kind = iota
	VoteResponse
	AppendEntries
)

func (k Kind) String() string {
	switch k {
	case VoteRequest:
		return "vote-req"
	case VoteResponse:
		return "vote-resp"
	default:
		return "append"
	}
}

// Msg is a single in-flight RPC.
type Msg struct {
	From, To int
	Term     int
	Kind     Kind
	Grant    bool
	Due      int
	seq      int
}

type queue []*Msg

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].Due == q[j].Due {
		return q[i].seq < q[j].seq
	}
	return q[i].Due < q[j].Due
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(*Msg)) }
func (q *queue) Pop() any {
	old := *q
	m := old[len(old)-1]
	*q = old[:len(old)-1]
	return m
}

// Network is a deterministic, seeded message bus. Delivery order depends only
// on the due tick and the send sequence, so replaying a seed is identical.
// The fault model is: bounded random delay, random loss, and hard partitions.
type Network struct {
	rng      *rand.Rand
	MaxDelay int
	DropPct  int
	blocked  map[int]bool
	parted   bool
	pending  queue
	seq      int
}

func NewNetwork(seed int64) *Network {
	n := &Network{
		rng:      rand.New(rand.NewPCG(uint64(seed), uint64(seed)+1)),
		MaxDelay: 3,
		DropPct:  10,
		blocked:  map[int]bool{},
	}
	heap.Init(&n.pending)
	return n
}

// Partition isolates the given nodes, replacing any previous partition, until
// Heal is called. Links inside a side stay up; links across sides drop.
func (n *Network) Partition(ids ...int) {
	n.blocked = make(map[int]bool, len(ids))
	n.parted = true
	for _, id := range ids {
		n.blocked[id] = true
	}
}

// Heal restores full connectivity.
func (n *Network) Heal() {
	n.parted = false
	n.blocked = map[int]bool{}
}

// Send enqueues an RPC unless the simulated link drops it.
func (n *Network) Send(from, to, term int, kind Kind, grant bool, now int) {
	if n.rng.IntN(100) < n.DropPct {
		return
	}
	n.seq++
	heap.Push(&n.pending, &Msg{
		From: from, To: to, Term: term, Kind: kind, Grant: grant,
		Due: now + n.rng.IntN(n.MaxDelay+1), seq: n.seq,
	})
}

// Deliver pops messages due at or before now, dropping those that would cross
// a partition. The returned slice is in delivery order.
func (n *Network) Deliver(now int) []*Msg {
	var out []*Msg
	for n.pending.Len() > 0 {
		m := n.pending[0]
		if m.Due > now {
			break
		}
		heap.Pop(&n.pending)
		if n.parted && n.blocked[m.From] != n.blocked[m.To] {
			continue
		}
		out = append(out, m)
	}
	return out
}
