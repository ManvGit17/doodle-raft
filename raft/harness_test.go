package raft

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

// testNode is a Raft plus the "disk" and "state machine" its driver would own.
type testNode struct {
	r       *Raft
	hs      HardState
	snap    *Snapshot
	stable  []Entry // persisted entries after snap
	applied []Entry
	reads   []ReadState
}

func (n *testNode) persist(rd Ready) {
	if rd.HardState != nil {
		n.hs = *rd.HardState
	}
	if rd.Snapshot != nil {
		s := *rd.Snapshot
		n.snap = &s
		n.stable = nil
		n.applied = nil
	}
	if len(rd.Entries) > 0 {
		first := rd.Entries[0].Index
		var base uint64
		if n.snap != nil {
			base = n.snap.Index
		}
		keep := int(first - base - 1)
		if keep < len(n.stable) {
			n.stable = n.stable[:keep]
		}
		n.stable = append(n.stable, rd.Entries...)
	}
}

// network is an in-memory cluster. Messages are delivered synchronously by
// stabilize; links can be cut to simulate partitions.
type network struct {
	t     *testing.T
	ids   []uint64
	nodes map[uint64]*testNode
	cut   map[[2]uint64]bool
	sent  []Message // every message delivered, for assertions
}

func cfgFor(id uint64, peers []uint64) Config {
	return Config{
		ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 1,
		Rand: rand.New(rand.NewPCG(id, 42)),
	}
}

func newNetwork(t *testing.T, n int, opts ...func(*Config)) *network {
	t.Helper()
	nw := &network{t: t, nodes: map[uint64]*testNode{}, cut: map[[2]uint64]bool{}}
	for i := 1; i <= n; i++ {
		nw.ids = append(nw.ids, uint64(i))
	}
	for _, id := range nw.ids {
		cfg := cfgFor(id, nw.ids)
		for _, o := range opts {
			o(&cfg)
		}
		nw.nodes[id] = &testNode{r: New(cfg)}
	}
	return nw
}

// restart rebuilds node id from what it persisted, like a process restart.
func (nw *network) restart(id uint64, opts ...func(*Config)) {
	old := nw.nodes[id]
	cfg := cfgFor(id, nw.ids)
	for _, o := range opts {
		o(&cfg)
	}
	cfg.HardState = old.hs
	cfg.Snapshot = old.snap
	cfg.Entries = old.stable
	nw.nodes[id] = &testNode{r: New(cfg), hs: old.hs, snap: old.snap, stable: old.stable}
}

func (nw *network) isolate(id uint64) {
	for _, o := range nw.ids {
		if o != id {
			nw.cut[[2]uint64{id, o}] = true
			nw.cut[[2]uint64{o, id}] = true
		}
	}
}

func (nw *network) heal() { nw.cut = map[[2]uint64]bool{} }

// stabilize runs every node's Ready loop and delivers messages until the
// network is quiet.
func (nw *network) stabilize() {
	for rounds := 0; ; rounds++ {
		if rounds > 10000 {
			nw.t.Fatal("network did not stabilize")
		}
		var queue []Message
		for _, id := range nw.ids {
			n := nw.nodes[id]
			if !n.r.HasReady() {
				continue
			}
			rd := n.r.Ready()
			n.persist(rd)
			queue = append(queue, rd.Messages...)
			n.applied = append(n.applied, rd.CommittedEntries...)
			n.reads = append(n.reads, rd.ReadStates...)
		}
		if len(queue) == 0 {
			return
		}
		for _, m := range queue {
			if nw.cut[[2]uint64{m.From, m.To}] {
				continue
			}
			nw.sent = append(nw.sent, m)
			if err := nw.nodes[m.To].r.Step(m); err != nil {
				nw.t.Fatal(err)
			}
		}
	}
}

func (nw *network) tick(id uint64, n int) {
	for range n {
		nw.nodes[id].r.Tick()
		nw.stabilize()
	}
}

func (nw *network) tickAll(n int) {
	for range n {
		for _, id := range nw.ids {
			nw.nodes[id].r.Tick()
		}
		nw.stabilize()
	}
}

func (nw *network) elect(id uint64) {
	nw.t.Helper()
	nw.nodes[id].r.Campaign()
	nw.stabilize()
	if r := nw.nodes[id].r.Role(); r != Leader {
		nw.t.Fatalf("node %d is %v after campaigning, want leader", id, r)
	}
}

func (nw *network) leaders() []uint64 {
	var out []uint64
	for _, id := range nw.ids {
		if nw.nodes[id].r.Role() == Leader {
			out = append(out, id)
		}
	}
	return out
}

func (nw *network) propose(id uint64, data string) {
	nw.t.Helper()
	if _, _, err := nw.nodes[id].r.Propose([]byte(data)); err != nil {
		nw.t.Fatal(err)
	}
	nw.stabilize()
}

// appliedData returns the client commands node id has applied, in order.
func (nw *network) appliedData(id uint64) []string {
	var out []string
	for _, e := range nw.nodes[id].applied {
		if e.Type == EntryNormal {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func (nw *network) requireApplied(id uint64, want ...string) {
	nw.t.Helper()
	got := nw.appliedData(id)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		nw.t.Fatalf("node %d applied %v want %v", id, got, want)
	}
}

// compact compacts node id's log and its "disk" up to index, as a driver
// would after writing a snapshot.
func (nw *network) compact(id, index uint64, data string) {
	nw.t.Helper()
	n := nw.nodes[id]
	if err := n.r.Compact(index, []byte(data)); err != nil {
		nw.t.Fatal(err)
	}
	s := n.r.Snapshot()
	var base uint64
	if n.snap != nil {
		base = n.snap.Index
	}
	n.stable = append([]Entry(nil), n.stable[index-base:]...)
	n.snap = &s
}

// drainMessages takes and returns the messages a lone Raft wants to send.
func drainMessages(r *Raft) []Message {
	return r.Ready().Messages
}

func withPreVote(c *Config)     { c.PreVote = true }
func withCheckQuorum(c *Config) { c.CheckQuorum = true }

func withSeed(seed uint64) func(*Config) {
	return func(c *Config) { c.Rand = rand.New(rand.NewPCG(c.ID, seed)) }
}
