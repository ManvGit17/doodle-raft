package raft

import (
	"fmt"
	"testing"
)

func collectReads(nw *network, id uint64) []ReadState {
	// stabilize already drained Ready; ReadStates were dropped there, so
	// read them through a fresh Ready after each step instead.
	return nw.nodes[id].r.Ready().ReadStates
}

// ReadIndex: the leader serves a read only after a majority confirms in a
// heartbeat round that it is still the leader.
func TestReadIndexNeedsMajorityAck(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.propose(1, "a")
	l := nw.nodes[1].r
	if err := l.ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	if rs := l.Ready(); len(rs.ReadStates) != 0 {
		t.Fatalf("read released before any ack: %v", rs.ReadStates)
	} else {
		// Deliver the heartbeats by hand and feed back one ack.
		for _, m := range rs.Messages {
			if m.To == 2 {
				_ = nw.nodes[2].r.Step(m)
			}
		}
	}
	for _, m := range nw.nodes[2].r.Ready().Messages {
		_ = l.Step(m)
	}
	rs := collectReads(nw, 1)
	if len(rs) != 1 || rs[0].Context != 7 || rs[0].Index != l.log.commit {
		t.Fatalf("read states = %v want ctx 7 at commit %d", rs, l.log.commit)
	}
}

// A leader cut off from the majority never confirms a read, so it cannot
// return stale data while a new leader accepts writes elsewhere.
func TestReadIndexStalledInMinority(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.isolate(1)
	l := nw.nodes[1].r
	if err := l.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	nw.stabilize()
	nw.tick(1, 3)
	if rs := nw.nodes[1].reads; len(rs) != 0 {
		t.Fatalf("isolated leader released a read: %v", rs)
	}
}

// Before its no-op commits, a new leader's commit index may be behind what
// the previous leader acknowledged, so reads must wait.
func TestReadIndexRefusedBeforeLeaderCommits(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	r.Campaign()
	_ = r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1})
	if err := r.ReadIndex(1); err != ErrNotReady {
		t.Fatalf("err = %v want ErrNotReady", err)
	}
	if err := New(cfgFor(2, []uint64{1, 2, 3})).ReadIndex(1); err != ErrNotLeader {
		t.Fatalf("follower err = %v want ErrNotLeader", err)
	}
}

func TestReadIndexSingleNodeImmediate(t *testing.T) {
	nw := newNetwork(t, 1)
	nw.elect(1)
	l := nw.nodes[1].r
	if err := l.ReadIndex(3); err != nil {
		t.Fatal(err)
	}
	if rs := l.Ready().ReadStates; len(rs) != 1 || rs[0].Context != 3 {
		t.Fatalf("read states %v", rs)
	}
}

// Compaction drops applied entries but replication keeps working.
func TestCompactionKeepsReplicating(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	for i := range 10 {
		nw.propose(1, fmt.Sprint(i))
	}
	nw.compact(1, 8, "state@8")
	if s := nw.nodes[1].r.Status(); s.FirstIndex != 9 || s.SnapshotIndex != 8 {
		t.Fatalf("status after compaction: %+v", s)
	}
	nw.propose(1, "after")
	nw.tickAll(1)
	nw.requireApplied(2, "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "after")
}

// Pitfall B9: a follower that needs compacted entries gets an
// InstallSnapshot and then the entries after it.
func TestCompactionLaggingFollowerGetsSnapshot(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.isolate(3)
	for i := range 20 {
		nw.propose(1, fmt.Sprint(i))
	}
	nw.compact(1, 15, "state@15")
	nw.heal()
	nw.tickAll(3)
	f := nw.nodes[3]
	if f.snap == nil || f.snap.Index != 15 || string(f.snap.Data) != "state@15" {
		t.Fatalf("follower snapshot = %+v", f.snap)
	}
	if got, want := f.r.log.commit, nw.nodes[1].r.log.commit; got != want {
		t.Fatalf("follower commit %d want %d", got, want)
	}
	// After the snapshot, the follower applies entries 16..21 normally.
	nw.propose(1, "next")
	nw.tickAll(1)
	got := nw.appliedData(3)
	if len(got) == 0 || got[len(got)-1] != "next" {
		t.Fatalf("follower applied %v after snapshot", got)
	}
	// And it survives a restart from snapshot plus log.
	nw.restart(3)
	if s := nw.nodes[3].r.Status(); s.SnapshotIndex != 15 || s.LastIndex != nw.nodes[1].r.log.lastIndex() {
		t.Fatalf("restarted follower status %+v", s)
	}
}

// A lost InstallSnapshot is resent after an election timeout.
func TestCompactionSnapshotResentAfterLoss(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.isolate(3)
	for i := range 5 {
		nw.propose(1, fmt.Sprint(i))
	}
	nw.compact(1, 5, "s")
	nw.cut = map[[2]uint64]bool{{1, 3}: true}
	nw.tick(1, 1) // the snapshot is sent and lost
	nw.heal()
	nw.tick(1, 2*nw.nodes[1].r.electionTick)
	if f := nw.nodes[3]; f.snap == nil || f.snap.Index != 5 {
		t.Fatalf("snapshot never arrived: %+v", f.snap)
	}
}

// A snapshot that is older than what the follower already committed is
// ignored and never rolls its log back.
func TestCompactionOldSnapshotIgnored(t *testing.T) {
	cfg := cfgFor(1, []uint64{1, 2, 3})
	cfg.HardState = HardState{Term: 1, Commit: 3}
	cfg.Entries = ents(1, 1, 1)
	r := New(cfg)
	_ = r.Step(Message{Type: MsgSnap, From: 2, To: 1, Term: 1, Snapshot: &Snapshot{Index: 2, Term: 1}})
	if r.log.lastIndex() != 3 || r.log.snap.Index != 0 {
		t.Fatalf("old snapshot changed the log: %+v", r.Status())
	}
}
