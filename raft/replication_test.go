package raft

import (
	"fmt"
	"testing"
)

// follower returns a lone follower in term `term` holding entries with the
// given terms, plus a helper that feeds it one AppendEntries from node 2.
func follower(t *testing.T, term uint64, logTerms ...uint64) (*Raft, func(Message) Message) {
	t.Helper()
	cfg := cfgFor(1, []uint64{1, 2, 3})
	cfg.HardState = HardState{Term: term}
	cfg.Entries = ents(logTerms...)
	r := New(cfg)
	step := func(m Message) Message {
		m.Type, m.From, m.To = MsgApp, 2, 1
		if err := r.Step(m); err != nil {
			t.Fatal(err)
		}
		msgs := drainMessages(r)
		if len(msgs) != 1 || msgs[0].Type != MsgAppResp {
			t.Fatalf("want one AppResp, got %v", msgs)
		}
		return msgs[0]
	}
	return r, step
}

// AppendEntries rule 1 (pitfall B2): reply false if term < currentTerm, and
// leave the log alone.
func TestAppendRejectsStaleTerm(t *testing.T) {
	r, step := follower(t, 5, 1, 1)
	resp := step(Message{Term: 4, Index: 2, LogTerm: 1, Entries: entsFrom(3, 4)})
	if !resp.Reject || resp.Term != 5 {
		t.Fatalf("resp = %v want rejection with term 5", resp)
	}
	if r.log.lastIndex() != 2 {
		t.Fatalf("stale leader changed the log: last=%d", r.log.lastIndex())
	}
}

// AppendEntries rule 2 (pitfall B2): reply false if the log has no entry at
// prevLogIndex whose term matches prevLogTerm.
func TestAppendRejectsLogMismatch(t *testing.T) {
	cases := []struct {
		name            string
		prevIdx, prevTm uint64
	}{
		{"wrong term at prev", 2, 2},
		{"prev past end of log", 5, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, step := follower(t, 2, 1, 1)
			resp := step(Message{Term: 2, Index: c.prevIdx, LogTerm: c.prevTm, Entries: entsFrom(c.prevIdx+1, 2)})
			if !resp.Reject {
				t.Fatalf("resp = %v want rejection", resp)
			}
			if resp.Match != 2 {
				t.Fatalf("hint = %d want follower's last index 2", resp.Match)
			}
			if fmt.Sprint(termsOf(r.log)) != "[1 1]" {
				t.Fatalf("log changed to %v", termsOf(r.log))
			}
		})
	}
}

// AppendEntries rule 3: if an existing entry conflicts with a new one,
// delete it and all that follow.
func TestAppendTruncatesConflicts(t *testing.T) {
	r, step := follower(t, 3, 1, 1, 2, 2)
	resp := step(Message{Term: 3, Index: 2, LogTerm: 1, Entries: entsFrom(3, 3)})
	if resp.Reject || resp.Match != 3 {
		t.Fatalf("resp = %v", resp)
	}
	if got := fmt.Sprint(termsOf(r.log)); got != "[1 1 3]" {
		t.Fatalf("log = %s want [1 1 3]", got)
	}
}

// A delayed, shorter AppendEntries must not cut off entries a newer one
// appended (pitfall B2: only conflicts truncate).
func TestAppendKeepsMatchingSuffix(t *testing.T) {
	r, step := follower(t, 2, 1, 2, 2, 2)
	resp := step(Message{Term: 2, Index: 1, LogTerm: 1, Entries: entsFrom(2, 2)})
	if resp.Reject || resp.Match != 2 {
		t.Fatalf("resp = %v", resp)
	}
	if r.log.lastIndex() != 4 {
		t.Fatalf("matching suffix was dropped: last=%d", r.log.lastIndex())
	}
}

// AppendEntries rule 5 (pitfall B3): commitIndex = min(leaderCommit, index
// of last new entry), not min(leaderCommit, last log index). The follower's
// entries 3..5 are from an old term and were never checked against this
// leader, so they must not be marked committed.
func TestFollowerCommitBoundedByLastNewEntry(t *testing.T) {
	r, step := follower(t, 2, 1, 1, 1, 1, 1)
	step(Message{Term: 2, Index: 2, LogTerm: 1, Commit: 5})
	if r.log.commit != 2 {
		t.Fatalf("commit = %d want 2 (the buggy rule gives 5)", r.log.commit)
	}
}

// Pitfall B5: heartbeats are AppendEntries carrying prevLogIndex,
// prevLogTerm and the commit index, not a separate RPC.
func TestHeartbeatIsAppendEntries(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.propose(1, "x")
	l := nw.nodes[1].r
	l.Tick() // heartbeat tick is 1
	msgs := drainMessages(l)
	if len(msgs) != 2 {
		t.Fatalf("want 2 heartbeats, got %v", msgs)
	}
	for _, m := range msgs {
		if m.Type != MsgApp || m.Commit != l.log.commit || m.Index != l.log.lastIndex() || m.LogTerm != l.Term() {
			t.Fatalf("heartbeat %v is not a full AppendEntries", m)
		}
	}
}

// Pitfall B5: a follower that missed the commit learns it from the next
// heartbeat.
func TestHeartbeatAdvancesFollowerCommit(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.cut[[2]uint64{1, 3}] = true
	nw.propose(1, "x")
	if c := nw.nodes[3].r.log.commit; c == nw.nodes[1].r.log.commit {
		t.Fatalf("setup: node 3 already has commit %d", c)
	}
	nw.heal()
	nw.tick(1, 1)
	if a, b := nw.nodes[3].r.log.commit, nw.nodes[1].r.log.commit; a != b {
		t.Fatalf("follower commit %d, leader %d after heartbeat", a, b)
	}
	nw.requireApplied(3, "x")
}

// Figure 2, "Leaders": commit N if a majority has matchIndex >= N and
// log[N].term == currentTerm.
func TestLeaderCommitsMajorityCurrentTerm(t *testing.T) {
	nw := newNetwork(t, 5)
	nw.elect(1)
	nw.isolate(4)
	nw.isolate(5)
	nw.propose(1, "a") // 1, 2 and 3 form a majority of 5
	if nw.nodes[1].r.log.commit != 2 {
		t.Fatalf("commit = %d want 2", nw.nodes[1].r.log.commit)
	}
	nw.isolate(3)
	nw.propose(1, "b") // only 1 and 2: not a majority
	if nw.nodes[1].r.log.commit != 2 {
		t.Fatalf("committed without a majority: commit = %d", nw.nodes[1].r.log.commit)
	}
}

// Figure 8: a leader must not commit an entry from an earlier term by
// counting replicas, only by committing an entry of its own term after it.
func TestLeaderDoesNotCommitPreviousTermByCounting(t *testing.T) {
	cfg := cfgFor(1, []uint64{1, 2, 3})
	cfg.HardState = HardState{Term: 2}
	cfg.Entries = ents(1, 2) // entry 2 from term 2, never committed
	r := New(cfg)
	r.Campaign()
	_ = r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 3})
	if r.Role() != Leader {
		t.Fatal("setup: not leader")
	}
	// Node 2 now holds entry 2 (term 2) but not the term-3 no-op at 3.
	_ = r.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 3, Match: 2})
	if r.log.commit != 0 {
		t.Fatalf("entry from term 2 committed by counting replicas: commit=%d", r.log.commit)
	}
	_ = r.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 3, Match: 3})
	if r.log.commit != 3 {
		t.Fatalf("commit = %d want 3 once the term-3 entry is replicated", r.log.commit)
	}
}

// Figure 2, "All servers": apply committed entries in log order, on every
// node, not only on the leader (pitfall B6).
func TestEveryNodeAppliesInOrder(t *testing.T) {
	for _, n := range []int{3, 5} {
		nw := newNetwork(t, n)
		nw.elect(1)
		var want []string
		for i := range 20 {
			s := fmt.Sprintf("cmd-%d", i)
			nw.propose(1, s)
			want = append(want, s)
		}
		nw.tickAll(1)
		for _, id := range nw.ids {
			nw.requireApplied(id, want...)
		}
	}
}

// The leader walks nextIndex back on rejections until the logs match, and
// the follower's conflicting, uncommitted entries are replaced.
func TestNewLeaderOverwritesUncommittedEntries(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.propose(1, "committed")
	nw.isolate(1)
	for i := range 5 {
		nw.propose(1, fmt.Sprintf("lost-%d", i)) // never reaches a majority
	}
	nw.elect(2)
	nw.propose(2, "kept")
	nw.heal()
	nw.tickAll(3)
	if nw.nodes[1].r.Role() != Follower {
		t.Fatalf("old leader is %v", nw.nodes[1].r.Role())
	}
	for _, id := range nw.ids {
		nw.requireApplied(id, "committed", "kept")
	}
}

// A follower that was cut off catches up when the partition heals.
func TestLaggingFollowerCatchesUp(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.isolate(3)
	var want []string
	for i := range 600 { // more than one AppendEntries worth
		s := fmt.Sprint(i)
		nw.propose(1, s)
		want = append(want, s)
	}
	nw.heal()
	nw.tickAll(5)
	nw.requireApplied(3, want...)
}

// Lost AppendEntries in replicate state are resent on the next heartbeat.
func TestDroppedAppendRecoveredByHeartbeat(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.propose(1, "a") // node 3 is now in replicate state
	nw.cut[[2]uint64{1, 3}] = true
	nw.propose(1, "b")
	nw.heal()
	nw.tick(1, 1)
	nw.requireApplied(3, "a", "b")
}

// A deposed leader learns the new term from any reply and steps down;
// entries it accepted while in the minority are discarded.
func TestLeaderInMinorityStepsDownOnHeal(t *testing.T) {
	nw := newNetwork(t, 5)
	nw.elect(1)
	nw.isolate(1)
	nw.propose(1, "doomed")
	nw.elect(3)
	nw.propose(3, "survives")
	nw.heal()
	nw.tick(3, 2)
	if nw.nodes[1].r.Role() != Follower || nw.nodes[1].r.Term() != nw.nodes[3].r.Term() {
		t.Fatalf("old leader: role=%v term=%d", nw.nodes[1].r.Role(), nw.nodes[1].r.Term())
	}
	for _, id := range nw.ids {
		nw.requireApplied(id, "survives")
	}
}

func TestProposeOnFollowerFails(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	if _, _, err := nw.nodes[2].r.Propose([]byte("x")); err != ErrNotLeader {
		t.Fatalf("err = %v want ErrNotLeader", err)
	}
}

// Restarting every node from its persisted state loses no committed entry
// and keeps each node's vote (pitfall B1, at the core level).
func TestRestartFromPersistedState(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.propose(1, "a")
	nw.propose(1, "b")
	for _, id := range nw.ids {
		before := nw.nodes[id].r.hardState()
		nw.restart(id)
		after := nw.nodes[id].r
		if after.Term() != before.Term || after.vote != before.Vote {
			t.Fatalf("node %d restarted with term=%d vote=%d want %+v", id, after.Term(), after.vote, before)
		}
	}
	nw.elect(2)
	nw.propose(2, "c")
	for _, id := range nw.ids {
		nw.requireApplied(id, "a", "b", "c")
	}
}
