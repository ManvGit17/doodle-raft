package raft

import "testing"

// Figure 2, "Followers": if the election timeout elapses without hearing
// from a leader, convert to candidate.
func TestFollowerStartsElectionOnTimeout(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	for range 2 * r.electionTick {
		r.Tick()
	}
	if r.Role() != Candidate {
		t.Fatalf("role = %v want candidate", r.Role())
	}
}

// Figure 2, "Candidates": on conversion, increment currentTerm, vote for
// self, reset the election timer and send RequestVote to all others.
func TestCandidateIncrementsTermAndVotesForSelf(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	r.Campaign()
	if r.Term() != 1 || r.vote != 1 {
		t.Fatalf("term=%d vote=%d want 1,1", r.Term(), r.vote)
	}
	msgs := drainMessages(r)
	if len(msgs) != 2 {
		t.Fatalf("sent %d messages want 2", len(msgs))
	}
	for _, m := range msgs {
		if m.Type != MsgVote || m.Term != 1 {
			t.Fatalf("unexpected message %v", m)
		}
	}
}

func TestCandidateBecomesLeaderOnMajority(t *testing.T) {
	for _, n := range []int{1, 3, 5} {
		nw := newNetwork(t, n)
		nw.elect(1)
		if got := nw.leaders(); len(got) != 1 || got[0] != 1 {
			t.Fatalf("%d nodes: leaders = %v", n, got)
		}
	}
}

// Figure 2, "Candidates": if AppendEntries is received from a new leader,
// convert to follower.
func TestCandidateStepsDownOnAppendFromLeader(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	r.Campaign()
	_ = r.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 1})
	if r.Role() != Follower || r.Leader() != 2 {
		t.Fatalf("role=%v leader=%d", r.Role(), r.Leader())
	}
}

// Figure 2, "Candidates": if the election timeout elapses, start a new
// election.
func TestCandidateRestartsElectionOnTimeout(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	r.Campaign()
	for range 2 * r.electionTick {
		r.Tick()
	}
	if r.Term() < 2 || r.Role() != Candidate {
		t.Fatalf("term=%d role=%v want a second election", r.Term(), r.Role())
	}
}

// Pitfall B4: a candidate rejected by a majority stays in its term as a
// follower and keeps its election timer running, so it campaigns again.
func TestLostElectionKeepsTimer(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	r.Campaign()
	drainMessages(r)
	_ = r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Reject: true})
	_ = r.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 1, Reject: true})
	if r.Role() != Follower || r.Term() != 1 {
		t.Fatalf("after losing: role=%v term=%d want follower in term 1", r.Role(), r.Term())
	}
	for range 2 * r.electionTick {
		r.Tick()
	}
	if r.Role() != Candidate || r.Term() != 2 {
		t.Fatalf("timer did not fire again: role=%v term=%d", r.Role(), r.Term())
	}
}

// Pitfall B4: no message, however stale, lowers a node's term.
func TestTermNeverDecreases(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	_ = r.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 5})
	for _, typ := range []MsgType{MsgApp, MsgAppResp, MsgVote, MsgVoteResp, MsgPreVote, MsgPreVoteResp, MsgSnap} {
		_ = r.Step(Message{Type: typ, From: 3, To: 1, Term: 2})
		if r.Term() != 5 {
			t.Fatalf("%v with term 2 changed term to %d", typ, r.Term())
		}
	}
}

// Figure 2, "All servers": if a message has a higher term, set currentTerm
// to it and convert to follower.
func TestHigherTermConvertsToFollower(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	l := nw.nodes[1].r
	_ = l.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 7})
	if l.Role() != Follower || l.Term() != 7 || l.vote != None {
		t.Fatalf("role=%v term=%d vote=%d", l.Role(), l.Term(), l.vote)
	}
}

// RequestVote rule 1: reply false if term < currentTerm.
func TestVoteRejectsStaleTerm(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	_ = r.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 3})
	drainMessages(r)
	_ = r.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 2})
	msgs := drainMessages(r)
	if len(msgs) != 1 || !msgs[0].Reject || msgs[0].Term != 3 {
		t.Fatalf("got %v want a rejection carrying term 3", msgs)
	}
}

// RequestVote rule 2: grant only if votedFor is null or the candidate.
func TestVoteOnlyOncePerTerm(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	_ = r.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 1})
	_ = r.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 1})
	_ = r.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 1}) // retry by the same candidate
	msgs := drainMessages(r)
	want := []bool{false, true, false} // granted, rejected, granted again
	for i, m := range msgs {
		if m.Reject != want[i] {
			t.Fatalf("vote %d: reject=%v want %v (%v)", i, m.Reject, want[i], m)
		}
	}
}

// RequestVote rule 2 and section 5.4.1: grant only to a candidate whose log
// is at least as up to date.
func TestVoteRequiresUpToDateLog(t *testing.T) {
	cases := []struct {
		name          string
		lastIdx, last uint64
		granted       bool
	}{
		{"shorter same term", 1, 2, false},
		{"equal", 2, 2, true},
		{"longer older term", 9, 1, false},
		{"shorter newer term", 1, 3, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := cfgFor(1, []uint64{1, 2, 3})
			cfg.HardState = HardState{Term: 2}
			cfg.Entries = ents(1, 2)
			r := New(cfg)
			_ = r.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 3, Index: c.lastIdx, LogTerm: c.last})
			msgs := drainMessages(r)
			if len(msgs) != 1 || msgs[0].Reject == c.granted {
				t.Fatalf("got %v, want granted=%v", msgs, c.granted)
			}
		})
	}
}

// Granting a vote resets the election timer, so a voter does not start a
// competing election straight away.
func TestGrantingVoteResetsTimer(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	for range r.electionTick - 1 {
		r.Tick()
	}
	_ = r.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 1})
	if r.electionElapsed != 0 {
		t.Fatalf("electionElapsed = %d after granting", r.electionElapsed)
	}
}

func TestOnlyOneLeaderPerTermUnderSplitVotes(t *testing.T) {
	for seed := uint64(0); seed < 50; seed++ {
		nw := newNetwork(t, 5, withSeed(seed))
		leadersByTerm := map[uint64]uint64{}
		for range 200 {
			nw.tickAll(1)
			for _, id := range nw.leaders() {
				term := nw.nodes[id].r.Term()
				if other, ok := leadersByTerm[term]; ok && other != id {
					t.Fatalf("seed %d: two leaders %d and %d in term %d", seed, other, id, term)
				}
				leadersByTerm[term] = id
			}
		}
		if len(leadersByTerm) == 0 {
			t.Fatalf("seed %d: no leader elected", seed)
		}
	}
}
