package raft

import "testing"

// Without pre-vote, a node cut off from the cluster keeps bumping its term.
// When it returns, its high term forces the healthy leader to step down.
// This is the "before" picture for the pre-vote tests below.
func TestWithoutPreVoteRejoiningNodeDisruptsLeader(t *testing.T) {
	nw := newNetwork(t, 3)
	nw.elect(1)
	nw.isolate(3)
	nw.tick(3, 100) // several elections, each in a higher term
	if nw.nodes[3].r.Term() <= nw.nodes[1].r.Term() {
		t.Fatal("setup: isolated node did not raise its term")
	}
	nw.heal()
	nw.tick(3, 1)
	nw.tick(1, 1)
	if nw.nodes[1].r.Role() == Leader && nw.nodes[1].r.Term() == 1 {
		t.Fatal("expected the healthy leader to be disrupted without pre-vote")
	}
}

// With pre-vote, the isolated node never wins a pre-election, so its term
// stays put and the healthy leader is undisturbed when it returns.
func TestPreVoteStopsTermInflation(t *testing.T) {
	nw := newNetwork(t, 3, withPreVote, withCheckQuorum)
	nw.elect(1)
	term := nw.nodes[1].r.Term()
	nw.isolate(3)
	nw.tick(3, 100)
	if got := nw.nodes[3].r.Term(); got != term {
		t.Fatalf("isolated node's term went %d -> %d", term, got)
	}
	nw.heal()
	nw.tickAll(5)
	if l := nw.leaders(); len(l) != 1 || l[0] != 1 || nw.nodes[1].r.Term() != term {
		t.Fatalf("leaders=%v term=%d: rejoining node disrupted the leader", l, nw.nodes[1].r.Term())
	}
}

// A pre-vote request never changes the receiver's term or vote.
func TestPreVoteDoesNotChangeReceiverState(t *testing.T) {
	r := New(cfgFor(1, []uint64{1, 2, 3}))
	_ = r.Step(Message{Type: MsgPreVote, From: 2, To: 1, Term: 4})
	if r.Term() != 0 || r.vote != None {
		t.Fatalf("term=%d vote=%d after pre-vote", r.Term(), r.vote)
	}
	msgs := drainMessages(r)
	if len(msgs) != 1 || msgs[0].Type != MsgPreVoteResp || msgs[0].Reject || msgs[0].Term != 4 {
		t.Fatalf("got %v want a granted pre-vote echoing term 4", msgs)
	}
}

// With pre-vote, an election still happens normally when the leader dies.
func TestPreVoteStillElectsAfterLeaderLoss(t *testing.T) {
	nw := newNetwork(t, 3, withPreVote, withCheckQuorum)
	nw.elect(1)
	nw.isolate(1)
	nw.tickAll(40)
	var leader uint64
	for _, id := range []uint64{2, 3} {
		if nw.nodes[id].r.Role() == Leader {
			leader = id
		}
	}
	if leader == 0 {
		t.Fatal("no new leader among the majority")
	}
}

// Check-quorum: a leader that cannot hear from a majority steps down after
// an election timeout, so clients stop sending it writes that cannot commit.
func TestCheckQuorumLeaderStepsDown(t *testing.T) {
	nw := newNetwork(t, 3, withCheckQuorum)
	nw.elect(1)
	nw.isolate(1)
	nw.tick(1, 2*nw.nodes[1].r.electionTick)
	if nw.nodes[1].r.Role() == Leader {
		t.Fatal("isolated leader kept leading")
	}
}

// Check-quorum: a leader in contact with a majority keeps leading.
func TestCheckQuorumLeaderStaysWithMajority(t *testing.T) {
	nw := newNetwork(t, 3, withCheckQuorum)
	nw.elect(1)
	nw.isolate(3)
	nw.tick(1, 5*nw.nodes[1].r.electionTick)
	if nw.nodes[1].r.Role() != Leader {
		t.Fatal("leader with a majority stepped down")
	}
}

// Leader lease: a follower that has heard from its leader recently ignores
// vote requests, even from a higher term.
func TestLeaseIgnoresVoteWhileLeaderAlive(t *testing.T) {
	nw := newNetwork(t, 3, withCheckQuorum)
	nw.elect(1)
	f := nw.nodes[2].r
	_ = f.Step(Message{Type: MsgVote, From: 3, To: 2, Term: 9, Index: 100, LogTerm: 9})
	if f.Term() == 9 || len(drainMessages(f)) != 0 {
		t.Fatalf("follower in lease answered a vote request (term=%d)", f.Term())
	}
}
