package node

import (
	"context"
	"fmt"
	"testing"
	"time"

	"doodleraft/chaos"
)

func (c *testCluster) chaos(a chaos.Action) {
	c.t.Helper()
	if err := c.nodes[c.ids[0]].Chaos(context.Background(), a); err != nil {
		c.t.Fatal(err)
	}
}

func (c *testCluster) role(id uint64) string { return c.nodes[id].LocalStatus().Role }

// Phase 6 scenario: the leader is isolated in a minority. The majority
// elects a new leader and keeps accepting writes; when the partition heals
// the old leader steps down and its uncommitted strokes are discarded.
func TestScenarioLeaderIsolatedInMinority(t *testing.T) {
	c := startCluster(t, 5)
	old := c.leader()
	if _, err := c.submitRetry(context.Background(), strokeCmd("t", 1, "before"), 0); err != nil {
		t.Fatal(err)
	}
	buddy := c.followerOf(old)
	var rest []uint64
	for _, id := range c.ids {
		if id != old && id != buddy {
			rest = append(rest, id)
		}
	}
	c.chaos(chaos.Action{Action: "partition", Groups: [][]uint64{{old, buddy}, rest}})

	// A write sent to the old leader cannot commit.
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	_, err := c.nodes[old].Submit(ctx, strokeCmd("minority", 1, "doomed"))
	cancel()
	if err == nil {
		t.Fatal("minority leader acknowledged a write")
	}
	// The majority side elects a leader and makes progress.
	var newLead uint64
	c.waitFor("a leader on the majority side", 5*time.Second, func() bool {
		for _, id := range rest {
			if c.role(id) == "leader" {
				newLead = id
				return true
			}
		}
		return false
	})
	if _, err := c.submitRetry(context.Background(), strokeCmd("t", 2, "during"), newLead-1); err != nil {
		t.Fatal(err)
	}
	// Check-quorum: the old leader notices it lost the majority.
	c.waitFor("old leader to step down", 3*time.Second, func() bool { return c.role(old) != "leader" })

	c.chaos(chaos.Action{Action: "heal"})
	c.waitConverged(2)
	for _, id := range c.ids {
		if got := fmt.Sprint(c.localIDs(id)); got != "[before during]" {
			t.Fatalf("node %d has %s", id, got)
		}
	}
}

// Phase 6 scenario: a node rejoins after missing many writes and catches
// up, without disturbing the leader (pre-vote).
func TestScenarioStaleNodeRejoins(t *testing.T) {
	c := startCluster(t, 3)
	lead := c.leader()
	termBefore := c.nodes[lead].LocalStatus().Term
	stale := c.followerOf(lead)
	c.chaos(chaos.Action{Action: "isolate", Node: stale})
	for i := range 50 {
		if _, err := c.submitRetry(context.Background(), strokeCmd("t", uint64(i+1), fmt.Sprintf("s%02d", i)), lead-1); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(500 * time.Millisecond) // the isolated node's timers fire repeatedly
	c.chaos(chaos.Action{Action: "heal"})
	c.waitConverged(50)
	if s := c.nodes[lead].LocalStatus(); s.Role != "leader" || s.Term != termBefore {
		t.Fatalf("leader disrupted by the rejoining node: %+v", s.Status)
	}
}

// One-way failure: the leader can send to a follower but not hear back.
// The cluster must keep making progress.
func TestScenarioAsymmetricLink(t *testing.T) {
	c := startCluster(t, 3)
	lead := c.leader()
	f := c.followerOf(lead)
	c.chaos(chaos.Action{Action: "block", From: f, To: lead})
	for i := range 10 {
		if _, err := c.submitRetry(context.Background(), strokeCmd("t", uint64(i+1), fmt.Sprintf("s%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	c.chaos(chaos.Action{Action: "heal"})
	c.waitConverged(10)
}

// Slow, lossy, duplicating and reordering links on every edge: writes are
// slower but still exactly once.
func TestScenarioLossySlowNetwork(t *testing.T) {
	c := startCluster(t, 3)
	c.leader()
	for i, a := range c.ids {
		for _, b := range c.ids[i+1:] {
			c.chaos(chaos.Action{Action: "link", From: a, To: b, Link: chaos.Link{Drop: 0.2, Dup: 0.2, DelayMs: 5, JitterMs: 20}})
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 20 {
		if _, err := c.submitRetry(ctx, strokeCmd("t", uint64(i+1), fmt.Sprintf("s%02d", i)), uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	c.chaos(chaos.Action{Action: "heal"})
	c.waitConverged(20)
}

// The chaos API is reachable over HTTP from any node, and crash restarts
// the target from its WAL.
func TestChaosCrashViaAPI(t *testing.T) {
	c := startCluster(t, 3)
	lead := c.leader()
	c.chaos(chaos.Action{Action: "crash", Node: lead, DownMs: 300})
	c.waitFor("crash", 2*time.Second, func() bool { return !c.nodes[lead].LocalStatus().Up })
	c.waitFor("restart", 3*time.Second, func() bool { return c.nodes[lead].LocalStatus().Up })
	if s := c.nodes[lead].LocalStatus(); s.Crashes != 1 {
		t.Fatalf("crashes = %d", s.Crashes)
	}
	if err := c.nodes[1].Chaos(context.Background(), chaos.Action{Action: "explode"}); err == nil {
		t.Fatal("unknown chaos action accepted")
	}
}
