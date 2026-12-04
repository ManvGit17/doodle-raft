package sim

import (
	"errors"
	"flag"
	"testing"
)

var (
	seeds    = flag.Int("sim.seeds", 150, "number of seeds TestSimulator runs")
	steps    = flag.Int("sim.steps", 3000, "steps per simulated run")
	seedFlag = flag.Uint64("sim.seed", 0, "seed for TestReplay")
)

// TestSimulator runs many seeded fault schedules and checks the four Raft
// safety properties after every step. `make verify` runs thousands.
func TestSimulator(t *testing.T) {
	var total Result
	for seed := uint64(1); seed <= uint64(*seeds); seed++ {
		o := Defaults(seed)
		o.Steps = *steps
		// Cover plain Raft as well as Raft with pre-vote and check-quorum.
		o.PreVote = seed%3 != 0
		o.CheckQuorum = seed%2 == 0
		r := Run(o)
		if r.Violation != nil {
			t.Fatal(r.Violation)
		}
		total.Crashes += r.Crashes
		total.TornSaves += r.TornSaves
		total.Elections += r.Elections
		total.Snapshots += r.Snapshots
		total.Partitions += r.Partitions
		total.Committed += r.Committed
	}
	t.Logf("%d seeds: %d committed, %d elections, %d crashes (%d torn writes), %d partitions, %d snapshots",
		*seeds, total.Committed, total.Elections, total.Crashes, total.TornSaves, total.Partitions, total.Snapshots)
	if total.Committed == 0 || total.Crashes == 0 || total.Partitions == 0 {
		t.Fatal("the fault mix did nothing; the simulator is not exercising Raft")
	}
}

// TestReplay reruns one seed, e.g. `go test ./sim -run TestReplay -sim.seed=42 -v`.
func TestReplay(t *testing.T) {
	if *seedFlag == 0 {
		t.Skip("set -sim.seed to replay a run")
	}
	o := Defaults(*seedFlag)
	o.Steps = *steps
	r := Run(o)
	t.Logf("%+v", r)
	if r.Violation != nil {
		t.Fatal(r.Violation)
	}
}

// The same seed gives the same run, which is what makes replay possible.
func TestDeterministic(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		a, b := Run(Defaults(seed)), Run(Defaults(seed))
		if a.Violation != nil {
			t.Fatal(a.Violation)
		}
		if a != b {
			t.Fatalf("seed %d ran differently:\n%+v\n%+v", seed, a, b)
		}
	}
}

// Phase 2 acceptance (pitfall B1): kill and restart nodes at random points,
// including in the middle of WAL writes, thousands of times. There must
// never be two leaders in a term or a lost committed entry.
func TestCrashRestartSafety(t *testing.T) {
	crashes, torn := 0, 0
	for seed := uint64(1); crashes < 3000; seed++ {
		o := Defaults(seed)
		o.Nodes = 3
		o.CrashProb, o.TornSaveProb, o.RestartProb = 0.03, 0.02, 0.1
		o.PartitionProb, o.DropProb, o.DupProb = 0, 0, 0
		r := Run(o)
		if r.Violation != nil {
			t.Fatal(r.Violation)
		}
		crashes += r.Crashes
		torn += r.TornSaves
	}
	t.Logf("%d crashes, %d of them inside a WAL write", crashes, torn)
}

// The checker is only worth something if it fails on a broken Raft. A node
// that forgets its term, vote and log on restart (the in-memory bug) must
// be caught.
func TestSimulatorCatchesForgetfulVotes(t *testing.T) {
	for seed := uint64(1); seed <= 300; seed++ {
		o := Defaults(seed)
		o.Nodes = 3
		o.CrashProb, o.RestartProb = 0.03, 0.2
		o.ForgetOnRestart = true
		r := Run(o)
		var v *Violation
		if errors.As(r.Violation, &v) {
			t.Logf("caught on seed %d: %v", seed, v)
			return
		}
	}
	t.Fatal("simulator never detected a node that forgets its state on restart")
}
