package lincheck

import (
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

var (
	duration = flag.Duration("lin.duration", 6*time.Second, "how long TestLinearizableUnderFaults drives the cluster")
	clients  = flag.Int("lin.clients", 5, "concurrent clients")
	runs     = flag.Int("lin.runs", 1, "independent runs (different seeds)")
	history  = flag.String("lin.history", "", "saved history for TestRecheck")
	checkFor = flag.Duration("lin.checktimeout", 5*time.Minute, "Porcupine search limit")
)

func op(client int, in Input, call, ret int64, out []string) porcupine.Operation {
	o := porcupine.Operation{ClientId: client, Input: in, Call: call, Return: ret}
	if out != nil {
		o.Output = out
	}
	return o
}

// The checker must accept a correct history...
func TestModelAcceptsLinearizableHistory(t *testing.T) {
	h := []porcupine.Operation{
		op(0, Input{Op: "add", ID: "a"}, 0, 10, nil),
		op(1, Input{Op: "add", ID: "b"}, 5, 15, nil), // concurrent with a
		op(2, Input{Op: "read"}, 20, 25, []string{"a", "b"}),
		op(0, Input{Op: "add", ID: "c"}, 30, math.MaxInt64, nil), // outcome unknown
		op(1, Input{Op: "read"}, 40, 45, []string{"a", "b"}),     // c not visible yet: fine
		op(2, Input{Op: "read"}, 50, 55, []string{"a", "b", "c"}),
	}
	if !porcupine.CheckOperations(Model, h) {
		t.Fatal("rejected a linearizable history")
	}
}

// ...and reject the failures Raft exists to prevent.
func TestModelRejectsAnomalies(t *testing.T) {
	cases := map[string][]porcupine.Operation{
		"lost acknowledged write": {
			op(0, Input{Op: "add", ID: "a"}, 0, 10, nil),
			op(1, Input{Op: "read"}, 20, 30, []string{}),
		},
		"duplicate apply": {
			op(0, Input{Op: "add", ID: "a"}, 0, 10, nil),
			op(1, Input{Op: "read"}, 20, 30, []string{"a", "a"}),
		},
		"stale read after a newer read": {
			op(0, Input{Op: "add", ID: "a"}, 0, 10, nil),
			op(1, Input{Op: "read"}, 20, 30, []string{"a"}),
			op(0, Input{Op: "add", ID: "b"}, 40, 50, nil),
			op(2, Input{Op: "read"}, 60, 70, []string{"a", "b"}),
			op(1, Input{Op: "read"}, 80, 90, []string{"a"}),
		},
		"order disagrees between readers": {
			op(0, Input{Op: "add", ID: "a"}, 0, 50, nil),
			op(1, Input{Op: "add", ID: "b"}, 0, 50, nil),
			op(2, Input{Op: "read"}, 60, 70, []string{"a", "b"}),
			op(3, Input{Op: "read"}, 60, 70, []string{"b", "a"}),
		},
	}
	for name, h := range cases {
		if porcupine.CheckOperations(Model, h) {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Phase 7: client histories recorded on a real cluster under partitions,
// crashes and lossy links are linearizable.
func TestLinearizableUnderFaults(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	for i := range *runs {
		seed := uint64(time.Now().UnixNano()) + uint64(i)
		rep, err := Run(Options{Nodes: 3, Clients: *clients, Duration: *duration, Seed: seed, Faults: true, CheckTimeout: *checkFor})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("seed %d: %d ops (%d writes, %d clears, %d reads, %d unknown, %d failed reads), %d faults, checked in %v",
			seed, rep.Ops, rep.Writes, rep.Clears, rep.Reads, rep.Unknown, rep.Failed, len(rep.Faults), rep.CheckTime.Round(time.Millisecond))
		if rep.Writes < 20 || rep.Reads < 20 {
			t.Fatalf("too little traffic to mean anything: %+v", rep)
		}
		if rep.Result != porcupine.Ok {
			path := filepath.Join(os.TempDir(), "doodle-raft-lincheck.html")
			if f, err := os.Create(path); err == nil {
				_ = porcupine.Visualize(Model, rep.Info, f)
				f.Close()
			}
			hist := filepath.Join(os.TempDir(), fmt.Sprintf("doodle-raft-history-%d.json", seed))
			_ = SaveHistory(hist, rep.History)
			t.Fatalf("history is %s; visualization in %s, history in %s (recheck: go test ./lincheck -run TestRecheck -lin.history=%s)", rep.Result, path, hist, hist)
		}
	}
}

// TestRecheck checks a saved history again, e.g. with a longer timeout:
// go test ./lincheck -run TestRecheck -lin.history=FILE -lin.checktimeout=30m -v
func TestRecheck(t *testing.T) {
	if *history == "" {
		t.Skip("set -lin.history")
	}
	h, err := LoadHistory(*history)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	res, _ := porcupine.CheckOperationsVerbose(Model, h, *checkFor)
	t.Logf("%d ops: %s in %v", len(h), res, time.Since(t0).Round(time.Millisecond))
	if res != porcupine.Ok {
		t.Fatal(res)
	}
}

func TestHistoryRoundTrip(t *testing.T) {
	h := []porcupine.Operation{
		op(0, Input{Op: "add", ID: "a"}, 0, 10, nil),
		op(1, Input{Op: "read"}, 20, 30, []string{"a"}),
		op(2, Input{Op: "read"}, 40, 50, []string{}),
	}
	path := filepath.Join(t.TempDir(), "h.json")
	if err := SaveHistory(path, h); err != nil {
		t.Fatal(err)
	}
	back, err := LoadHistory(path)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(back) != fmt.Sprint(h) {
		t.Fatalf("round trip:\n%v\n%v", back, h)
	}
}
