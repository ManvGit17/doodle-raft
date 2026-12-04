package chaos

import (
	"testing"
	"time"
)

var nodes = []uint64{1, 2, 3}

func TestHealthyShimDeliversOnce(t *testing.T) {
	s := NewShim(1)
	if d := s.Decide(2); len(d) != 1 || d[0] != 0 {
		t.Fatalf("decide = %v", d)
	}
}

func TestBlockedLinkDropsEverything(t *testing.T) {
	s := NewShim(1)
	s.Set(Rules{2: {Blocked: true}})
	for range 100 {
		if d := s.Decide(2); d != nil {
			t.Fatalf("blocked link delivered %v", d)
		}
	}
	if s.Allowed(2) || !s.Allowed(3) {
		t.Fatal("Allowed disagrees with the rules")
	}
}

func TestDropDupDelayRates(t *testing.T) {
	s := NewShim(7)
	s.Set(Rules{2: {Drop: 0.3, Dup: 0.5, DelayMs: 10, JitterMs: 5}})
	dropped, dup := 0, 0
	const n = 10000
	for range n {
		d := s.Decide(2)
		switch len(d) {
		case 0:
			dropped++
		case 2:
			dup++
		}
		for _, x := range d {
			if x < 10*time.Millisecond || x > 15*time.Millisecond {
				t.Fatalf("delay %v outside [10ms,15ms]", x)
			}
		}
	}
	if dropped < n*25/100 || dropped > n*35/100 {
		t.Fatalf("dropped %d of %d, want about 30%%", dropped, n)
	}
	if delivered := n - dropped; dup < delivered*45/100 || dup > delivered*55/100 {
		t.Fatalf("duplicated %d of %d delivered, want about half", dup, delivered)
	}
}

func TestPlanIsolate(t *testing.T) {
	r, err := Plan(nodes, nil, Action{Action: "isolate", Node: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !r[1][2].Blocked || !r[1][3].Blocked || !r[2][1].Blocked || !r[3][1].Blocked {
		t.Fatalf("node 1 not cut off: %+v", r)
	}
	if r[2][3].Blocked || r[3][2].Blocked {
		t.Fatalf("2 and 3 must still talk: %+v", r)
	}
}

func TestPlanPartitionAndHeal(t *testing.T) {
	r, err := Plan(nodes, nil, Action{Action: "partition", Groups: [][]uint64{{1, 2}, {3}}})
	if err != nil {
		t.Fatal(err)
	}
	if r[1][2].Blocked || !r[1][3].Blocked || !r[3][2].Blocked {
		t.Fatalf("partition rules %+v", r)
	}
	healed, _ := Plan(nodes, r, Action{Action: "heal"})
	for _, n := range nodes {
		if len(healed[n]) != 0 {
			t.Fatalf("heal left rules on %d: %+v", n, healed[n])
		}
	}
}

func TestPlanOneWayBlock(t *testing.T) {
	r, err := Plan(nodes, nil, Action{Action: "block", From: 1, To: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !r[1][2].Blocked || r[2][1].Blocked {
		t.Fatalf("one-way block %+v", r)
	}
}

func TestPlanSlowLinkBothWays(t *testing.T) {
	r, err := Plan(nodes, nil, Action{Action: "link", From: 1, To: 2, Link: Link{DelayMs: 200}})
	if err != nil {
		t.Fatal(err)
	}
	if r[1][2].DelayMs != 200 || r[2][1].DelayMs != 200 {
		t.Fatalf("slow link %+v", r)
	}
	// Setting a zero link removes the rule.
	r, _ = Plan(nodes, r, Action{Action: "link", From: 1, To: 2})
	if len(r[1]) != 0 || len(r[2]) != 0 {
		t.Fatalf("zero link not removed: %+v", r)
	}
}

func TestPlanRejectsUnknown(t *testing.T) {
	bad := []Action{
		{Action: "explode"},
		{Action: "isolate", Node: 9},
		{Action: "partition", Groups: [][]uint64{{9}}},
		{Action: "block", From: 1, To: 1},
		{Action: "link", From: 0, To: 2},
	}
	for _, a := range bad {
		if _, err := Plan(nodes, nil, a); err == nil {
			t.Errorf("%+v accepted", a)
		}
	}
}
