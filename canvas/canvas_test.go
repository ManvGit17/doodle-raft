package canvas

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func cmd(client string, seq uint64, op Op, s *Stroke) []byte {
	b, _ := json.Marshal(Command{Client: client, Seq: seq, Op: op, Stroke: s})
	return b
}

func seg(id string, pts ...Point) *Stroke {
	return &Stroke{ID: id, Color: "#ff8800", Size: 4, Points: pts}
}

func TestStrokeSegmentsExtendOneStroke(t *testing.T) {
	st := New()
	st.Apply(1, cmd("a", 1, OpStroke, seg("s1", Point{0, 0}, Point{0.1, 0.1})))
	_, ev := st.Apply(2, cmd("a", 2, OpStroke, seg("s1", Point{0.2, 0.2})))
	if ev == nil || ev.Op != OpStroke || len(ev.Stroke.Points) != 1 {
		t.Fatalf("event %+v", ev)
	}
	if len(st.Strokes) != 1 || len(st.Strokes[0].Points) != 3 {
		t.Fatalf("strokes %+v", st.Strokes)
	}
}

func TestClear(t *testing.T) {
	st := New()
	st.Apply(1, cmd("a", 1, OpStroke, seg("s1", Point{0, 0})))
	_, ev := st.Apply(2, cmd("b", 1, OpClear, nil))
	if ev == nil || ev.Op != OpClear || len(st.Strokes) != 0 || st.Clears != 1 {
		t.Fatalf("after clear: ev=%+v strokes=%d", ev, len(st.Strokes))
	}
	// A stroke with an id used before the clear starts afresh.
	st.Apply(3, cmd("a", 2, OpStroke, seg("s1", Point{0.5, 0.5})))
	if len(st.Strokes) != 1 || len(st.Strokes[0].Points) != 1 {
		t.Fatalf("strokes %+v", st.Strokes)
	}
}

// Pitfall B6: a command retried after a timeout or a leader change is
// committed twice in the log but applied once.
func TestDuplicateSequenceAppliedOnce(t *testing.T) {
	st := New()
	first, ev1 := st.Apply(1, cmd("a", 1, OpStroke, seg("s1", Point{0, 0})))
	again, ev2 := st.Apply(2, cmd("a", 1, OpStroke, seg("s1", Point{0, 0})))
	if ev1 == nil || ev2 != nil {
		t.Fatalf("events %v %v: the retry must not change the canvas", ev1, ev2)
	}
	if !again.Dup || again.Index != first.Index {
		t.Fatalf("retry result %+v want dup of %+v", again, first)
	}
	if n := len(st.Strokes[0].Points); n != 1 {
		t.Fatalf("stroke has %d points, retry was applied", n)
	}
	// An older sequence number is a duplicate too.
	st.Apply(3, cmd("a", 2, OpStroke, seg("s1", Point{1, 1})))
	if r, _ := st.Apply(4, cmd("a", 1, OpStroke, seg("s1", Point{0, 0}))); !r.Dup {
		t.Fatal("old sequence number applied")
	}
	if n := len(st.Strokes[0].Points); n != 2 {
		t.Fatalf("stroke has %d points want 2", n)
	}
}

// Sessions are per client: the same sequence number from another client is
// a different command.
func TestSessionsArePerClient(t *testing.T) {
	st := New()
	st.Apply(1, cmd("a", 1, OpStroke, seg("s1", Point{0, 0})))
	if r, ev := st.Apply(2, cmd("b", 1, OpStroke, seg("s2", Point{0, 0}))); r.Dup || ev == nil {
		t.Fatalf("client b's first command treated as duplicate: %+v", r)
	}
}

func TestValidation(t *testing.T) {
	long := strings.Repeat("x", MaxIDLen+1)
	many := make([]Point, MaxPointsPerSegment+1)
	cases := map[string]Command{
		"no client":      {Seq: 1, Op: OpClear},
		"no seq":         {Client: "a", Op: OpClear},
		"unknown op":     {Client: "a", Seq: 1, Op: "paint"},
		"no stroke":      {Client: "a", Seq: 1, Op: OpStroke},
		"bad colour":     {Client: "a", Seq: 1, Op: OpStroke, Stroke: &Stroke{ID: "s", Color: "red", Size: 3, Points: []Point{{0, 0}}}},
		"bad size":       {Client: "a", Seq: 1, Op: OpStroke, Stroke: &Stroke{ID: "s", Color: "#000000", Size: 500, Points: []Point{{0, 0}}}},
		"off canvas":     {Client: "a", Seq: 1, Op: OpStroke, Stroke: &Stroke{ID: "s", Color: "#000000", Size: 3, Points: []Point{{2, 0}}}},
		"too many pts":   {Client: "a", Seq: 1, Op: OpStroke, Stroke: &Stroke{ID: "s", Color: "#000000", Size: 3, Points: many}},
		"long stroke id": {Client: "a", Seq: 1, Op: OpStroke, Stroke: &Stroke{ID: long, Color: "#000000", Size: 3, Points: []Point{{0, 0}}}},
	}
	for name, c := range cases {
		if err := c.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
		b, _ := json.Marshal(c)
		st := New()
		if r, ev := st.Apply(1, b); r.Err == "" || ev != nil {
			t.Errorf("%s: applied: %+v", name, r)
		}
	}
}

func TestStrokeLengthCapped(t *testing.T) {
	st := New()
	pts := make([]Point, MaxPointsPerSegment)
	var seq uint64
	for len(st.Strokes) == 0 || len(st.Strokes[0].Points)+MaxPointsPerSegment <= MaxPointsPerStroke {
		seq++
		st.Apply(seq, cmd("a", seq, OpStroke, seg("s", pts...)))
	}
	seq++
	if r, _ := st.Apply(seq, cmd("a", seq, OpStroke, seg("s", pts...))); r.Err == "" {
		t.Fatal("stroke grew past the cap")
	}
}

// Snapshots round-trip everything, including sessions, so deduplication
// still works on a node restored from a snapshot.
func TestSnapshotRoundTrip(t *testing.T) {
	st := New()
	st.Apply(1, cmd("a", 1, OpStroke, seg("s1", Point{0, 0})))
	st.Apply(2, cmd("b", 7, OpStroke, seg("s2", Point{1, 1})))
	back, err := Restore(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back.View(), st.View()) {
		t.Fatalf("view differs:\n%+v\n%+v", back.View(), st.View())
	}
	if r, _ := back.Apply(3, cmd("b", 7, OpStroke, seg("s2", Point{1, 1}))); !r.Dup {
		t.Fatal("session lost in snapshot")
	}
	back.Apply(4, cmd("a", 2, OpStroke, seg("s1", Point{0.5, 0.5})))
	if n := len(back.Strokes[0].Points); n != 2 {
		t.Fatalf("restored stroke index broken: %d points", n)
	}
}

// Two replicas applying the same log end in byte-identical states, even
// after session eviction.
func TestDeterministicAcrossReplicas(t *testing.T) {
	a, b := New(), New()
	for i := uint64(1); i <= MaxSessions+50; i++ {
		c := cmd(fmt.Sprintf("c%d", i%(MaxSessions+10)), i, OpStroke, seg(fmt.Sprintf("s%d", i%7), Point{0.5, 0.5}))
		a.Apply(i, c)
		b.Apply(i, c)
	}
	if string(a.Snapshot()) != string(b.Snapshot()) {
		t.Fatal("replicas diverged")
	}
	if len(a.Sessions) > MaxSessions {
		t.Fatalf("%d sessions, cap is %d", len(a.Sessions), MaxSessions)
	}
}

func TestViewIsACopy(t *testing.T) {
	st := New()
	st.Apply(1, cmd("a", 1, OpStroke, seg("s1", Point{0, 0})))
	v := st.View()
	v.Strokes[0].Points[0] = Point{1, 1}
	if st.Strokes[0].Points[0] != (Point{0, 0}) {
		t.Fatal("View shares memory with the state")
	}
	if got := st.StrokeIDs(); len(got) != 1 || got[0] != "s1" {
		t.Fatalf("ids %v", got)
	}
}
