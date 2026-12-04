package node

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"doodleraft/canvas"
	"doodleraft/chaos"
)

func TestElectsLeaderAndReplicates(t *testing.T) {
	c := startCluster(t, 3)
	lead := c.leader()
	f := c.followerOf(lead)
	// Written through a follower, which forwards to the leader.
	res, err := c.submitVia(f, strokeCmd("t", 1, "s1"))
	if err != nil || res.Err != "" {
		t.Fatalf("submit via follower: %+v %v", res, err)
	}
	for _, id := range c.ids {
		ids, err := c.idsOn(id)
		if err != nil || fmt.Sprint(ids) != "[s1]" {
			t.Fatalf("node %d reads %v %v", id, ids, err)
		}
	}
}

// A2: the cluster view shows every node's role, term, log and commit
// index, and which node leads.
func TestClusterStatus(t *testing.T) {
	c := startCluster(t, 3)
	lead := c.leader()
	// A follower learns of a new leader from its first heartbeat; wait for it.
	c.waitFor("every node to know the leader", 5*time.Second, func() bool {
		for _, id := range c.ids {
			if s := c.nodes[id].LocalStatus(); s.Leader != lead || s.LastIndex == 0 {
				return false
			}
		}
		return true
	})
	resp, err := http.Get("http://" + c.nodes[1].HTTPAddr() + "/api/cluster")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var cs ClusterStatus
	if err := json.NewDecoder(resp.Body).Decode(&cs); err != nil {
		t.Fatal(err)
	}
	if len(cs.Nodes) != 3 {
		t.Fatalf("%d nodes in status", len(cs.Nodes))
	}
	leaders := 0
	for _, s := range cs.Nodes {
		if !s.Up || s.Term == 0 || s.LastIndex == 0 || s.Leader != lead {
			t.Fatalf("incomplete status %+v", s)
		}
		if s.Role == "leader" {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("%d leaders in cluster view", leaders)
	}
}

// B8: every node serves the canvas from its own replicated state.
func TestAnyNodeServesCanvas(t *testing.T) {
	c := startCluster(t, 3)
	c.leader()
	for i := range 5 {
		if _, err := c.submitRetry(context.Background(), strokeCmd("t", uint64(i+1), fmt.Sprintf("s%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range c.ids {
		// A node that has not heard from the leader yet answers 503 "retry";
		// a client tries again, so the test does too.
		var v canvas.View
		c.waitFor(fmt.Sprintf("node %d to serve the canvas", id), 5*time.Second, func() bool {
			resp, err := http.Get("http://" + c.nodes[id].HTTPAddr() + "/api/canvas")
			if err != nil {
				return false
			}
			defer resp.Body.Close()
			return resp.StatusCode == http.StatusOK && json.NewDecoder(resp.Body).Decode(&v) == nil
		})
		if len(v.Strokes) != 5 {
			t.Fatalf("node %d serves %d strokes", id, len(v.Strokes))
		}
	}
}

// B6: a command retried with the same sequence number, even on another
// node, is applied once.
func TestRetryAppliedOnce(t *testing.T) {
	c := startCluster(t, 3)
	lead := c.leader()
	cmd := strokeCmd("client-a", 1, "s1")
	first, err := c.submitVia(lead, cmd)
	if err != nil {
		t.Fatal(err)
	}
	again, err := c.submitVia(c.followerOf(lead), cmd)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Dup || again.Index != first.Index {
		t.Fatalf("retry result %+v, first %+v", again, first)
	}
	v, _ := c.nodes[lead].Read(context.Background())
	if len(v.Strokes) != 1 || len(v.Strokes[0].Points) != 2 {
		t.Fatalf("retry applied twice: %+v", v.Strokes)
	}
}

// B7: a leader cut off from the majority must not acknowledge a write,
// because it can never commit it.
func TestAckOnlyAfterCommit(t *testing.T) {
	c := startCluster(t, 3)
	lead := c.leader()
	if err := c.nodes[lead].Chaos(context.Background(), chaos.Action{Action: "isolate", Node: lead}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	res, err := c.nodes[lead].Submit(ctx, strokeCmd("t", 1, "never"))
	if err == nil {
		t.Fatalf("isolated leader acknowledged a write: %+v", res)
	}
	_ = c.nodes[lead].Chaos(context.Background(), chaos.Action{Action: "heal"})
	newLead := c.leader()
	if _, err := c.submitRetry(context.Background(), strokeCmd("t", 2, "after"), newLead-1); err != nil {
		t.Fatal(err)
	}
	// The unacknowledged write has an unknown outcome: if the old leader wins
	// again after the heal it may still commit it, which Raft allows. What
	// must hold is that every node ends with the same canvas, ending in the
	// acknowledged write.
	c.waitFor("every node to agree", 10*time.Second, func() bool {
		first := c.localIDs(c.ids[0])
		if len(first) == 0 || first[len(first)-1] != "after" {
			return false
		}
		for _, id := range c.ids[1:] {
			if fmt.Sprint(c.localIDs(id)) != fmt.Sprint(first) {
				return false
			}
		}
		return true
	})
	if ids := c.localIDs(lead); fmt.Sprint(ids) != "[after]" && fmt.Sprint(ids) != "[never after]" {
		t.Fatalf("unexpected canvas %v", ids)
	}
}

// A3 and the Phase 3 acceptance test: kill the leader while a client is
// streaming strokes. No acknowledged stroke is lost and none is applied
// twice (pitfalls B6, B7).
func TestLeaderCrashKeepsDrawing(t *testing.T) {
	c := startCluster(t, 3)
	lead := c.leader()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var acked []string
	var mu sync.Mutex
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		for seq := uint64(1); ; seq++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			id := fmt.Sprintf("s%03d", seq)
			if _, err := c.submitRetry(ctx, strokeCmd("streamer", seq, id), seq); err != nil {
				done <- err
				return
			}
			mu.Lock()
			acked = append(acked, id)
			mu.Unlock()
		}
	}()
	time.Sleep(200 * time.Millisecond)
	c.nodes[lead].Crash(700 * time.Millisecond)
	c.waitFor("a new leader", 5*time.Second, func() bool {
		for _, id := range c.ids {
			if id != lead && c.nodes[id].LocalStatus().Role == "leader" {
				return true
			}
		}
		return false
	})
	time.Sleep(1200 * time.Millisecond) // old leader restarts and catches up
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(acked) < 10 {
		t.Fatalf("only %d strokes acknowledged; drawing stalled", len(acked))
	}
	c.waitConverged(len(acked))
	for _, id := range c.ids {
		if got := c.localIDs(id); !slices.Equal(got, acked) {
			t.Fatalf("node %d has %d strokes, acknowledged %d (lost or duplicated)", id, len(got), len(acked))
		}
	}
}

// B9: a follower that missed more than a snapshot's worth of entries
// rejoins through InstallSnapshot, and the log stays bounded.
func TestLaggingFollowerGetsSnapshot(t *testing.T) {
	c := startCluster(t, 3, func(cfg *Config) { cfg.SnapshotEvery = 25 })
	lead := c.leader()
	lag := c.followerOf(lead)
	_ = c.nodes[lead].Chaos(context.Background(), chaos.Action{Action: "isolate", Node: lag})
	for i := range 120 {
		if _, err := c.submitRetry(context.Background(), strokeCmd("t", uint64(i+1), fmt.Sprintf("s%03d", i)), lead-1); err != nil {
			t.Fatal(err)
		}
	}
	ls := c.nodes[lead].LocalStatus()
	if ls.SnapshotIndex == 0 || ls.LastIndex-ls.SnapshotIndex > 60 {
		t.Fatalf("leader log not compacted: %+v", ls.Status)
	}
	_ = c.nodes[lead].Chaos(context.Background(), chaos.Action{Action: "heal"})
	c.waitConverged(120)
	if s := c.nodes[lag].LocalStatus(); s.SnapshotIndex == 0 {
		t.Fatalf("lagging follower caught up without a snapshot: %+v", s.Status)
	}
}

// A crashed node restarts from its WAL alone and keeps everything.
func TestCrashedNodeRecoversFromWAL(t *testing.T) {
	c := startCluster(t, 3)
	lead := c.leader()
	for i := range 10 {
		if _, err := c.submitRetry(context.Background(), strokeCmd("t", uint64(i+1), fmt.Sprintf("s%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	c.waitConverged(10)
	f := c.followerOf(lead)
	c.nodes[f].Crash(50 * time.Millisecond)
	c.waitFor("restart", 3*time.Second, func() bool { return c.nodes[f].LocalStatus().Up })
	c.waitFor("replay", 3*time.Second, func() bool { return len(c.localIDs(f)) == 10 })
}

// --- WebSocket ---------------------------------------------------------------

type wsTestClient struct {
	t    *testing.T
	conn *websocket.Conn
	msgs chan wsMessage
}

func dialWS(t *testing.T, nd *Node) *wsTestClient {
	t.Helper()
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, "ws://"+nd.HTTPAddr()+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &wsTestClient{t: t, conn: conn, msgs: make(chan wsMessage, 1000)}
	go func() {
		for {
			var m wsMessage
			if err := wsjson.Read(ctx, conn, &m); err != nil {
				close(c.msgs)
				return
			}
			c.msgs <- m
		}
	}()
	t.Cleanup(func() { conn.Close(websocket.StatusNormalClosure, "") })
	return c
}

func (c *wsTestClient) next(typ string) wsMessage {
	c.t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case m, ok := <-c.msgs:
			if !ok {
				c.t.Fatalf("socket closed waiting for %q", typ)
			}
			if m.Type == typ {
				return m
			}
		case <-timeout:
			c.t.Fatalf("no %q message", typ)
		}
	}
}

// do sends cmd and waits for its acknowledgement, resending the same
// command (same sequence number) while the server says "retry", exactly as
// the browser does. Retries are safe because the state machine applies a
// sequence number once.
func (c *wsTestClient) do(cmd canvas.Command) wsMessage {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		c.send(cmd)
		ack := c.next("ack")
		if !ack.Retry || time.Now().After(deadline) {
			return ack
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *wsTestClient) send(cmd canvas.Command) {
	c.t.Helper()
	if err := wsjson.Write(context.Background(), c.conn, wsMessage{Type: "op", Cmd: &cmd}); err != nil {
		c.t.Fatal(err)
	}
}

// A1: two browsers on different nodes see each other's strokes live.
func TestTwoClientsSeeEachOther(t *testing.T) {
	c := startCluster(t, 3)
	c.leader()
	a, b := dialWS(t, c.nodes[1]), dialWS(t, c.nodes[2])
	a.next("reset")
	b.next("reset")
	if ack := a.do(strokeCmd("a", 1, "from-a")); !ack.OK || ack.Seq != 1 {
		t.Fatalf("ack %+v", ack)
	}
	ev := b.next("event")
	if ev.Event == nil || ev.Event.Stroke == nil || ev.Event.Stroke.ID != "from-a" {
		t.Fatalf("b got %+v", ev)
	}
}

// A4: a browser that joins late gets the whole canvas.
func TestLateJoinerSeesCanvas(t *testing.T) {
	c := startCluster(t, 3)
	c.leader()
	for i := range 7 {
		if _, err := c.submitRetry(context.Background(), strokeCmd("t", uint64(i+1), fmt.Sprintf("s%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	late := dialWS(t, c.nodes[3])
	if h := late.next("hello"); h.Node != 3 || len(h.URLs) != 3 {
		t.Fatalf("hello %+v", h)
	}
	r := late.next("reset")
	if r.Stale || r.View == nil || len(r.View.Strokes) != 7 {
		t.Fatalf("late joiner got %+v", r)
	}
}

// A5: clear goes through consensus and reaches every browser.
func TestClearReplicates(t *testing.T) {
	c := startCluster(t, 3)
	c.leader()
	a, b := dialWS(t, c.nodes[1]), dialWS(t, c.nodes[3])
	a.next("reset")
	b.next("reset")
	if ack := a.do(strokeCmd("a", 1, "s1")); !ack.OK {
		t.Fatalf("stroke ack %+v", ack)
	}
	if ack := b.do(canvas.Command{Client: "b", Seq: 1, Op: canvas.OpClear}); !ack.OK {
		t.Fatalf("clear ack %+v", ack)
	}
	for {
		ev := a.next("event")
		if ev.Event.Op == canvas.OpClear {
			break
		}
	}
	c.waitConverged(0)
}

// An invalid command is rejected and reported, not retried.
func TestInvalidOpRejected(t *testing.T) {
	c := startCluster(t, 3)
	c.leader()
	a := dialWS(t, c.nodes[1])
	a.next("reset")
	bad := strokeCmd("a", 1, "s1")
	bad.Stroke.Color = "not-a-colour"
	ack := a.do(bad)
	if ack.OK || ack.Retry || !strings.Contains(ack.Err, "colour") {
		t.Fatalf("ack %+v", ack)
	}
}

// When a node crashes, its browsers are disconnected so they can move to
// another node (the UI does this using the URLs from "hello").
func TestCrashDisconnectsBrowsers(t *testing.T) {
	c := startCluster(t, 3)
	c.leader()
	a := dialWS(t, c.nodes[2])
	a.next("reset")
	c.nodes[2].Crash(time.Second)
	select {
	case _, ok := <-a.msgs:
		for ok {
			_, ok = <-a.msgs
		}
	case <-time.After(3 * time.Second):
		t.Fatal("browser still connected to a crashed node")
	}
}
