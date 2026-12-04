package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"doodleraft/canvas"
	"doodleraft/wal"
)

// testCluster runs n real nodes in this process on localhost ports, each
// with an in-memory disk that survives simulated crashes.
type testCluster struct {
	t     *testing.T
	nodes map[uint64]*Node
	ids   []uint64
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func startCluster(t *testing.T, n int, opts ...func(*Config)) *testCluster {
	t.Helper()
	raftAddrs, httpAddrs := map[uint64]string{}, map[uint64]string{}
	control, public := map[uint64]string{}, map[uint64]string{}
	var ids []uint64
	for i := 1; i <= n; i++ {
		id := uint64(i)
		ids = append(ids, id)
		raftAddrs[id] = freeAddr(t)
		httpAddrs[id] = freeAddr(t)
		control[id] = "http://" + httpAddrs[id]
		public[id] = "http://" + httpAddrs[id]
	}
	c := &testCluster{t: t, nodes: map[uint64]*Node{}, ids: ids}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, id := range ids {
		cfg := Config{
			ID: id, RaftPeers: raftAddrs, ControlPeers: control, PublicURLs: public,
			RaftListen: raftAddrs[id], HTTPListen: httpAddrs[id],
			FS:   wal.NewMemFS(),
			Tick: 10 * time.Millisecond, ElectionTick: 10, HeartbeatTick: 2,
			PreVote: true, CheckQuorum: true, SnapshotEvery: 500,
			Logger: logger,
		}
		for _, o := range opts {
			o(&cfg)
		}
		nd, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := nd.Start(); err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = nd
	}
	t.Cleanup(func() {
		for _, nd := range c.nodes {
			nd.Close()
		}
	})
	return c
}

// waitFor polls cond until it holds or the timeout passes.
func (c *testCluster) waitFor(what string, timeout time.Duration, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for %s", what)
}

// leader returns the single node that is leader with a majority's
// agreement, waiting for one to exist.
func (c *testCluster) leader() uint64 {
	c.t.Helper()
	var lead uint64
	c.waitFor("a leader", 5*time.Second, func() bool {
		lead = 0
		for _, id := range c.ids {
			s := c.nodes[id].LocalStatus()
			if s.Up && s.Role == "leader" {
				// Must be recognised by a majority, not a stale leader.
				agree := 0
				for _, o := range c.ids {
					if os := c.nodes[o].LocalStatus(); os.Up && os.Leader == id && os.Term == s.Term {
						agree++
					}
				}
				if agree > len(c.ids)/2 {
					lead = id
				}
			}
		}
		return lead != 0
	})
	return lead
}

func (c *testCluster) followerOf(lead uint64) uint64 {
	for _, id := range c.ids {
		if id != lead {
			return id
		}
	}
	return 0
}

// submitRetry is how a well-behaved client writes: same command, same
// sequence number, retried on any retryable error, rotating nodes.
func (c *testCluster) submitRetry(ctx context.Context, cmd canvas.Command, start uint64) (canvas.Result, error) {
	i := int(start)
	for {
		id := c.ids[i%len(c.ids)]
		octx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		res, err := c.nodes[id].Submit(octx, cmd)
		cancel()
		if err == nil {
			return res, nil
		}
		if !retryable(err) || ctx.Err() != nil {
			return res, err
		}
		i++
		select {
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
			return res, ctx.Err()
		}
	}
}

func strokeCmd(client string, seq uint64, id string) canvas.Command {
	return canvas.Command{Client: client, Seq: seq, Op: canvas.OpStroke,
		Stroke: &canvas.Stroke{ID: id, Color: "#22aaff", Size: 5, Points: []canvas.Point{{0.25, 0.5}, {0.75, 0.5}}}}
}

// idsOn reads the canvas on one node, linearizably. Like a real client it
// retries while the node answers "retry" (for example because it has not
// heard from a newly elected leader yet).
func (c *testCluster) idsOn(id uint64) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		actx, acancel := context.WithTimeout(ctx, time.Second)
		ids, err := c.nodes[id].ReadIDs(actx)
		acancel()
		if err == nil || !retryable(err) || ctx.Err() != nil {
			return ids, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// localIDs is what node id has applied, without a read round.
func (c *testCluster) localIDs(id uint64) []string {
	rep := c.nodes[id].current()
	if rep == nil {
		return nil
	}
	return rep.strokeIDs()
}

func (c *testCluster) waitConverged(want int) {
	c.t.Helper()
	c.waitFor(fmt.Sprintf("all nodes to apply %d strokes", want), 10*time.Second, func() bool {
		first := c.localIDs(c.ids[0])
		if len(first) != want {
			return false
		}
		for _, id := range c.ids[1:] {
			if fmt.Sprint(c.localIDs(id)) != fmt.Sprint(first) {
				return false
			}
		}
		return true
	})
}

var errTimeout = errors.New("timeout")

// submitVia sends cmd to one specific node, retrying there (same command,
// same sequence number) while it answers "retry", as a client pinned to
// that node would.
func (c *testCluster) submitVia(id uint64, cmd canvas.Command) (canvas.Result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		actx, acancel := context.WithTimeout(ctx, time.Second)
		res, err := c.nodes[id].Submit(actx, cmd)
		acancel()
		if err == nil || !retryable(err) || ctx.Err() != nil {
			return res, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}
