// Package lincheck records client histories against a real doodle-raft
// cluster while faults are injected, and checks them for linearizability
// with Porcupine.
//
// The model is the canvas reduced to what clients can observe: the ordered
// list of stroke ids. A write adds one stroke, a clear empties the list, a
// read returns the list. A write whose outcome is unknown (the client gave
// up) is recorded as pending: it may take effect at any later time, or never.
package lincheck

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"

	"doodleraft/canvas"
	"doodleraft/chaos"
	"doodleraft/internal/localcluster"
)

// Input is one client operation.
type Input struct {
	Op string // "add", "clear", "read"
	ID string // stroke id for "add"
}

// Model is the sequential specification.
var Model = porcupine.Model{
	Init: func() any { return []string(nil) },
	Step: func(state, input, output any) (bool, any) {
		s := state.([]string)
		in := input.(Input)
		switch in.Op {
		case "add":
			return true, append(slices.Clone(s), in.ID)
		case "clear":
			return true, []string(nil)
		case "read":
			out, _ := output.([]string)
			return slices.Equal(out, s), s
		}
		return false, s
	},
	Equal: func(a, b any) bool { return slices.Equal(a.([]string), b.([]string)) },
	Hash: func(state any) uint64 {
		h := fnv.New64a()
		for _, id := range state.([]string) {
			h.Write([]byte(id))
			h.Write([]byte{0})
		}
		return h.Sum64()
	},
	DescribeOperation: func(input, output any) string {
		in := input.(Input)
		switch in.Op {
		case "read":
			out, _ := output.([]string)
			return fmt.Sprintf("read() -> %d strokes", len(out))
		case "add":
			return "add(" + in.ID + ")"
		}
		return in.Op + "()"
	},
	DescribeState: func(state any) string {
		s := state.([]string)
		if len(s) > 6 {
			return fmt.Sprintf("[%s ... %s] (%d)", strings.Join(s[:3], " "), strings.Join(s[len(s)-2:], " "), len(s))
		}
		return fmt.Sprint(s)
	},
}

// Options configures a run.
type Options struct {
	Nodes    int
	Clients  int
	Duration time.Duration
	Seed     uint64
	// Faults enables the chaos schedule: partitions, isolation, crashes and
	// lossy links, changed every few hundred milliseconds.
	Faults bool
	// CheckTimeout bounds the Porcupine search (default 5 minutes).
	CheckTimeout time.Duration
}

// Report is the outcome of a run.
type Report struct {
	Result                  porcupine.CheckResult
	Ops, Writes, Reads      int
	Clears, Unknown, Failed int
	Faults                  []string
	Info                    porcupine.LinearizationInfo
	CheckTime, RunTime      time.Duration
	// History is the recorded history, for saving when a check fails.
	History []porcupine.Operation
}

type recorder struct {
	mu    sync.Mutex
	start time.Time
	ops   []porcupine.Operation
}

func (r *recorder) now() int64 { return int64(time.Since(r.start)) }

func (r *recorder) add(op porcupine.Operation) {
	r.mu.Lock()
	r.ops = append(r.ops, op)
	r.mu.Unlock()
}

// Run starts a cluster, drives clients and faults, and checks the history.
func Run(o Options) (*Report, error) {
	c, err := localcluster.Start(localcluster.Options{Nodes: o.Nodes})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	if _, err := c.Leader(10 * time.Second); err != nil {
		return nil, err
	}
	rec := &recorder{start: time.Now()}
	rep := &Report{}
	ctx, cancel := context.WithTimeout(context.Background(), o.Duration)
	defer cancel()

	var wg sync.WaitGroup
	var statMu sync.Mutex
	for k := range o.Clients {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(o.Seed, uint64(k)))
			client := fmt.Sprintf("lin-%d", k)
			var seq uint64
			for n := 0; ctx.Err() == nil; n++ {
				// Think time keeps the history small enough to check exhaustively.
				time.Sleep(time.Duration(2+rng.IntN(8)) * time.Millisecond)
				roll := rng.IntN(100)
				var kind string
				switch {
				case roll < 6:
					kind = "clear"
				case roll < 55:
					kind = "add"
				default:
					kind = "read"
				}
				target := rng.IntN(len(c.IDs))
				switch kind {
				case "read":
					call := rec.now()
					// Reads retry across nodes like writes do. Frequent successful
					// reads pin down the order of writes, which keeps the check fast.
					rctx, rcancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
					ids, err := c.ReadIDs(rctx, target, 300*time.Millisecond)
					rcancel()
					statMu.Lock()
					if err != nil {
						rep.Failed++ // a failed read observed nothing; leave it out
					} else {
						rep.Reads++
					}
					statMu.Unlock()
					if err == nil {
						rec.add(porcupine.Operation{ClientId: k, Input: Input{Op: "read"}, Call: call, Output: ids, Return: rec.now()})
					}
				default:
					seq++
					cmd := canvas.Command{Client: client, Seq: seq, Op: canvas.OpClear}
					in := Input{Op: "clear"}
					if kind == "add" {
						id := fmt.Sprintf("c%d-%d", k, n)
						in = Input{Op: "add", ID: id}
						cmd = canvas.Command{Client: client, Seq: seq, Op: canvas.OpStroke,
							Stroke: &canvas.Stroke{ID: id, Color: "#ffffff", Size: 2, Points: []canvas.Point{{0.5, 0.5}}}}
					}
					call := rec.now()
					wctx, wcancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
					_, err := c.Submit(wctx, cmd, target, 400*time.Millisecond)
					wcancel()
					ret := rec.now()
					statMu.Lock()
					if kind == "clear" {
						rep.Clears++
					} else {
						rep.Writes++
					}
					if err != nil {
						// Unknown outcome: it may still take effect later.
						rep.Unknown++
						ret = math.MaxInt64
					}
					statMu.Unlock()
					rec.add(porcupine.Operation{ClientId: k, Input: in, Call: call, Return: ret})
				}
			}
		})
	}
	if o.Faults {
		wg.Go(func() { rep.Faults = runFaults(ctx, c, o.Seed) })
	}
	wg.Wait()
	rep.RunTime = time.Since(rec.start)
	_ = c.Chaos(chaos.Action{Action: "heal"})

	rep.Ops = len(rec.ops)
	rep.History = rec.ops
	if o.CheckTimeout == 0 {
		o.CheckTimeout = 5 * time.Minute
	}
	t0 := time.Now()
	rep.Result, rep.Info = porcupine.CheckOperationsVerbose(Model, rec.ops, o.CheckTimeout)
	rep.CheckTime = time.Since(t0)
	return rep, nil
}

// runFaults changes the network or crashes a node every 250-650 ms, and
// heals for a moment between faults so the cluster can make progress.
func runFaults(ctx context.Context, c *localcluster.Cluster, seed uint64) []string {
	rng := rand.New(rand.NewPCG(seed, 0xfa017))
	var log []string
	pick := func() uint64 { return c.IDs[rng.IntN(len(c.IDs))] }
	for {
		var a chaos.Action
		switch rng.IntN(5) {
		case 0:
			a = chaos.Action{Action: "isolate", Node: pick()}
		case 1:
			if l := c.AgreedLeader(); l != 0 {
				a = chaos.Action{Action: "isolate", Node: l}
			} else {
				a = chaos.Action{Action: "isolate", Node: pick()}
			}
		case 2:
			perm := rng.Perm(len(c.IDs))
			cut := 1 + rng.IntN(len(c.IDs)-1)
			var g1, g2 []uint64
			for i, p := range perm {
				if i < cut {
					g1 = append(g1, c.IDs[p])
				} else {
					g2 = append(g2, c.IDs[p])
				}
			}
			a = chaos.Action{Action: "partition", Groups: [][]uint64{g1, g2}}
		case 3:
			a = chaos.Action{Action: "crash", Node: pick(), DownMs: 200 + rng.IntN(500)}
		case 4:
			from := pick()
			to := pick()
			for to == from {
				to = pick()
			}
			a = chaos.Action{Action: "link", From: from, To: to, Link: chaos.Link{Drop: 0.3, Dup: 0.2, JitterMs: 30}}
		}
		if err := c.Chaos(a); err == nil {
			log = append(log, fmt.Sprintf("%s %v %v %d", a.Action, a.Node, a.Groups, a.DownMs))
		}
		select {
		case <-ctx.Done():
			return log
		case <-time.After(time.Duration(250+rng.IntN(400)) * time.Millisecond):
		}
		_ = c.Chaos(chaos.Action{Action: "heal"})
		select {
		case <-ctx.Done():
			return log
		case <-time.After(time.Duration(100+rng.IntN(200)) * time.Millisecond):
		}
	}
}
