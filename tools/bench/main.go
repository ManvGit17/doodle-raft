// Command bench measures doodle-raft on this machine and writes the numbers,
// with the exact command and environment, to bench/results/.
//
//	go run ./tools/bench            # everything (a few minutes)
//	go run ./tools/bench -only election -trials 50
//
// Clusters run in one process on localhost with real gRPC, real WAL files
// and fsync, and the default timing (50 ms tick, 500-1000 ms election
// timeout, 100 ms heartbeat).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"doodleraft/canvas"
	"doodleraft/chaos"
	"doodleraft/internal/localcluster"
	"doodleraft/node"
)

var (
	only     = flag.String("only", "", "run one benchmark: election, commit or snapshot")
	trials   = flag.Int("trials", 40, "leader kills for the election benchmark")
	clients  = flag.Int("clients", 32, "concurrent clients for the commit benchmark")
	duration = flag.Duration("duration", 5*time.Second, "length of each commit benchmark run")
	entries  = flag.Int("entries", 10000, "entries a follower misses in the snapshot benchmark")
	out      = flag.String("out", filepath.Join("bench", "results"), "results directory")
)

type stats struct {
	N                  int
	P50, P90, P99, Max time.Duration
}

func summarize(ds []time.Duration) stats {
	slices.Sort(ds)
	at := func(p float64) time.Duration {
		if len(ds) == 0 {
			return 0
		}
		i := int(p * float64(len(ds)-1))
		return ds[i]
	}
	return stats{N: len(ds), P50: at(0.50), P90: at(0.90), P99: at(0.99), Max: at(1)}
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1f ms", float64(d.Microseconds())/1000) }

type results struct {
	Command     string             `json:"command"`
	Date        string             `json:"date"`
	Environment map[string]string  `json:"environment"`
	Election    *stats             `json:"election,omitempty"`
	Commit      map[string]*commit `json:"commit,omitempty"`
	Snapshot    *snapshot          `json:"snapshot,omitempty"`
}

type commit struct {
	Nodes      int     `json:"nodes"`
	Clients    int     `json:"clients"`
	Ops        int     `json:"ops"`
	Throughput float64 `json:"opsPerSec"`
	Latency    stats   `json:"latency"`
}

type snapshot struct {
	Missed        int           `json:"missedEntries"`
	CatchUp       time.Duration `json:"catchUp"`
	SnapshotIndex uint64        `json:"followerSnapshotIndex"`
	LeaderLog     uint64        `json:"leaderLogEntriesAfterCompaction"`
}

func main() {
	flag.Parse()
	r := results{
		Command: "go run ./tools/bench " + strings.Join(os.Args[1:], " "),
		Date:    time.Now().Format("2006-01-02"),
		Environment: map[string]string{
			"os": runtime.GOOS, "arch": runtime.GOARCH, "cpus": fmt.Sprint(runtime.NumCPU()), "go": runtime.Version(),
		},
		Commit: map[string]*commit{},
	}
	run := func(name string) bool { return *only == "" || *only == name }
	if run("election") {
		s, err := benchElection(*trials)
		check(err)
		r.Election = &s
	}
	if run("commit") {
		for _, n := range []int{3, 5} {
			c, err := benchCommit(n, *clients, *duration)
			check(err)
			r.Commit[fmt.Sprintf("%d-nodes", n)] = c
		}
	}
	if run("snapshot") {
		s, err := benchSnapshot(*entries)
		check(err)
		r.Snapshot = s
	}
	check(write(r))
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func stroke(client string, seq uint64) canvas.Command {
	return canvas.Command{Client: client, Seq: seq, Op: canvas.OpStroke,
		Stroke: &canvas.Stroke{ID: fmt.Sprintf("%s-%d", client, seq), Color: "#4cc9f0", Size: 4, Points: []canvas.Point{{0.1, 0.1}, {0.2, 0.3}, {0.4, 0.2}}}}
}

// benchElection kills the leader and times how long until a majority
// agrees on a new one.
func benchElection(trials int) (stats, error) {
	fmt.Printf("election: %d leader kills, 3 nodes\n", trials)
	c, err := localcluster.Start(localcluster.Options{Nodes: 3})
	if err != nil {
		return stats{}, err
	}
	defer c.Close()
	var ds []time.Duration
	for i := range trials {
		lead, err := c.Leader(10 * time.Second)
		if err != nil {
			return stats{}, err
		}
		// Let followers settle into steady heartbeats first.
		time.Sleep(300 * time.Millisecond)
		t0 := time.Now()
		c.Nodes[lead].Crash(1500 * time.Millisecond)
		for {
			if l := c.AgreedLeader(); l != 0 && l != lead {
				break
			}
			if time.Since(t0) > 10*time.Second {
				return stats{}, fmt.Errorf("no new leader after killing %d", lead)
			}
			time.Sleep(500 * time.Microsecond)
		}
		ds = append(ds, time.Since(t0))
		fmt.Printf("  kill %2d: new leader in %s\n", i+1, ms(ds[len(ds)-1]))
		// Wait for the killed node to come back before the next trial.
		for !c.Nodes[lead].LocalStatus().Up {
			time.Sleep(10 * time.Millisecond)
		}
	}
	return summarize(ds), nil
}

// benchCommit runs closed-loop clients against the leader; latency is from
// Submit to the acknowledgement, which comes after commit and apply.
func benchCommit(nodes, clients int, d time.Duration) (*commit, error) {
	fmt.Printf("commit: %d nodes, %d clients, %v\n", nodes, clients, d)
	c, err := localcluster.Start(localcluster.Options{Nodes: nodes})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	lead, err := c.Leader(10 * time.Second)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	var mu sync.Mutex
	var lat []time.Duration
	var wg sync.WaitGroup
	start := time.Now()
	for k := range clients {
		wg.Go(func() {
			client := fmt.Sprintf("bench-%d", k)
			var mine []time.Duration
			for seq := uint64(1); ctx.Err() == nil; seq++ {
				t0 := time.Now()
				if _, err := c.Nodes[lead].Submit(context.Background(), stroke(client, seq)); err != nil {
					continue
				}
				mine = append(mine, time.Since(t0))
			}
			mu.Lock()
			lat = append(lat, mine...)
			mu.Unlock()
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	res := &commit{Nodes: nodes, Clients: clients, Ops: len(lat), Throughput: float64(len(lat)) / elapsed.Seconds(), Latency: summarize(lat)}
	fmt.Printf("  %d ops, %.0f ops/s, p50 %s, p99 %s\n", res.Ops, res.Throughput, ms(res.Latency.P50), ms(res.Latency.P99))
	return res, nil
}

// benchSnapshot cuts a follower off, writes entries until the leader has
// compacted past what the follower has, heals, and times the catch-up.
func benchSnapshot(n int) (*snapshot, error) {
	fmt.Printf("snapshot: follower misses %d entries\n", n)
	c, err := localcluster.Start(localcluster.Options{Nodes: 3, Config: func(cfg *node.Config) { cfg.SnapshotEvery = 2000 }})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	lead, err := c.Leader(10 * time.Second)
	if err != nil {
		return nil, err
	}
	var lag uint64
	for _, id := range c.IDs {
		if id != lead {
			lag = id
			break
		}
	}
	if err := c.Chaos(chaos.Action{Action: "isolate", Node: lag}); err != nil {
		return nil, err
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for k := range 32 {
		wg.Go(func() {
			client := fmt.Sprintf("snap-%d", k)
			for seq := uint64(1); next.Add(1) <= int64(n); seq++ {
				if _, err := c.Submit(context.Background(), stroke(client, seq), int(lead-1), 2*time.Second); err != nil {
					fmt.Fprintln(os.Stderr, "write failed:", err)
				}
			}
		})
	}
	wg.Wait()
	ls := c.Nodes[lead].LocalStatus()
	t0 := time.Now()
	if err := c.Chaos(chaos.Action{Action: "heal"}); err != nil {
		return nil, err
	}
	for c.Nodes[lag].LocalStatus().Applied < ls.Commit {
		if time.Since(t0) > time.Minute {
			return nil, fmt.Errorf("follower did not catch up")
		}
		time.Sleep(time.Millisecond)
	}
	res := &snapshot{Missed: n, CatchUp: time.Since(t0), SnapshotIndex: c.Nodes[lag].LocalStatus().SnapshotIndex,
		LeaderLog: ls.LastIndex - ls.SnapshotIndex}
	if res.SnapshotIndex == 0 {
		return nil, fmt.Errorf("follower caught up without a snapshot")
	}
	fmt.Printf("  caught up in %s via snapshot at %d\n", ms(res.CatchUp), res.SnapshotIndex)
	return res, nil
}

func write(r results) error {
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}
	b, _ := json.MarshalIndent(r, "", "  ")
	if err := os.WriteFile(filepath.Join(*out, "latest.json"), append(b, '\n'), 0o644); err != nil {
		return err
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "# Benchmark results\n\nProduced by `%s` on %s.\n\n", strings.TrimSpace(r.Command), r.Date)
	fmt.Fprintf(&sb, "Environment: %s/%s, %s CPUs, %s. One process, localhost gRPC, WAL with fsync on the local disk.\n\n",
		r.Environment["os"], r.Environment["arch"], r.Environment["cpus"], r.Environment["go"])
	fmt.Fprintf(&sb, "Timing: 50 ms tick, election timeout 500-1000 ms (randomised), heartbeat 100 ms, pre-vote and check-quorum on.\n\n")
	if e := r.Election; e != nil {
		fmt.Fprintf(&sb, "## Leader election after the leader is killed (3 nodes, %d kills)\n\n", e.N)
		fmt.Fprintf(&sb, "| p50 | p90 | p99 | max |\n|---|---|---|---|\n| %s | %s | %s | %s |\n\n", ms(e.P50), ms(e.P90), ms(e.P99), ms(e.Max))
		fmt.Fprintf(&sb, "Measured from the kill until a majority agrees on a new leader. Most of it is the election timeout itself: followers must first stop hearing heartbeats.\n\n")
	}
	if len(r.Commit) > 0 {
		fmt.Fprintf(&sb, "## Commit latency and throughput\n\nClosed-loop clients write strokes to the leader; latency is until the acknowledgement, which is sent only after commit and apply.\n\n")
		fmt.Fprintf(&sb, "| nodes | clients | ops | ops/s | p50 | p99 |\n|---|---|---|---|---|---|\n")
		for _, k := range []string{"3-nodes", "5-nodes"} {
			if c := r.Commit[k]; c != nil {
				fmt.Fprintf(&sb, "| %d | %d | %d | %.0f | %s | %s |\n", c.Nodes, c.Clients, c.Ops, c.Throughput, ms(c.Latency.P50), ms(c.Latency.P99))
			}
		}
		sb.WriteString("\n")
	}
	if s := r.Snapshot; s != nil {
		fmt.Fprintf(&sb, "## Follower recovery through a snapshot\n\nA follower is cut off while %d entries are written (snapshot every 2000), then the partition heals.\n\n", s.Missed)
		fmt.Fprintf(&sb, "| catch-up time | follower snapshot index | leader log after compaction |\n|---|---|---|\n| %s | %d | %d entries |\n", ms(s.CatchUp), s.SnapshotIndex, s.LeaderLog)
	}
	if err := os.WriteFile(filepath.Join(*out, "latest.md"), []byte(sb.String()), 0o644); err != nil {
		return err
	}
	fmt.Println("wrote", filepath.Join(*out, "latest.md"))
	return nil
}
