// Command doodle-raft runs one node of the cluster. Every node is the same
// binary; flags (or DR_* environment variables) say which one it is.
//
//	doodle-raft -id 1 \
//	  -peers   1=localhost:7001,2=localhost:7002,3=localhost:7003 \
//	  -control 1=http://localhost:8081,2=http://localhost:8082,3=http://localhost:8083 \
//	  -raft-listen :7001 -http-listen :8081 -data data/node1
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"doodleraft/node"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "doodle-raft:", err)
		os.Exit(1)
	}
}

// env returns the DR_ environment variable for a flag, or def.
func env(name, def string) string {
	if v, ok := os.LookupEnv("DR_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))); ok {
		return v
	}
	return def
}

func run(args []string) error {
	fs := flag.NewFlagSet("doodle-raft", flag.ContinueOnError)
	id := fs.Uint64("id", 0, "this node's id (DR_ID)")
	peers := fs.String("peers", env("peers", ""), "id=host:port of every node's Raft address (DR_PEERS)")
	control := fs.String("control", env("control", ""), "id=http://host:port every node's HTTP address, for status and chaos (DR_CONTROL)")
	public := fs.String("public", env("public", ""), "id=URL browsers use per node, for failover (DR_PUBLIC; defaults to -control)")
	raftListen := fs.String("raft-listen", env("raft-listen", ":7000"), "Raft listen address (DR_RAFT_LISTEN)")
	httpListen := fs.String("http-listen", env("http-listen", ":8080"), "HTTP listen address (DR_HTTP_LISTEN)")
	data := fs.String("data", env("data", "data"), "data directory for the WAL and snapshots (DR_DATA)")
	tick := fs.Duration("tick", mustDuration(env("tick", "50ms")), "Raft tick (DR_TICK)")
	electionTicks := fs.Int("election-ticks", mustInt(env("election-ticks", "10")), "election timeout in ticks (DR_ELECTION_TICKS)")
	heartbeatTicks := fs.Int("heartbeat-ticks", mustInt(env("heartbeat-ticks", "2")), "heartbeat interval in ticks (DR_HEARTBEAT_TICKS)")
	snapEvery := fs.Uint64("snapshot-every", uint64(mustInt(env("snapshot-every", "2000"))), "compact the log every N applied entries (DR_SNAPSHOT_EVERY)")
	preVote := fs.Bool("prevote", env("prevote", "true") == "true", "use pre-vote (DR_PREVOTE)")
	checkQuorum := fs.Bool("check-quorum", env("check-quorum", "true") == "true", "use check-quorum (DR_CHECK_QUORUM)")
	if v := env("id", ""); v != "" {
		*id = uint64(mustInt(v))
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *id == 0 {
		return fmt.Errorf("-id is required")
	}
	raftPeers, err := parseMap(*peers)
	if err != nil {
		return fmt.Errorf("-peers: %w", err)
	}
	controlPeers, err := parseMap(*control)
	if err != nil {
		return fmt.Errorf("-control: %w", err)
	}
	publicURLs := controlPeers
	if *public != "" {
		if publicURLs, err = parseMap(*public); err != nil {
			return fmt.Errorf("-public: %w", err)
		}
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	n, err := node.New(node.Config{
		ID: *id, RaftPeers: raftPeers, ControlPeers: controlPeers, PublicURLs: publicURLs,
		RaftListen: *raftListen, HTTPListen: *httpListen, DataDir: *data,
		Tick: *tick, ElectionTick: *electionTicks, HeartbeatTick: *heartbeatTicks,
		PreVote: *preVote, CheckQuorum: *checkQuorum, SnapshotEvery: *snapEvery,
		Logger: logger,
	})
	if err != nil {
		return err
	}
	if err := n.Start(); err != nil {
		return err
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	logger.Info("shutting down")
	n.Close()
	return nil
}

// parseMap parses "1=a,2=b" into {1:"a", 2:"b"}.
func parseMap(s string) (map[uint64]string, error) {
	out := map[uint64]string{}
	if strings.TrimSpace(s) == "" {
		return nil, fmt.Errorf("empty")
	}
	for _, part := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return nil, fmt.Errorf("%q is not id=value", part)
		}
		id, err := strconv.ParseUint(k, 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("bad id %q", k)
		}
		out[id] = v
	}
	return out, nil
}

func mustInt(s string) int {
	v, err := strconv.Atoi(s)
	if err != nil {
		fmt.Fprintf(os.Stderr, "doodle-raft: %q is not a number\n", s)
		os.Exit(2)
	}
	return v
}

func mustDuration(s string) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil {
		fmt.Fprintf(os.Stderr, "doodle-raft: %q is not a duration\n", s)
		os.Exit(2)
	}
	return d
}
