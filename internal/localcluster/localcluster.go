// Package localcluster starts a real doodle-raft cluster inside one
// process, on localhost ports, for the linearizability checker and the
// benchmarks. Nodes talk over real gRPC and write real WALs to disk.
package localcluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"time"

	"doodleraft/canvas"
	"doodleraft/chaos"
	"doodleraft/node"
)

// Cluster is a running local cluster.
type Cluster struct {
	IDs   []uint64
	Nodes map[uint64]*node.Node
	dir   string
}

// Options tweak every node's config.
type Options struct {
	Nodes int
	// Dir holds each node's data; a temp dir is created when empty.
	Dir    string
	Config func(*node.Config)
}

func freeAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}

// Start launches the cluster.
func Start(o Options) (*Cluster, error) {
	if o.Nodes == 0 {
		o.Nodes = 3
	}
	dir := o.Dir
	if dir == "" {
		d, err := os.MkdirTemp("", "doodle-raft-*")
		if err != nil {
			return nil, err
		}
		dir = d
	}
	c := &Cluster{Nodes: map[uint64]*node.Node{}, dir: dir}
	raft, httpAddr, control := map[uint64]string{}, map[uint64]string{}, map[uint64]string{}
	for i := 1; i <= o.Nodes; i++ {
		id := uint64(i)
		c.IDs = append(c.IDs, id)
		var err error
		if raft[id], err = freeAddr(); err != nil {
			return nil, err
		}
		if httpAddr[id], err = freeAddr(); err != nil {
			return nil, err
		}
		control[id] = "http://" + httpAddr[id]
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, id := range c.IDs {
		cfg := node.Config{
			ID: id, RaftPeers: raft, ControlPeers: control, PublicURLs: control,
			RaftListen: raft[id], HTTPListen: httpAddr[id],
			DataDir: filepath.Join(dir, fmt.Sprintf("node%d", id)),
			PreVote: true, CheckQuorum: true, Logger: logger,
		}
		if o.Config != nil {
			o.Config(&cfg)
		}
		n, err := node.New(cfg)
		if err != nil {
			c.Close()
			return nil, err
		}
		if err := n.Start(); err != nil {
			c.Close()
			return nil, err
		}
		c.Nodes[id] = n
	}
	return c, nil
}

// Close stops every node and removes the data directory.
func (c *Cluster) Close() {
	for _, n := range c.Nodes {
		n.Close()
	}
	_ = os.RemoveAll(c.dir)
}

// Leader waits for a leader that a majority of up nodes agree on.
func (c *Cluster) Leader(timeout time.Duration) (uint64, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if id := c.AgreedLeader(); id != 0 {
			return id, nil
		}
		time.Sleep(time.Millisecond)
	}
	return 0, errors.New("no leader")
}

// AgreedLeader returns the leader recognised by a majority, or 0.
func (c *Cluster) AgreedLeader() uint64 {
	votes := map[[2]uint64]int{}
	for _, id := range c.IDs {
		s := c.Nodes[id].LocalStatus()
		if s.Up && s.Leader != 0 {
			votes[[2]uint64{s.Leader, s.Term}]++
		}
	}
	for k, v := range votes {
		if v > len(c.IDs)/2 {
			if s := c.Nodes[k[0]].LocalStatus(); s.Up && s.Role == "leader" && s.Term == k[1] {
				return k[0]
			}
		}
	}
	return 0
}

// Chaos runs a chaos action through node 1's controller.
func (c *Cluster) Chaos(a chaos.Action) error {
	return c.Nodes[c.IDs[0]].Chaos(context.Background(), a)
}

// Retryable reports whether a Submit error means "try again".
func Retryable(err error) bool {
	return errors.Is(err, node.ErrNoLeader) || errors.Is(err, node.ErrLost) || errors.Is(err, node.ErrDown) ||
		errors.Is(err, node.ErrNotLeader) || errors.Is(err, context.DeadlineExceeded)
}

// Submit sends cmd, retrying the same command (same sequence number) on
// retryable errors and rotating through nodes from start, until ctx ends.
func (c *Cluster) Submit(ctx context.Context, cmd canvas.Command, start int, attempt time.Duration) (canvas.Result, error) {
	for i := start; ; i++ {
		n := c.Nodes[c.IDs[i%len(c.IDs)]]
		actx, cancel := context.WithTimeout(ctx, attempt)
		res, err := n.Submit(actx, cmd)
		cancel()
		if err == nil || !Retryable(err) {
			return res, err
		}
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		select {
		case <-time.After(5 * time.Millisecond):
		case <-ctx.Done():
			return res, ctx.Err()
		}
	}
}

// ReadIDs does a linearizable read of the stroke ids, rotating through
// nodes from start on failure until ctx ends.
func (c *Cluster) ReadIDs(ctx context.Context, start int, attempt time.Duration) ([]string, error) {
	for i := start; ; i++ {
		n := c.Nodes[c.IDs[i%len(c.IDs)]]
		actx, cancel := context.WithTimeout(ctx, attempt)
		ids, err := n.ReadIDs(actx)
		cancel()
		if err == nil {
			return ids, nil
		}
		if ctx.Err() != nil {
			return nil, err
		}
		select {
		case <-time.After(5 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
