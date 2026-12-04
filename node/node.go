// Package node runs one doodle-raft server: the Raft core, its WAL, the
// canvas state machine, the transport to other nodes, and the HTTP and
// WebSocket API that browsers use. Every node serves clients; followers
// forward writes to the leader.
package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"doodleraft/canvas"
	"doodleraft/chaos"
	"doodleraft/raft"
	"doodleraft/wal"
)

var (
	// ErrNotLeader means this node is not the leader (internal; callers
	// see ErrNoLeader after forwarding fails).
	ErrNotLeader = errors.New("not the leader")
	// ErrNoLeader means no leader is reachable right now; retry.
	ErrNoLeader = errors.New("no leader reachable, retry")
	// ErrLost means the entry was overwritten in a leader change; retry.
	ErrLost = errors.New("entry lost in a leader change, retry")
	// ErrDown means this node is crashed (by the chaos panel) and restarting.
	ErrDown = errors.New("node is down")
)

// Config configures a node.
type Config struct {
	ID uint64
	// RaftPeers maps every node id to its node-to-node (gRPC) address.
	RaftPeers map[uint64]string
	// ControlPeers maps every node id to the HTTP address other nodes use
	// for status and chaos control, e.g. "http://node2:8080".
	ControlPeers map[uint64]string
	// PublicURLs maps node ids to the URL a browser uses, for failover.
	PublicURLs map[uint64]string

	RaftListen string // e.g. ":7000"
	HTTPListen string // e.g. ":8080"

	// DataDir holds the WAL and snapshots. FS overrides it (tests).
	DataDir string
	FS      wal.FS

	Tick          time.Duration
	ElectionTick  int
	HeartbeatTick int
	PreVote       bool
	CheckQuorum   bool
	// SnapshotEvery compacts the log after this many applied entries.
	SnapshotEvery uint64

	Logger *slog.Logger
}

func (c *Config) defaults() {
	if c.Tick == 0 {
		c.Tick = 50 * time.Millisecond
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 2
	}
	if c.SnapshotEvery == 0 {
		c.SnapshotEvery = 2000
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// Node is one server.
type Node struct {
	cfg   Config
	ids   []uint64
	log   *slog.Logger
	fs    wal.FS
	shim  *chaos.Shim
	trans *transport
	hub   *hub

	grpcSrv *grpc.Server
	httpSrv *http.Server
	raftLn  net.Listener
	httpLn  net.Listener

	mu     sync.Mutex
	rep    *replica // nil while crashed
	closed bool

	readCtx atomic.Uint64
	crashes atomic.Uint64
}

// New builds a node. Call Start to run it.
func New(cfg Config) (*Node, error) {
	cfg.defaults()
	if _, ok := cfg.RaftPeers[cfg.ID]; !ok {
		return nil, fmt.Errorf("node %d is not in the peer list", cfg.ID)
	}
	n := &Node{cfg: cfg, log: cfg.Logger.With("node", cfg.ID), shim: chaos.NewShim(cfg.ID)}
	for id := range cfg.RaftPeers {
		n.ids = append(n.ids, id)
	}
	slices.Sort(n.ids)
	n.fs = cfg.FS
	if n.fs == nil {
		if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
			return nil, err
		}
		n.fs = wal.OSFS{Dir: filepath.Clean(cfg.DataDir)}
	}
	n.hub = newHub()
	return n, nil
}

// Start opens storage, listens and starts serving.
func (n *Node) Start() error {
	t, err := newTransport(n.cfg.ID, n.cfg.RaftPeers, n.shim, n.log)
	if err != nil {
		return err
	}
	n.trans = t
	if err := n.startReplica(); err != nil {
		return err
	}
	if n.raftLn, err = listen(n.cfg.RaftListen); err != nil {
		return err
	}
	n.grpcSrv = grpc.NewServer()
	n.grpcSrv.RegisterService(&serviceDesc, n)
	go func() { _ = n.grpcSrv.Serve(n.raftLn) }()

	if n.httpLn, err = listen(n.cfg.HTTPListen); err != nil {
		return err
	}
	n.httpSrv = &http.Server{Handler: n.routes(), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = n.httpSrv.Serve(n.httpLn) }()
	n.log.Info("node started", "raft", n.raftLn.Addr().String(), "http", n.httpLn.Addr().String())
	return nil
}

// RaftAddr and HTTPAddr report the bound addresses (useful with ":0").
func (n *Node) RaftAddr() string { return n.raftLn.Addr().String() }
func (n *Node) HTTPAddr() string { return n.httpLn.Addr().String() }

// Close stops the node for good.
func (n *Node) Close() {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.closed = true
	rep := n.rep
	n.rep = nil
	n.mu.Unlock()
	if rep != nil {
		rep.stopAndWait()
	}
	n.hub.closeAll()
	if n.httpSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = n.httpSrv.Shutdown(ctx)
		cancel()
	}
	if n.grpcSrv != nil {
		n.grpcSrv.Stop()
	}
	if n.trans != nil {
		n.trans.close()
	}
}

func (n *Node) current() *replica {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.rep
}

func (n *Node) startReplica() error {
	rep, err := openReplica(n)
	if err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		rep.stopAndWait()
		return errors.New("node closed")
	}
	n.rep = rep
	go rep.loop()
	return nil
}

// Crash simulates a process crash: the replica stops, everything in
// memory is lost, connected browsers are dropped, and after down the node
// restarts from its WAL alone.
func (n *Node) Crash(down time.Duration) {
	n.mu.Lock()
	rep := n.rep
	n.rep = nil
	n.mu.Unlock()
	if rep == nil {
		return
	}
	n.crashes.Add(1)
	rep.stopAndWait()
	n.hub.closeAll()
	n.log.Warn("crashed", "downFor", down)
	time.AfterFunc(down, func() {
		if err := n.startReplica(); err != nil {
			n.log.Error("restart failed", "err", err)
			return
		}
		n.log.Info("restarted from WAL")
	})
}

// --- rpcHandler -----------------------------------------------------------

func (n *Node) acceptingRPCs() bool { return n.current() != nil }

func (n *Node) receive(m raft.Message) {
	if rep := n.current(); rep != nil {
		rep.deliver(m)
	}
}

func (n *Node) submitLocal(ctx context.Context, c canvas.Command) (canvas.Result, error) {
	rep := n.current()
	if rep == nil {
		return canvas.Result{}, ErrDown
	}
	return rep.propose(ctx, c)
}

func (n *Node) readIndexLocal(ctx context.Context) (uint64, error) {
	rep := n.current()
	if rep == nil {
		return 0, ErrDown
	}
	return rep.readIndex(ctx, n.readCtx.Add(1))
}

// --- client API -----------------------------------------------------------

// Submit applies a client command through Raft and returns once it is
// committed and applied (pitfall B7: never acknowledge earlier). On a
// follower the command is forwarded to the leader.
func (n *Node) Submit(ctx context.Context, c canvas.Command) (canvas.Result, error) {
	if err := c.Validate(); err != nil {
		return canvas.Result{}, err
	}
	rep := n.current()
	if rep == nil {
		return canvas.Result{}, ErrDown
	}
	res, err := rep.propose(ctx, c)
	if !errors.Is(err, ErrNotLeader) {
		return res, err
	}
	lead := rep.status().Leader
	if lead == raft.None || lead == n.cfg.ID {
		return canvas.Result{}, ErrNoLeader
	}
	err = n.trans.call(ctx, lead, "Submit", &c, &res)
	if errors.Is(err, ErrNotLeader) {
		err = ErrNoLeader
	}
	return res, err
}

// Read returns the canvas with linearizable semantics: it reflects every
// write acknowledged before Read was called (ReadIndex, section 6.4).
func (n *Node) Read(ctx context.Context) (canvas.View, error) {
	rep := n.current()
	if rep == nil {
		return canvas.View{}, ErrDown
	}
	idx, err := n.readIndex(ctx, rep)
	if err != nil {
		return canvas.View{}, err
	}
	if err := rep.waitApplied(ctx, idx); err != nil {
		return canvas.View{}, err
	}
	return rep.view(), nil
}

// ReadIDs is Read, returning only stroke ids (for linearizability checks).
func (n *Node) ReadIDs(ctx context.Context) ([]string, error) {
	rep := n.current()
	if rep == nil {
		return nil, ErrDown
	}
	idx, err := n.readIndex(ctx, rep)
	if err != nil {
		return nil, err
	}
	if err := rep.waitApplied(ctx, idx); err != nil {
		return nil, err
	}
	return rep.strokeIDs(), nil
}

func (n *Node) readIndex(ctx context.Context, rep *replica) (uint64, error) {
	idx, err := rep.readIndex(ctx, n.readCtx.Add(1))
	if !errors.Is(err, ErrNotLeader) {
		return idx, err
	}
	lead := rep.status().Leader
	if lead == raft.None || lead == n.cfg.ID {
		return 0, ErrNoLeader
	}
	var resp readIndexResp
	if err := n.trans.call(ctx, lead, "ReadIndex", &empty{}, &resp); err != nil {
		if errors.Is(err, ErrNotLeader) {
			err = ErrNoLeader
		}
		return 0, err
	}
	return resp.Index, nil
}

// Status is this node's view, for the dashboard.
type Status struct {
	raft.Status
	Up        bool                         `json:"up"`
	Crashes   uint64                       `json:"crashes"`
	Strokes   int                          `json:"strokes"`
	Clients   int                          `json:"clients"`
	Links     chaos.Rules                  `json:"links"`
	Sent      map[uint64]map[string]uint64 `json:"sent"`
	PublicURL string                       `json:"url,omitempty"`
}

// LocalStatus returns this node's status.
func (n *Node) LocalStatus() Status {
	s := Status{Status: raft.Status{ID: n.cfg.ID, Role: "down"}, Crashes: n.crashes.Load(),
		Clients: n.hub.count(), Links: n.shim.Rules(), PublicURL: n.cfg.PublicURLs[n.cfg.ID]}
	if n.trans != nil {
		s.Sent = n.trans.counts()
	}
	if rep := n.current(); rep != nil {
		s.Status = rep.status()
		s.Up = true
		s.Strokes = rep.strokeCount()
	}
	return s
}

// ---------------------------------------------------------------------------
// replica: the part of a node that a crash destroys.

type proposal struct {
	data  []byte
	index uint64
	term  uint64
	ch    chan propResult
}

type propResult struct {
	res canvas.Result
	err error
}

type readReq struct {
	ctx      uint64
	ch       chan readResult
	deadline time.Time
}

type readResult struct {
	index uint64
	err   error
}

type replica struct {
	n   *Node
	r   *raft.Raft
	w   *wal.WAL
	hs  raft.HardState
	log *slog.Logger

	inbox chan raft.Message
	props chan *proposal
	reads chan *readReq
	stop  chan struct{}
	done  chan struct{}

	// Owned by the loop goroutine.
	waiters      map[uint64]*proposal
	pendingReads map[uint64]*readReq

	stMu      sync.RWMutex
	state     *canvas.State
	applied   uint64
	appliedCh chan struct{}

	st atomic.Pointer[raft.Status]
}

func openReplica(n *Node) (*replica, error) {
	w, st, err := wal.Open(n.fs)
	if err != nil {
		return nil, err
	}
	state := canvas.New()
	var applied uint64
	if st.Snapshot != nil {
		if state, err = canvas.Restore(st.Snapshot.Data); err != nil {
			w.Close()
			return nil, err
		}
		applied = st.Snapshot.Index
	}
	if st.TornBytes > 0 {
		n.log.Warn("discarded torn WAL tail", "bytes", st.TornBytes)
	}
	r := raft.New(raft.Config{
		ID: n.cfg.ID, Peers: n.ids,
		ElectionTick: n.cfg.ElectionTick, HeartbeatTick: n.cfg.HeartbeatTick,
		PreVote: n.cfg.PreVote, CheckQuorum: n.cfg.CheckQuorum,
		Rand:      rand.New(rand.NewPCG(n.cfg.ID, uint64(time.Now().UnixNano()))),
		HardState: st.HardState, Snapshot: st.Snapshot, Entries: st.Entries, Applied: applied,
	})
	rep := &replica{
		n: n, r: r, w: w, hs: st.HardState, log: n.log,
		inbox: make(chan raft.Message, 4096), props: make(chan *proposal, 1024), reads: make(chan *readReq, 1024),
		stop: make(chan struct{}), done: make(chan struct{}),
		waiters: map[uint64]*proposal{}, pendingReads: map[uint64]*readReq{},
		state: state, applied: applied, appliedCh: make(chan struct{}),
	}
	s := r.Status()
	rep.st.Store(&s)
	return rep, nil
}

func (rep *replica) stopAndWait() {
	select {
	case <-rep.stop:
	default:
		close(rep.stop)
	}
	<-rep.done
}

func (rep *replica) deliver(m raft.Message) {
	select {
	case rep.inbox <- m:
	case <-rep.stop:
	default: // overloaded: drop, Raft will resend
	}
}

func (rep *replica) status() raft.Status { return *rep.st.Load() }

func (rep *replica) loop() {
	defer close(rep.done)
	defer rep.w.Close()
	defer rep.failAll(ErrDown)
	ticker := time.NewTicker(rep.n.cfg.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-rep.stop:
			return
		case <-ticker.C:
			rep.r.Tick()
		case m := <-rep.inbox:
			_ = rep.r.Step(m)
		case p := <-rep.props:
			rep.handleProposal(p)
		case q := <-rep.reads:
			rep.handleRead(q)
		}
		// Batch whatever else is waiting into the same fsync.
	drain:
		for range 512 {
			select {
			case m := <-rep.inbox:
				_ = rep.r.Step(m)
			case p := <-rep.props:
				rep.handleProposal(p)
			case q := <-rep.reads:
				rep.handleRead(q)
			default:
				break drain
			}
		}
		if err := rep.processReady(); err != nil {
			// Storage failed: stop rather than risk acting on state that
			// is not on disk.
			rep.log.Error("storage failure, stopping replica", "err", err)
			go rep.n.Crash(time.Second)
			return
		}
		s := rep.r.Status()
		rep.st.Store(&s)
	}
}

func (rep *replica) handleProposal(p *proposal) {
	idx, term, err := rep.r.Propose(p.data)
	if err != nil {
		p.ch <- propResult{err: ErrNotLeader}
		return
	}
	p.index, p.term = idx, term
	rep.waiters[idx] = p
}

func (rep *replica) handleRead(q *readReq) {
	err := rep.r.ReadIndex(q.ctx)
	switch {
	case err == nil:
		rep.pendingReads[q.ctx] = q
	case errors.Is(err, raft.ErrNotReady) && time.Now().Before(q.deadline):
		// New leader, no-op not committed yet: try again shortly.
		time.AfterFunc(5*time.Millisecond, func() {
			select {
			case rep.reads <- q:
			case <-rep.stop:
				q.ch <- readResult{err: ErrDown}
			}
		})
	case errors.Is(err, raft.ErrNotLeader):
		q.ch <- readResult{err: ErrNotLeader}
	default:
		q.ch <- readResult{err: ErrNoLeader}
	}
}

// processReady is the driver loop of section 3 of the plan: persist, then
// send, then apply.
func (rep *replica) processReady() error {
	for rep.r.HasReady() {
		rd := rep.r.Ready()
		if rd.HardState != nil {
			rep.hs = *rd.HardState
		}
		if rd.Snapshot != nil {
			if err := rep.w.SaveSnapshot(*rd.Snapshot, rep.hs, nil); err != nil {
				return err
			}
		}
		if err := rep.w.Save(rd.HardState, rd.Entries); err != nil {
			return err
		}
		for _, m := range rd.Messages {
			rep.n.trans.send(m)
		}
		if rd.Snapshot != nil {
			if err := rep.installSnapshot(*rd.Snapshot); err != nil {
				return err
			}
		}
		if len(rd.CommittedEntries) > 0 {
			if err := rep.apply(rd.CommittedEntries); err != nil {
				return err
			}
		}
		for _, rs := range rd.ReadStates {
			if q, ok := rep.pendingReads[rs.Context]; ok {
				delete(rep.pendingReads, rs.Context)
				q.ch <- readResult{index: rs.Index}
			}
		}
	}
	if rep.r.Role() != raft.Leader && len(rep.pendingReads) > 0 {
		for ctx, q := range rep.pendingReads {
			q.ch <- readResult{err: ErrNotLeader}
			delete(rep.pendingReads, ctx)
		}
	}
	return nil
}

func (rep *replica) installSnapshot(s raft.Snapshot) error {
	st, err := canvas.Restore(s.Data)
	if err != nil {
		return err
	}
	rep.stMu.Lock()
	rep.state = st
	view := st.View()
	rep.stMu.Unlock()
	rep.setApplied(s.Index)
	for idx, p := range rep.waiters {
		if idx <= s.Index {
			p.ch <- propResult{err: ErrLost}
			delete(rep.waiters, idx)
		}
	}
	rep.n.hub.broadcast(wsMessage{Type: "reset", Index: s.Index, View: &view})
	return nil
}

func (rep *replica) apply(ents []raft.Entry) error {
	var events []*canvas.Event
	var compact bool
	rep.stMu.Lock()
	for _, e := range ents {
		var res canvas.Result
		if e.Type == raft.EntryNormal {
			var ev *canvas.Event
			res, ev = rep.state.Apply(e.Index, e.Data)
			if ev != nil {
				events = append(events, ev)
				compact = compact || ev.Op == canvas.OpClear
			}
		} else {
			rep.state.Index = e.Index
		}
		if p, ok := rep.waiters[e.Index]; ok {
			delete(rep.waiters, e.Index)
			if p.term == e.Term {
				p.ch <- propResult{res: res}
			} else {
				// Another leader's entry took this index: ours is gone.
				p.ch <- propResult{err: ErrLost}
			}
		}
	}
	last := ents[len(ents)-1].Index
	var snapData []byte
	snap := rep.r.Snapshot()
	if compact || last >= snap.Index+rep.n.cfg.SnapshotEvery {
		snapData = rep.state.Snapshot()
	}
	rep.stMu.Unlock()
	rep.setApplied(last)
	for _, ev := range events {
		rep.n.hub.broadcast(wsMessage{Type: "event", Index: ev.Index, Event: ev})
	}
	if snapData != nil {
		return rep.compact(last, snapData)
	}
	return nil
}

// compact takes a snapshot at index (pitfall B9). A clear is a natural
// snapshot point: the snapshot after it is nearly empty.
func (rep *replica) compact(index uint64, data []byte) error {
	if err := rep.r.Compact(index, data); err != nil {
		if errors.Is(err, raft.ErrCompacted) {
			return nil
		}
		return err
	}
	st := rep.r.Status()
	return rep.w.SaveSnapshot(rep.r.Snapshot(), rep.hs, rep.r.Entries(st.SnapshotIndex+1, st.LastIndex+1))
}

func (rep *replica) setApplied(i uint64) {
	rep.stMu.Lock()
	rep.applied = i
	close(rep.appliedCh)
	rep.appliedCh = make(chan struct{})
	rep.stMu.Unlock()
}

func (rep *replica) waitApplied(ctx context.Context, idx uint64) error {
	for {
		rep.stMu.RLock()
		applied, ch := rep.applied, rep.appliedCh
		rep.stMu.RUnlock()
		if applied >= idx {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-rep.stop:
			return ErrDown
		}
	}
}

func (rep *replica) failAll(err error) {
	for idx, p := range rep.waiters {
		p.ch <- propResult{err: err}
		delete(rep.waiters, idx)
	}
	for ctx, q := range rep.pendingReads {
		q.ch <- readResult{err: err}
		delete(rep.pendingReads, ctx)
	}
}

func (rep *replica) propose(ctx context.Context, c canvas.Command) (canvas.Result, error) {
	if rep.status().Role != raft.Leader.String() {
		return canvas.Result{}, ErrNotLeader
	}
	data, err := json.Marshal(c)
	if err != nil {
		return canvas.Result{}, err
	}
	p := &proposal{data: data, ch: make(chan propResult, 1)}
	select {
	case rep.props <- p:
	case <-ctx.Done():
		return canvas.Result{}, ctx.Err()
	case <-rep.stop:
		return canvas.Result{}, ErrDown
	}
	select {
	case r := <-p.ch:
		return r.res, r.err
	case <-ctx.Done():
		return canvas.Result{}, ctx.Err()
	case <-rep.done:
		return canvas.Result{}, ErrDown
	}
}

func (rep *replica) readIndex(ctx context.Context, id uint64) (uint64, error) {
	if rep.status().Role != raft.Leader.String() {
		return 0, ErrNotLeader
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(5 * time.Second)
	}
	q := &readReq{ctx: id, ch: make(chan readResult, 1), deadline: deadline}
	select {
	case rep.reads <- q:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-rep.stop:
		return 0, ErrDown
	}
	select {
	case r := <-q.ch:
		return r.index, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-rep.done:
		return 0, ErrDown
	}
}

func (rep *replica) view() canvas.View {
	rep.stMu.RLock()
	defer rep.stMu.RUnlock()
	return rep.state.View()
}

func (rep *replica) strokeIDs() []string {
	rep.stMu.RLock()
	defer rep.stMu.RUnlock()
	return rep.state.StrokeIDs()
}

func (rep *replica) strokeCount() int {
	rep.stMu.RLock()
	defer rep.stMu.RUnlock()
	return len(rep.state.Strokes)
}

// localView returns the canvas as this node has applied it, with the
// index, without a linearizable read. Used to show something while a
// node is cut off from the majority.
func (rep *replica) localView() canvas.View { return rep.view() }
