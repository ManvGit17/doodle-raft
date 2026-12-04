// Package sim is a deterministic simulator for doodle-raft.
//
// It runs real Raft cores and real WALs (on wal.MemFS) under a seeded
// schedule of faults: crashes that tear unsynced writes, restarts, message
// drops, duplicates, delays, reordering and partitions. After every step it
// checks Raft's four safety properties. The same seed always produces the
// same run, so a failing seed replays exactly.
package sim

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"

	"doodleraft/raft"
	"doodleraft/wal"
)

// Options configures one simulated run.
type Options struct {
	Seed  uint64
	Nodes int
	Steps int

	// Per-step probabilities of each fault.
	CrashProb     float64
	TornSaveProb  float64 // crash in the middle of a WAL write
	RestartProb   float64 // chance per step that a crashed node restarts
	PartitionProb float64
	HealProb      float64
	DropProb      float64
	DupProb       float64
	MaxDelay      int // message delay in steps, uniform in [0, MaxDelay]

	ProposeProb   float64
	SnapshotEvery uint64 // compact after this many applied entries; 0 = never

	PreVote, CheckQuorum bool

	// ForgetOnRestart wipes a node's disk when it restarts: the in-memory
	// bug (pitfall B1). The checker must catch it.
	ForgetOnRestart bool
}

// Defaults returns a hostile but recoverable fault mix.
func Defaults(seed uint64) Options {
	return Options{
		Seed: seed, Nodes: 5, Steps: 3000,
		CrashProb: 0.004, TornSaveProb: 0.002, RestartProb: 0.02,
		PartitionProb: 0.003, HealProb: 0.01,
		DropProb: 0.05, DupProb: 0.02, MaxDelay: 8,
		ProposeProb: 0.15, SnapshotEvery: 40,
		PreVote: true, CheckQuorum: true,
	}
}

// Result summarises a run.
type Result struct {
	Seed       uint64
	Steps      int
	Terms      uint64
	Elections  int
	Committed  uint64
	Crashes    int
	TornSaves  int
	Snapshots  int
	Partitions int
	Violation  error
}

type envelope struct {
	m  raft.Message
	at int
}

type node struct {
	id      uint64
	fs      *wal.MemFS
	w       *wal.WAL
	r       *raft.Raft
	hs      raft.HardState
	applied []string // the state machine: every command applied, in order
	appIdx  uint64
	up      bool
	ledTerm uint64 // last term this node was seen leading
}

type committedEntry struct {
	term uint64
	data string
}

type sim struct {
	o     Options
	rng   *rand.Rand
	now   int
	ids   []uint64
	nodes map[uint64]*node
	queue []envelope
	cut   map[[2]uint64]bool
	next  int // next proposal number

	leaderOf  map[uint64]uint64         // term -> leader (election safety)
	committed map[uint64]committedEntry // index -> entry (state machine safety)
	maxCommit uint64
	res       Result
}

// Violation is a broken safety property, with the seed to replay it.
type Violation struct {
	Seed     uint64
	Step     int
	Property string
	Detail   string
}

func (v *Violation) Error() string {
	return fmt.Sprintf("seed %d step %d: %s violated: %s (replay: go test ./sim -run TestReplay -sim.seed=%d)",
		v.Seed, v.Step, v.Property, v.Detail, v.Seed)
}

// Run executes one simulation.
func Run(o Options) Result {
	s := &sim{
		o:         o,
		rng:       rand.New(rand.NewPCG(o.Seed, 0xd00d1e)),
		nodes:     map[uint64]*node{},
		cut:       map[[2]uint64]bool{},
		leaderOf:  map[uint64]uint64{},
		committed: map[uint64]committedEntry{},
	}
	s.res.Seed = o.Seed
	for i := 1; i <= o.Nodes; i++ {
		s.ids = append(s.ids, uint64(i))
	}
	for _, id := range s.ids {
		n := &node{id: id, fs: wal.NewMemFS()}
		s.nodes[id] = n
		if err := s.start(n); err != nil {
			s.res.Violation = err
			return s.res
		}
	}
	for s.now = 0; s.now < o.Steps && s.res.Violation == nil; s.now++ {
		s.step()
		s.check()
	}
	if s.res.Violation == nil {
		s.converge()
	}
	s.res.Steps = s.now
	return s.res
}

func (s *sim) fail(prop, format string, args ...any) {
	if s.res.Violation == nil {
		s.res.Violation = &Violation{Seed: s.o.Seed, Step: s.now, Property: prop, Detail: fmt.Sprintf(format, args...)}
	}
}

func (s *sim) chance(p float64) bool { return p > 0 && s.rng.Float64() < p }

// start (re)opens a node from its disk, as a process start would.
func (s *sim) start(n *node) error {
	if s.o.ForgetOnRestart {
		n.fs = wal.NewMemFS()
	}
	w, st, err := wal.Open(n.fs)
	if err != nil {
		return &Violation{Seed: s.o.Seed, Step: s.now, Property: "recovery", Detail: err.Error()}
	}
	n.w = w
	n.hs = st.HardState
	n.applied = nil
	n.appIdx = 0
	if st.Snapshot != nil {
		n.applied = decodeState(st.Snapshot.Data)
		n.appIdx = st.Snapshot.Index
	}
	n.r = raft.New(raft.Config{
		ID: n.id, Peers: s.ids, ElectionTick: 10, HeartbeatTick: 2,
		PreVote: s.o.PreVote, CheckQuorum: s.o.CheckQuorum,
		Rand:      rand.New(rand.NewPCG(n.id, s.rng.Uint64())),
		HardState: st.HardState, Snapshot: st.Snapshot, Entries: st.Entries,
		Applied: n.appIdx,
	})
	n.up = true
	return nil
}

func (s *sim) crash(n *node) {
	n.fs.Crash(s.rng)
	n.up = false
	n.r = nil
	n.w = nil
	s.res.Crashes++
}

func (s *sim) up() []*node {
	var out []*node
	for _, id := range s.ids {
		if n := s.nodes[id]; n.up {
			out = append(out, n)
		}
	}
	return out
}

func (s *sim) step() {
	o := s.o
	// Faults.
	if s.chance(o.CrashProb) {
		if live := s.up(); len(live) > 0 {
			s.crash(live[s.rng.IntN(len(live))])
		}
	}
	for _, id := range s.ids {
		if n := s.nodes[id]; !n.up && s.chance(o.RestartProb) {
			if err := s.start(n); err != nil {
				s.res.Violation = err
				return
			}
		}
	}
	if s.chance(o.PartitionProb) {
		s.partition()
	}
	if len(s.cut) > 0 && s.chance(o.HealProb) {
		s.cut = map[[2]uint64]bool{}
	}

	// Clock: every node ticks every 4 steps, so a few messages flow per tick.
	if s.now%4 == 0 {
		for _, n := range s.up() {
			n.r.Tick()
		}
	}
	// Client writes go to whoever is leader.
	if s.chance(o.ProposeProb) {
		for _, n := range s.up() {
			if n.r.Role() == raft.Leader {
				s.next++
				_, _, _ = n.r.Propose([]byte(fmt.Sprintf("v%d", s.next)))
				break
			}
		}
	}
	s.deliver()
	for _, n := range s.up() {
		s.drive(n)
	}
}

// partition splits the nodes into two random sides, sometimes one-way.
func (s *sim) partition() {
	s.res.Partitions++
	s.cut = map[[2]uint64]bool{}
	side := map[uint64]bool{}
	for _, id := range s.ids {
		side[id] = s.rng.IntN(2) == 0
	}
	oneWay := s.rng.IntN(4) == 0
	for _, a := range s.ids {
		for _, b := range s.ids {
			if a != b && side[a] && !side[b] {
				s.cut[[2]uint64{a, b}] = true
				if !oneWay {
					s.cut[[2]uint64{b, a}] = true
				}
			}
		}
	}
}

// deliver hands over some due messages, in random order.
func (s *sim) deliver() {
	for k := 0; k < 4 && len(s.queue) > 0; k++ {
		var due []int
		for i, e := range s.queue {
			if e.at <= s.now {
				due = append(due, i)
			}
		}
		if len(due) == 0 {
			return
		}
		i := due[s.rng.IntN(len(due))]
		e := s.queue[i]
		s.queue = slices.Delete(s.queue, i, i+1)
		to := s.nodes[e.m.To]
		if !to.up || s.cut[[2]uint64{e.m.From, e.m.To}] {
			continue
		}
		_ = to.r.Step(e.m)
		s.drive(to)
	}
}

func (s *sim) send(m raft.Message) {
	if s.chance(s.o.DropProb) {
		return
	}
	copies := 1
	if s.chance(s.o.DupProb) {
		copies = 2
	}
	for range copies {
		s.queue = append(s.queue, envelope{m: m, at: s.now + s.rng.IntN(s.o.MaxDelay+1)})
	}
}

// drive is the node's driver loop: persist, then send, then apply.
func (s *sim) drive(n *node) {
	for n.up && n.r.HasReady() {
		rd := n.r.Ready()
		torn := s.chance(s.o.TornSaveProb) && (len(rd.Entries) > 0 || rd.HardState != nil)
		if torn {
			n.fs.FailSyncs = true
		}
		if rd.HardState != nil {
			n.hs = *rd.HardState
		}
		var err error
		if rd.Snapshot != nil {
			err = n.w.SaveSnapshot(*rd.Snapshot, n.hs, nil)
		}
		if err == nil {
			err = n.w.Save(rd.HardState, rd.Entries)
		}
		if err != nil {
			// The process died inside the write: nothing after this point
			// happens, and the disk keeps a random prefix of the write.
			s.res.TornSaves++
			s.crash(n)
			return
		}
		for _, m := range rd.Messages {
			s.send(m)
		}
		if rd.Snapshot != nil {
			n.applied = decodeState(rd.Snapshot.Data)
			n.appIdx = rd.Snapshot.Index
		}
		for _, e := range rd.CommittedEntries {
			s.apply(n, e)
		}
		s.maybeCompact(n)
	}
}

func (s *sim) apply(n *node, e raft.Entry) {
	if e.Index != n.appIdx+1 {
		s.fail("apply order", "node %d applied %d after %d", n.id, e.Index, n.appIdx)
		return
	}
	n.appIdx = e.Index
	if e.Type == raft.EntryNormal {
		n.applied = append(n.applied, string(e.Data))
	}
	// State machine safety: every node applies the same entry at an index.
	got := committedEntry{term: e.Term, data: string(e.Data)}
	if prev, ok := s.committed[e.Index]; ok && prev != got {
		s.fail("state machine safety", "index %d applied as %+v on node %d but %+v elsewhere", e.Index, got, n.id, prev)
		return
	}
	s.committed[e.Index] = got
	s.maxCommit = max(s.maxCommit, e.Index)
}

func (s *sim) maybeCompact(n *node) {
	if s.o.SnapshotEvery == 0 {
		return
	}
	snap := n.r.Snapshot()
	if n.appIdx < snap.Index+s.o.SnapshotEvery {
		return
	}
	data := encodeState(n.applied)
	if err := n.r.Compact(n.appIdx, data); err != nil {
		s.fail("compaction", "node %d: %v", n.id, err)
		return
	}
	st := n.r.Status()
	if err := n.w.SaveSnapshot(n.r.Snapshot(), n.hs, n.r.Entries(st.SnapshotIndex+1, st.LastIndex+1)); err != nil {
		s.fail("compaction", "node %d: %v", n.id, err)
	}
	s.res.Snapshots++
}

// check verifies the safety properties after a step.
func (s *sim) check() {
	if s.res.Violation != nil {
		return
	}
	live := s.up()
	for _, n := range live {
		st := n.r.Status()
		s.res.Terms = max(s.res.Terms, st.Term)
		isLead := n.r.Role() == raft.Leader
		if isLead {
			// Election safety: at most one leader per term.
			if other, ok := s.leaderOf[st.Term]; ok && other != n.id {
				s.fail("election safety", "nodes %d and %d both led term %d", other, n.id, st.Term)
				return
			}
			if n.ledTerm != st.Term {
				n.ledTerm = st.Term
				s.leaderOf[st.Term] = n.id
				s.res.Elections++
				s.checkLeaderCompleteness(n)
			}
		}
	}
	if s.now%16 == 0 {
		s.checkLogMatching(live)
	}
}

// Leader completeness: a new leader holds every entry committed so far.
func (s *sim) checkLeaderCompleteness(n *node) {
	st := n.r.Status()
	if st.LastIndex < s.maxCommit {
		s.fail("leader completeness", "node %d leads term %d with last index %d, but %d is committed", n.id, st.Term, st.LastIndex, s.maxCommit)
		return
	}
	for _, e := range n.r.Entries(st.FirstIndex, s.maxCommit+1) {
		c, ok := s.committed[e.Index]
		if ok && (c.term != e.Term || (e.Type == raft.EntryNormal && c.data != string(e.Data))) {
			s.fail("leader completeness", "node %d leads term %d with %d/%d at %d, committed was %+v", n.id, st.Term, e.Index, e.Term, e.Index, c)
			return
		}
	}
}

// Log matching: two logs with the same term at an index agree on every
// entry up to it.
func (s *sim) checkLogMatching(live []*node) {
	for i := 0; i < len(live); i++ {
		for j := i + 1; j < len(live); j++ {
			a, b := live[i].r, live[j].r
			sa, sb := a.Status(), b.Status()
			lo := max(sa.FirstIndex, sb.FirstIndex)
			hi := min(sa.LastIndex, sb.LastIndex)
			if lo > hi {
				continue
			}
			ea, eb := a.Entries(lo, hi+1), b.Entries(lo, hi+1)
			top := -1
			for k := len(ea) - 1; k >= 0; k-- {
				if ea[k].Term == eb[k].Term {
					top = k
					break
				}
			}
			for k := 0; k <= top; k++ {
				if ea[k].Term != eb[k].Term || !bytes.Equal(ea[k].Data, eb[k].Data) {
					s.fail("log matching", "nodes %d and %d agree at %d but differ at %d", a.ID(), b.ID(), ea[top].Index, ea[k].Index)
					return
				}
			}
		}
	}
}

// converge heals everything, restarts every node and runs fault-free until
// all nodes apply the same log. Nothing committed may be missing.
func (s *sim) converge() {
	s.cut = map[[2]uint64]bool{}
	for _, id := range s.ids {
		if n := s.nodes[id]; !n.up {
			if err := s.start(n); err != nil {
				s.res.Violation = err
				return
			}
		}
	}
	quiet := s.o
	quiet.DropProb, quiet.DupProb, quiet.CrashProb, quiet.TornSaveProb, quiet.PartitionProb = 0, 0, 0, 0, 0
	quiet.ProposeProb = 0
	s.o = quiet
	end := s.now + 4000
	for ; s.now < end && s.res.Violation == nil; s.now++ {
		s.step()
		s.check()
		if s.now%50 == 0 && s.converged() {
			break
		}
	}
	if s.res.Violation != nil {
		return
	}
	if !s.converged() {
		var states []string
		for _, id := range s.ids {
			states = append(states, fmt.Sprintf("%+v", s.nodes[id].r.Status()))
		}
		s.fail("liveness", "cluster did not converge after healing: %v", states)
		return
	}
	s.res.Committed = s.maxCommit
	// No committed entry was lost: every node holds the full applied history.
	want := s.nodes[s.ids[0]].applied
	for _, id := range s.ids[1:] {
		if got := s.nodes[id].applied; !slices.Equal(got, want) {
			s.fail("state machine safety", "node %d state %d entries, node %d has %d", id, len(got), s.ids[0], len(want))
			return
		}
	}
}

func (s *sim) converged() bool {
	var leader *node
	for _, n := range s.up() {
		if n.r.Role() == raft.Leader {
			leader = n
		}
	}
	if leader == nil {
		return false
	}
	ls := leader.r.Status()
	if ls.Commit < s.maxCommit || ls.Commit != ls.LastIndex {
		return false
	}
	for _, n := range s.up() {
		if n.appIdx != ls.Commit {
			return false
		}
	}
	return true
}

func encodeState(applied []string) []byte {
	b, _ := json.Marshal(applied)
	return b
}

func decodeState(b []byte) []string {
	var out []string
	_ = json.Unmarshal(b, &out)
	return out
}
