package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
)

var (
	// ErrNotLeader is returned by Propose and ReadIndex on a non-leader.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrNotReady is returned by ReadIndex before the leader has committed
	// an entry in its own term, when its commit index may still be stale.
	ErrNotReady = errors.New("raft: leader has not committed in its term yet")
)

// Config configures a Raft node. Restored state (HardState, Snapshot,
// Entries, Applied) comes from stable storage after a restart.
type Config struct {
	ID    uint64
	Peers []uint64 // every member, including ID

	// ElectionTick is the base election timeout in ticks. A follower waits a
	// random time in [ElectionTick, 2*ElectionTick) before campaigning.
	ElectionTick int
	// HeartbeatTick is the leader's heartbeat interval in ticks.
	HeartbeatTick int
	// MaxEntriesPerMsg bounds one AppendEntries.
	MaxEntriesPerMsg int

	// PreVote runs a pre-election that does not bump terms, so a node
	// rejoining from a partition cannot disrupt a healthy leader.
	PreVote bool
	// CheckQuorum makes a leader step down when it has not heard from a
	// majority for an election timeout, and makes followers ignore vote
	// requests while they have a live leader.
	CheckQuorum bool

	// Rand drives election timeout jitter. Seed it for determinism.
	Rand *rand.Rand

	HardState HardState
	Snapshot  *Snapshot
	Entries   []Entry
	// Applied is the index the state machine had applied when it restarted.
	Applied uint64
}

type progressState int

const (
	// stateProbe: we do not know where the follower's log matches ours;
	// send one AppendEntries at a time and walk Next back on rejection.
	stateProbe progressState = iota
	// stateReplicate: the follower is caught up to Match; stream entries
	// optimistically and advance Next as they are sent.
	stateReplicate
	// stateSnapshot: the entries the follower needs were compacted, so an
	// InstallSnapshot is in flight.
	stateSnapshot
)

type progress struct {
	match, next  uint64
	state        progressState
	pendingSnap  uint64
	snapTicks    int
	recentActive bool
}

type pendingRead struct {
	index uint64
	ctx   uint64
	acks  map[uint64]bool
}

// Raft is one node's consensus state. It is not safe for concurrent use:
// the driver calls Step, Tick, Propose, ReadIndex and Ready from one goroutine.
type Raft struct {
	id    uint64
	peers []uint64

	term uint64
	vote uint64
	role Role
	lead uint64

	log *raftLog

	prs   map[uint64]*progress
	votes map[uint64]bool

	electionTick, heartbeatTick int
	randomizedElectionTimeout   int
	electionElapsed             int
	heartbeatElapsed            int
	maxEntries                  int

	preVote, checkQuorum bool
	rand                 *rand.Rand

	msgs          []Message
	readStates    []ReadState
	pendingReads  []*pendingRead
	pendingSnap   *Snapshot
	prevHardState HardState
}

// New builds a node from cfg, restoring any persisted state.
func New(cfg Config) *Raft {
	if cfg.ID == None {
		panic("raft: ID must be non-zero")
	}
	if !slices.Contains(cfg.Peers, cfg.ID) {
		panic("raft: Peers must include ID")
	}
	if cfg.ElectionTick <= 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick <= 0 {
		cfg.HeartbeatTick = 1
	}
	if cfg.HeartbeatTick >= cfg.ElectionTick {
		panic("raft: HeartbeatTick must be below ElectionTick")
	}
	if cfg.MaxEntriesPerMsg <= 0 {
		cfg.MaxEntriesPerMsg = 256
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewPCG(cfg.ID, 0x5eed))
	}
	var snap Snapshot
	if cfg.Snapshot != nil {
		snap = *cfg.Snapshot
	}
	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)
	r := &Raft{
		id:            cfg.ID,
		peers:         peers,
		log:           newLog(snap, cfg.Entries),
		electionTick:  cfg.ElectionTick,
		heartbeatTick: cfg.HeartbeatTick,
		maxEntries:    cfg.MaxEntriesPerMsg,
		preVote:       cfg.PreVote,
		checkQuorum:   cfg.CheckQuorum,
		rand:          cfg.Rand,
	}
	hs := cfg.HardState
	r.term, r.vote = hs.Term, hs.Vote
	commit := min(max(hs.Commit, snap.Index), r.log.lastIndex())
	r.log.commit = commit
	r.log.applied = min(max(cfg.Applied, snap.Index), commit)
	r.prevHardState = r.hardState()
	r.becomeFollower(r.term, None)
	return r
}

func (r *Raft) quorum() int { return len(r.peers)/2 + 1 }

func (r *Raft) hardState() HardState {
	return HardState{Term: r.term, Vote: r.vote, Commit: r.log.commit}
}

func (r *Raft) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

// ---------------------------------------------------------------------------
// Role transitions

func (r *Raft) resetTimers() {
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.randomizedElectionTimeout = r.electionTick + r.rand.IntN(r.electionTick)
}

// becomeFollower moves to follower in term. A term is never lowered: the
// only way to leave a lost election is to stay in the same term with a
// fresh election timer (pitfall B4).
func (r *Raft) becomeFollower(term, lead uint64) {
	if term < r.term {
		panic(fmt.Sprintf("raft: term would go from %d down to %d", r.term, term))
	}
	if term > r.term {
		r.term = term
		r.vote = None
	}
	r.role = Follower
	r.lead = lead
	r.pendingReads = nil
	r.resetTimers()
}

func (r *Raft) becomePreCandidate() {
	r.role = PreCandidate
	r.lead = None
	r.votes = map[uint64]bool{}
	r.resetTimers()
}

func (r *Raft) becomeCandidate() {
	r.term++
	r.vote = r.id
	r.role = Candidate
	r.lead = None
	r.votes = map[uint64]bool{}
	r.resetTimers()
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.lead = r.id
	r.resetTimers()
	r.prs = make(map[uint64]*progress, len(r.peers))
	for _, p := range r.peers {
		r.prs[p] = &progress{next: r.log.lastIndex() + 1, state: stateProbe}
	}
	// A new leader cannot commit entries from earlier terms by counting
	// replicas (Figure 8). Appending an entry of its own term and
	// committing that commits everything before it too.
	r.appendEntry(Entry{Type: EntryNoop})
	r.bcastAppend()
}

// campaign starts a pre-election or an election.
func (r *Raft) campaign(pre bool) {
	var t MsgType
	var term uint64
	if pre {
		r.becomePreCandidate()
		t, term = MsgPreVote, r.term+1
	} else {
		r.becomeCandidate()
		t, term = MsgVote, r.term
	}
	if r.poll(r.id, true) {
		return
	}
	for _, p := range r.peers {
		if p == r.id {
			continue
		}
		r.send(Message{Type: t, To: p, Term: term, Index: r.log.lastIndex(), LogTerm: r.log.lastTerm()})
	}
}

// poll records a vote and acts on the result. It reports whether the
// election was decided.
func (r *Raft) poll(from uint64, granted bool) bool {
	if _, seen := r.votes[from]; !seen {
		r.votes[from] = granted
	}
	yes, no := 0, 0
	for _, g := range r.votes {
		if g {
			yes++
		} else {
			no++
		}
	}
	switch {
	case yes >= r.quorum():
		if r.role == PreCandidate {
			r.campaign(false)
		} else {
			r.becomeLeader()
		}
		return true
	case no >= r.quorum():
		r.becomeFollower(r.term, None)
		return true
	}
	return false
}

// ---------------------------------------------------------------------------
// Inputs

// Tick advances the logical clock by one tick.
func (r *Raft) Tick() {
	r.electionElapsed++
	if r.role != Leader {
		if r.electionElapsed >= r.randomizedElectionTimeout {
			r.campaign(r.preVote)
		}
		return
	}

	for id, pr := range r.prs {
		if id != r.id && pr.state == stateSnapshot {
			pr.snapTicks++
		}
	}
	if r.electionElapsed >= r.electionTick {
		r.electionElapsed = 0
		if r.checkQuorum && !r.quorumActive() {
			r.becomeFollower(r.term, None)
			return
		}
	}
	r.heartbeatElapsed++
	if r.heartbeatElapsed >= r.heartbeatTick {
		r.heartbeatElapsed = 0
		r.bcastHeartbeat(0)
	}
}

func (r *Raft) quorumActive() bool {
	active := 0
	for id, pr := range r.prs {
		if id == r.id || pr.recentActive {
			active++
		}
		pr.recentActive = false
	}
	return active >= r.quorum()
}

// Propose appends a client command. It returns the index and term the entry
// was given; it is committed only once an entry with that index and term
// shows up in Ready.CommittedEntries.
func (r *Raft) Propose(data []byte) (index, term uint64, err error) {
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	e := r.appendEntry(Entry{Type: EntryNormal, Data: data})
	r.bcastAppend()
	return e.Index, e.Term, nil
}

// Campaign makes this node start an election now, as if its election timer
// had fired. Used by tests and for quick startup.
func (r *Raft) Campaign() {
	if r.role != Leader {
		r.campaign(r.preVote)
	}
}

// ReadIndex starts a linearizable read. When a majority confirms this node
// is still leader, a ReadState with ctx appears in Ready; the read may be
// served once the state machine has applied ReadState.Index.
func (r *Raft) ReadIndex(ctx uint64) error {
	if r.role != Leader {
		return ErrNotLeader
	}
	if t, _ := r.log.term(r.log.commit); t != r.term {
		return ErrNotReady
	}
	if r.quorum() == 1 {
		r.readStates = append(r.readStates, ReadState{Index: r.log.commit, Context: ctx})
		return nil
	}
	r.pendingReads = append(r.pendingReads, &pendingRead{index: r.log.commit, ctx: ctx, acks: map[uint64]bool{r.id: true}})
	r.bcastHeartbeat(ctx)
	return nil
}

// Compact discards log entries up to and including index, which the
// state machine has applied, keeping data as the snapshot of that state.
func (r *Raft) Compact(index uint64, data []byte) error {
	return r.log.compact(index, data)
}

// Step feeds one message from another node into the state machine.
func (r *Raft) Step(m Message) error {
	if m.Term == 0 {
		return fmt.Errorf("raft: message without term: %v", m)
	}
	switch {
	case m.Term > r.term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			// Leader lease: while we hear from a live leader, ignore
			// candidates. This is what stops a node returning from a
			// partition from forcing a needless election.
			if r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTick {
				return nil
			}
		}
		switch {
		case m.Type == MsgPreVote:
			// A pre-vote never changes our term.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// Granted pre-votes carry the term the candidate will use.
		case m.Type == MsgApp || m.Type == MsgSnap:
			r.becomeFollower(m.Term, m.From)
		default:
			r.becomeFollower(m.Term, None)
		}
	case m.Term < r.term:
		// Tell stale senders our term so a deposed leader steps down.
		switch m.Type {
		case MsgApp, MsgSnap:
			r.send(Message{Type: MsgAppResp, To: m.From, Reject: true, Index: m.Index, Context: m.Context})
		case MsgVote:
			r.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		case MsgPreVote:
			r.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		}
		return nil
	}

	switch m.Type {
	case MsgVote, MsgPreVote:
		r.handleVoteRequest(m)
		return nil
	}

	switch r.role {
	case Leader:
		r.stepLeader(m)
	case Candidate, PreCandidate:
		r.stepCandidate(m)
	case Follower:
		r.stepFollower(m)
	}
	return nil
}

func (r *Raft) handleVoteRequest(m Message) {
	respType := MsgVoteResp
	if m.Type == MsgPreVote {
		respType = MsgPreVoteResp
	}
	var canVote bool
	if m.Type == MsgPreVote {
		canVote = m.Term > r.term
	} else {
		canVote = r.vote == None || r.vote == m.From
	}
	if canVote && r.log.isUpToDate(m.Index, m.LogTerm) {
		// Granted responses echo the candidate's term (they differ only
		// for pre-votes).
		r.send(Message{Type: respType, To: m.From, Term: m.Term})
		if m.Type == MsgVote {
			r.vote = m.From
			r.electionElapsed = 0
		}
		return
	}
	r.send(Message{Type: respType, To: m.From, Reject: true})
}

func (r *Raft) stepFollower(m Message) {
	switch m.Type {
	case MsgApp:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppend(m)
	case MsgSnap:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleSnapshot(m)
	}
}

func (r *Raft) stepCandidate(m Message) {
	switch m.Type {
	case MsgApp:
		r.becomeFollower(m.Term, m.From)
		r.handleAppend(m)
	case MsgSnap:
		r.becomeFollower(m.Term, m.From)
		r.handleSnapshot(m)
	case MsgVoteResp:
		if r.role == Candidate {
			r.poll(m.From, !m.Reject)
		}
	case MsgPreVoteResp:
		if r.role == PreCandidate {
			r.poll(m.From, !m.Reject)
		}
	}
}

// handleAppend is the receiver side of AppendEntries (Figure 2).
func (r *Raft) handleAppend(m Message) {
	resp := Message{Type: MsgAppResp, To: m.From, Index: m.Index, Context: m.Context}
	if m.Index < r.log.snap.Index {
		// The prefix is compacted here, so it is committed and matches.
		resp.Match = r.log.commit
		r.send(resp)
		return
	}
	lastNew, ok := r.log.maybeAppend(m.Index, m.LogTerm, m.Entries)
	if !ok {
		resp.Reject = true
		resp.Match = r.log.lastIndex()
		r.send(resp)
		return
	}
	// Only entries confirmed to match the leader may be committed: the
	// bound is the last entry this message covered, not our last index
	// (pitfall B3).
	r.log.commitTo(min(m.Commit, lastNew))
	resp.Match = lastNew
	r.send(resp)
}

// handleSnapshot is the receiver side of InstallSnapshot.
func (r *Raft) handleSnapshot(m Message) {
	s := m.Snapshot
	resp := Message{Type: MsgAppResp, To: m.From, Index: m.Index}
	switch {
	case s == nil:
		return
	case s.Index <= r.log.commit:
		resp.Match = r.log.commit
	case r.log.matchTerm(s.Index, s.Term):
		// We already hold the snapshot's last entry; just learn the commit.
		r.log.commitTo(s.Index)
		resp.Match = s.Index
	default:
		r.log.restore(*s)
		r.pendingSnap = s
		resp.Match = s.Index
	}
	r.send(resp)
}

func (r *Raft) stepLeader(m Message) {
	pr := r.prs[m.From]
	if pr == nil || m.Type != MsgAppResp {
		return
	}
	pr.recentActive = true
	if m.Context != 0 {
		r.ackRead(m.From, m.Context)
	}
	if m.Reject {
		stale := (pr.state == stateReplicate && m.Index <= pr.match) ||
			(pr.state == stateProbe && m.Index != pr.next-1)
		// While a snapshot is in flight, rejections are noise: the
		// snapshot (or its resend after a timeout) fixes the follower.
		if stale || pr.state == stateSnapshot {
			return
		}
		// The prefix ending at m.Index did not match. Retry from at most
		// m.Index, and no further than the follower's last entry + 1.
		pr.next = max(min(m.Index, m.Match+1), pr.match+1)
		pr.state = stateProbe
		r.sendAppend(m.From, true)
		return
	}
	if m.Match > pr.match {
		pr.match = m.Match
	}
	if pr.next <= pr.match {
		pr.next = pr.match + 1
	}
	switch pr.state {
	case stateProbe:
		pr.state = stateReplicate
	case stateSnapshot:
		if pr.match >= pr.pendingSnap {
			pr.state = stateReplicate
			pr.next = pr.match + 1
		}
	}
	if r.maybeCommit() {
		r.bcastAppend()
	} else if pr.next <= r.log.lastIndex() {
		r.sendAppend(m.From, false)
	}
}

func (r *Raft) ackRead(from, ctx uint64) {
	for i, rd := range r.pendingReads {
		if rd.ctx != ctx {
			continue
		}
		rd.acks[from] = true
		if len(rd.acks) >= r.quorum() {
			// Leadership is confirmed for this read and for every read
			// queued before it.
			for _, done := range r.pendingReads[:i+1] {
				r.readStates = append(r.readStates, ReadState{Index: done.index, Context: done.ctx})
			}
			r.pendingReads = r.pendingReads[i+1:]
		}
		return
	}
}

// ---------------------------------------------------------------------------
// Replication

func (r *Raft) appendEntry(e Entry) Entry {
	e.Term = r.term
	e.Index = r.log.lastIndex() + 1
	r.log.appendLeader(e)
	self := r.prs[r.id]
	self.match = e.Index
	self.next = e.Index + 1
	r.maybeCommit()
	return e
}

// maybeCommit advances commit to the highest index stored on a majority,
// but only if that entry is from the current term (Figure 8).
func (r *Raft) maybeCommit() bool {
	matches := make([]uint64, 0, len(r.prs))
	for _, pr := range r.prs {
		matches = append(matches, pr.match)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	n := matches[r.quorum()-1]
	if t, _ := r.log.term(n); t == r.term {
		return r.log.commitTo(n)
	}
	return false
}

func (r *Raft) bcastAppend() {
	for _, p := range r.peers {
		if p != r.id {
			r.sendAppend(p, true)
		}
	}
}

// bcastHeartbeat sends an AppendEntries to every follower. Heartbeats are
// ordinary AppendEntries (pitfall B5): they pass the log matching check and
// carry the commit index. For a follower in replicate state, unacknowledged
// entries are resent, which also recovers from dropped messages.
func (r *Raft) bcastHeartbeat(ctx uint64) {
	for _, p := range r.peers {
		if p == r.id {
			continue
		}
		pr := r.prs[p]
		switch pr.state {
		case stateReplicate:
			pr.next = pr.match + 1
		case stateSnapshot:
			if pr.snapTicks >= r.electionTick {
				pr.state = stateProbe // resend the snapshot below
			}
		}
		r.sendAppendCtx(p, true, ctx)
	}
}

func (r *Raft) sendAppend(to uint64, allowEmpty bool) { r.sendAppendCtx(to, allowEmpty, 0) }

func (r *Raft) sendAppendCtx(to uint64, allowEmpty bool, ctx uint64) {
	pr := r.prs[to]
	if pr.state == stateSnapshot {
		if ctx != 0 || allowEmpty {
			// Keep the follower's election timer quiet and confirm reads
			// with an empty append at the snapshot point it will have.
			if t, ok := r.log.term(pr.match); ok {
				r.send(Message{Type: MsgApp, To: to, Index: pr.match, LogTerm: t, Commit: min(r.log.commit, pr.match), Context: ctx})
			}
		}
		return
	}
	prev := pr.next - 1
	prevTerm, ok := r.log.term(prev)
	if !ok {
		r.sendSnapshot(to)
		return
	}
	last := r.log.lastIndex()
	if pr.next > last {
		if !allowEmpty && ctx == 0 {
			return
		}
		r.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Commit: r.log.commit, Context: ctx})
		return
	}
	hi := min(last+1, pr.next+uint64(r.maxEntries))
	ents := r.log.slice(pr.next, hi)
	r.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Entries: ents, Commit: r.log.commit, Context: ctx})
	if pr.state == stateReplicate {
		pr.next = hi
	}
}

func (r *Raft) sendSnapshot(to uint64) {
	pr := r.prs[to]
	s := r.log.snap
	pr.state = stateSnapshot
	pr.pendingSnap = s.Index
	pr.snapTicks = 0
	r.send(Message{Type: MsgSnap, To: to, Snapshot: &s})
}

// ---------------------------------------------------------------------------
// Outputs

// HasReady reports whether Ready would return anything.
func (r *Raft) HasReady() bool {
	return len(r.msgs) > 0 || len(r.readStates) > 0 || r.pendingSnap != nil ||
		r.log.unstable <= r.log.lastIndex() || r.log.commit > r.log.applied ||
		r.hardState() != r.prevHardState
}

// Ready drains everything the driver must now do. See the Ready type for
// the order in which the driver must do it.
func (r *Raft) Ready() Ready {
	var rd Ready
	if hs := r.hardState(); hs != r.prevHardState {
		rd.HardState = &hs
		r.prevHardState = hs
	}
	if r.pendingSnap != nil {
		rd.Snapshot = r.pendingSnap
		r.pendingSnap = nil
	}
	if r.log.unstable <= r.log.lastIndex() {
		rd.Entries = r.log.slice(r.log.unstable, r.log.lastIndex()+1)
	}
	r.log.unstable = r.log.lastIndex() + 1
	if r.log.commit > r.log.applied {
		rd.CommittedEntries = r.log.slice(r.log.applied+1, r.log.commit+1)
		r.log.applied = r.log.commit
	}
	rd.Messages, r.msgs = r.msgs, nil
	rd.ReadStates, r.readStates = r.readStates, nil
	return rd
}

// Status returns a snapshot of the node's state for display.
func (r *Raft) Status() Status {
	return Status{
		ID: r.id, Role: r.role.String(), Term: r.term, Vote: r.vote, Leader: r.lead,
		Commit: r.log.commit, Applied: r.log.applied,
		FirstIndex: r.log.firstIndex(), LastIndex: r.log.lastIndex(), SnapshotIndex: r.log.snap.Index,
	}
}

// Role returns the node's current role.
func (r *Raft) Role() Role { return r.role }

// Term returns the node's current term.
func (r *Raft) Term() uint64 { return r.term }

// Leader returns the id of the leader this node knows of, or None.
func (r *Raft) Leader() uint64 { return r.lead }

// ID returns the node's id.
func (r *Raft) ID() uint64 { return r.id }

// Snapshot returns the node's latest snapshot (compaction point).
func (r *Raft) Snapshot() Snapshot { return r.log.snap }

// Entries returns a copy of the entries in [lo, hi), for tests and checks.
func (r *Raft) Entries(lo, hi uint64) []Entry {
	lo = max(lo, r.log.firstIndex())
	hi = min(hi, r.log.lastIndex()+1)
	return r.log.slice(lo, hi)
}
