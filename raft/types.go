package raft

import "fmt"

// None is the zero node id: "no vote" or "no known leader".
const None uint64 = 0

// Role is what a node currently believes it is.
type Role int

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("role(%d)", int(r))
}

// EntryType distinguishes client commands from entries the core adds itself.
type EntryType uint8

const (
	// EntryNormal carries a client command in Data.
	EntryNormal EntryType = iota
	// EntryNoop is appended by every new leader so it can commit entries
	// from earlier terms (Raft paper, section 5.4.2 and 8).
	EntryNoop
)

// Entry is one log entry.
type Entry struct {
	Index uint64    `json:"i"`
	Term  uint64    `json:"t"`
	Type  EntryType `json:"y,omitempty"`
	Data  []byte    `json:"d,omitempty"`
}

// HardState is the state Raft requires to be on stable storage before the
// node answers any RPC (Figure 2, "Persistent state on all servers").
// Commit is persisted too so a restarted node can re-apply quickly; it is
// safe to lose, because commit is always re-learned from the leader.
type HardState struct {
	Term   uint64 `json:"term"`
	Vote   uint64 `json:"vote"`
	Commit uint64 `json:"commit"`
}

// IsEmpty reports whether h is the zero HardState.
func (h HardState) IsEmpty() bool { return h == HardState{} }

// Snapshot is the state machine's state as of Index, plus the term of the
// entry at Index so the log matching check still works across compaction.
type Snapshot struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data,omitempty"`
}

// MsgType names an RPC or RPC response.
type MsgType int

const (
	// MsgVote is RequestVote.
	MsgVote MsgType = iota + 1
	MsgVoteResp
	// MsgPreVote asks "would you vote for me?" without changing anyone's term.
	MsgPreVote
	MsgPreVoteResp
	// MsgApp is AppendEntries. A heartbeat is a MsgApp with no entries.
	MsgApp
	MsgAppResp
	// MsgSnap is InstallSnapshot. Its response is a MsgAppResp.
	MsgSnap
)

var msgNames = map[MsgType]string{
	MsgVote: "Vote", MsgVoteResp: "VoteResp",
	MsgPreVote: "PreVote", MsgPreVoteResp: "PreVoteResp",
	MsgApp: "App", MsgAppResp: "AppResp", MsgSnap: "Snap",
}

func (t MsgType) String() string {
	if s, ok := msgNames[t]; ok {
		return s
	}
	return fmt.Sprintf("msg(%d)", int(t))
}

// Message is every RPC between nodes. Fields unused by a type are zero.
type Message struct {
	Type MsgType `json:"type"`
	From uint64  `json:"from"`
	To   uint64  `json:"to"`
	Term uint64  `json:"term"`

	// MsgVote / MsgPreVote: the candidate's last log index and term.
	// MsgApp: prevLogIndex and prevLogTerm.
	// MsgAppResp: the prevLogIndex of the request being answered.
	Index   uint64 `json:"index,omitempty"`
	LogTerm uint64 `json:"logTerm,omitempty"`

	Entries []Entry `json:"entries,omitempty"`
	// Commit is the leader's commit index (MsgApp only).
	Commit uint64 `json:"commit,omitempty"`

	// Reject is set on a refused vote or a failed log matching check.
	Reject bool `json:"reject,omitempty"`
	// Match is, on a successful MsgAppResp, the highest index known to match
	// the leader. On a rejected one it is the follower's last index, a hint
	// for where the leader should probe next.
	Match uint64 `json:"match,omitempty"`

	Snapshot *Snapshot `json:"snapshot,omitempty"`

	// Context ties a heartbeat round to a ReadIndex request.
	Context uint64 `json:"ctx,omitempty"`
}

func (m Message) String() string {
	return fmt.Sprintf("%v %d->%d term=%d idx=%d logTerm=%d n=%d commit=%d reject=%v match=%d ctx=%d",
		m.Type, m.From, m.To, m.Term, m.Index, m.LogTerm, len(m.Entries), m.Commit, m.Reject, m.Match, m.Context)
}

// ReadState says the read with this context may be served once the local
// state machine has applied Index.
type ReadState struct {
	Index   uint64
	Context uint64
}

// Ready is everything the core asks its driver to do, in this order:
//
//  1. Persist HardState, Snapshot and Entries (Entries[0].Index and
//     everything after it replace what is on disk), then flush.
//  2. Send Messages.
//  3. Apply Snapshot (if any) and then CommittedEntries to the state machine.
//  4. Call Advance.
//
// Sending before persisting would let a node promise something it could
// forget in a crash, which is exactly pitfall B1 in docs/spec.md.
type Ready struct {
	HardState        *HardState
	Snapshot         *Snapshot
	Entries          []Entry
	Messages         []Message
	CommittedEntries []Entry
	ReadStates       []ReadState
}

// IsEmpty reports whether there is nothing to do.
func (rd Ready) IsEmpty() bool {
	return rd.HardState == nil && rd.Snapshot == nil && len(rd.Entries) == 0 &&
		len(rd.Messages) == 0 && len(rd.CommittedEntries) == 0 && len(rd.ReadStates) == 0
}

// Status is a read-only view for dashboards and tests.
type Status struct {
	ID            uint64 `json:"id"`
	Role          string `json:"role"`
	Term          uint64 `json:"term"`
	Vote          uint64 `json:"vote"`
	Leader        uint64 `json:"leader"`
	Commit        uint64 `json:"commit"`
	Applied       uint64 `json:"applied"`
	FirstIndex    uint64 `json:"firstIndex"`
	LastIndex     uint64 `json:"lastIndex"`
	SnapshotIndex uint64 `json:"snapshotIndex"`
}
