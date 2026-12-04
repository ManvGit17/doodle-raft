package raft

import (
	"errors"
	"fmt"
)

// ErrCompacted is returned when asked to compact already-compacted entries.
var ErrCompacted = errors.New("raft: index already compacted")

// raftLog is the in-memory log: a snapshot (everything compacted so far)
// followed by the entries after it.
//
//	snap.Index | entries[0].Index = snap.Index+1 ... lastIndex()
type raftLog struct {
	snap    Snapshot
	entries []Entry

	// commit is the highest index known to be committed.
	commit uint64
	// applied is the highest index handed to the state machine.
	applied uint64
	// unstable is the lowest index not yet handed to the driver for
	// persistence. lastIndex()+1 when everything has been handed over.
	unstable uint64
}

func newLog(snap Snapshot, ents []Entry) *raftLog {
	l := &raftLog{snap: snap}
	for i, e := range ents {
		if e.Index != snap.Index+1+uint64(i) {
			panic(fmt.Sprintf("raft: restored entry %d has index %d, want %d", i, e.Index, snap.Index+1+uint64(i)))
		}
	}
	l.entries = append([]Entry(nil), ents...)
	l.commit = snap.Index
	l.applied = snap.Index
	l.unstable = l.lastIndex() + 1
	return l
}

func (l *raftLog) firstIndex() uint64 { return l.snap.Index + 1 }

func (l *raftLog) lastIndex() uint64 { return l.snap.Index + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	t, _ := l.term(l.lastIndex())
	return t
}

// term returns the term of the entry at i. ok is false when i was compacted
// away (i < snap.Index) or is past the end of the log.
func (l *raftLog) term(i uint64) (t uint64, ok bool) {
	switch {
	case i == l.snap.Index:
		return l.snap.Term, true
	case i < l.snap.Index || i > l.lastIndex():
		return 0, false
	}
	return l.entries[i-l.firstIndex()].Term, true
}

func (l *raftLog) matchTerm(i, t uint64) bool {
	got, ok := l.term(i)
	return ok && got == t
}

// isUpToDate is the election restriction (section 5.4.1): a candidate's log
// is at least as up to date as ours if its last term is higher, or the last
// terms are equal and its log is at least as long.
func (l *raftLog) isUpToDate(lastIndex, lastTerm uint64) bool {
	my := l.lastTerm()
	return lastTerm > my || (lastTerm == my && lastIndex >= l.lastIndex())
}

// slice returns a copy of entries [lo, hi). Both bounds must be in the log.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo >= hi {
		return nil
	}
	if lo < l.firstIndex() || hi > l.lastIndex()+1 {
		panic(fmt.Sprintf("raft: slice [%d,%d) out of range [%d,%d]", lo, hi, l.firstIndex(), l.lastIndex()))
	}
	out := make([]Entry, hi-lo)
	copy(out, l.entries[lo-l.firstIndex():hi-l.firstIndex()])
	return out
}

// appendLeader appends entries created by the leader itself.
func (l *raftLog) appendLeader(ents ...Entry) {
	l.entries = append(l.entries, ents...)
	if l.unstable > ents[0].Index {
		l.unstable = ents[0].Index
	}
}

// truncateFrom drops every entry at index i and after. Committed entries
// can never be dropped; doing so would be a safety violation.
func (l *raftLog) truncateFrom(i uint64) {
	if i <= l.commit {
		panic(fmt.Sprintf("raft: truncating committed entry %d (commit %d)", i, l.commit))
	}
	l.entries = l.entries[:i-l.firstIndex()]
	if l.unstable > i {
		l.unstable = i
	}
}

// maybeAppend is the follower side of AppendEntries after the term check.
// It returns the index of the last new entry and false when the log
// matching check on (prevIndex, prevTerm) fails.
//
// Only entries that conflict with the leader's (same index, different term)
// cause truncation. An entry that already matches is kept, so a delayed,
// shorter AppendEntries can never cut off entries a newer one appended.
func (l *raftLog) maybeAppend(prevIndex, prevTerm uint64, ents []Entry) (lastNew uint64, ok bool) {
	if !l.matchTerm(prevIndex, prevTerm) {
		return 0, false
	}
	lastNew = prevIndex + uint64(len(ents))
	for i, e := range ents {
		if e.Index <= l.snap.Index {
			continue // compacted, therefore committed, therefore matching
		}
		if e.Index > l.lastIndex() {
			l.appendLeader(ents[i:]...)
			break
		}
		if t, _ := l.term(e.Index); t != e.Term {
			l.truncateFrom(e.Index)
			l.appendLeader(ents[i:]...)
			break
		}
	}
	return lastNew, true
}

// commitTo raises commit. It never lowers it.
func (l *raftLog) commitTo(i uint64) bool {
	if i > l.commit {
		if i > l.lastIndex() {
			panic(fmt.Sprintf("raft: commit %d past last index %d", i, l.lastIndex()))
		}
		l.commit = i
		return true
	}
	return false
}

// compact drops entries up to and including i, which must be applied.
func (l *raftLog) compact(i uint64, data []byte) error {
	if i <= l.snap.Index {
		return ErrCompacted
	}
	if i > l.applied {
		return fmt.Errorf("raft: compact %d beyond applied %d", i, l.applied)
	}
	t, _ := l.term(i)
	l.entries = append([]Entry(nil), l.entries[i-l.firstIndex()+1:]...)
	l.snap = Snapshot{Index: i, Term: t, Data: data}
	return nil
}

// restore replaces the whole log with a snapshot received from the leader.
func (l *raftLog) restore(s Snapshot) {
	l.snap = s
	l.entries = nil
	l.commit = s.Index
	l.applied = s.Index
	l.unstable = s.Index + 1
}
