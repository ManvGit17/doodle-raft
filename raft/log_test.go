package raft

import (
	"errors"
	"testing"
)

func ents(terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Index: uint64(i + 1), Term: t}
	}
	return out
}

func entsFrom(start uint64, terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Index: start + uint64(i), Term: t}
	}
	return out
}

func termsOf(l *raftLog) []uint64 {
	var out []uint64
	for _, e := range l.entries {
		out = append(out, e.Term)
	}
	return out
}

func equalTerms(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestLogTermLookup(t *testing.T) {
	l := newLog(Snapshot{Index: 3, Term: 2}, entsFrom(4, 2, 3))
	cases := []struct {
		i      uint64
		want   uint64
		wantOK bool
	}{
		{2, 0, false}, // compacted
		{3, 2, true},  // the snapshot point itself
		{4, 2, true},
		{5, 3, true},
		{6, 0, false}, // past the end
	}
	for _, c := range cases {
		got, ok := l.term(c.i)
		if got != c.want || ok != c.wantOK {
			t.Errorf("term(%d) = %d,%v want %d,%v", c.i, got, ok, c.want, c.wantOK)
		}
	}
}

func TestElectionRestrictionUpToDate(t *testing.T) {
	l := newLog(Snapshot{}, ents(1, 2, 2)) // last index 3, last term 2
	cases := []struct {
		idx, term uint64
		want      bool
	}{
		{3, 2, true},  // identical
		{4, 2, true},  // same term, longer
		{2, 2, false}, // same term, shorter
		{1, 3, true},  // higher last term wins regardless of length
		{9, 1, false}, // lower last term loses regardless of length
	}
	for _, c := range cases {
		if got := l.isUpToDate(c.idx, c.term); got != c.want {
			t.Errorf("isUpToDate(%d,%d) = %v want %v", c.idx, c.term, got, c.want)
		}
	}
}

func TestMaybeAppendTruncatesOnlyConflicts(t *testing.T) {
	cases := []struct {
		name      string
		log       []uint64
		prevIdx   uint64
		prevTerm  uint64
		incoming  []Entry
		wantOK    bool
		wantTerms []uint64
		wantNew   uint64
	}{
		{"append to end", []uint64{1, 1}, 2, 1, entsFrom(3, 2), true, []uint64{1, 1, 2}, 3},
		{"mismatch rejected", []uint64{1, 1}, 2, 2, entsFrom(3, 2), false, []uint64{1, 1}, 0},
		{"gap rejected", []uint64{1}, 3, 1, entsFrom(4, 1), false, []uint64{1}, 0},
		{"conflict truncates", []uint64{1, 1, 1, 1}, 1, 1, entsFrom(2, 2), true, []uint64{1, 2}, 2},
		{"matching suffix kept", []uint64{1, 1, 1, 1}, 1, 1, entsFrom(2, 1), true, []uint64{1, 1, 1, 1}, 2},
		{"empty heartbeat keeps log", []uint64{1, 2, 3}, 2, 2, nil, true, []uint64{1, 2, 3}, 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l := newLog(Snapshot{}, ents(c.log...))
			lastNew, ok := l.maybeAppend(c.prevIdx, c.prevTerm, c.incoming)
			if ok != c.wantOK || lastNew != c.wantNew {
				t.Fatalf("maybeAppend = %d,%v want %d,%v", lastNew, ok, c.wantNew, c.wantOK)
			}
			if got := termsOf(l); !equalTerms(got, c.wantTerms) {
				t.Fatalf("log terms = %v want %v", got, c.wantTerms)
			}
		})
	}
}

func TestTruncatingCommittedEntryPanics(t *testing.T) {
	l := newLog(Snapshot{}, ents(1, 1, 1))
	l.commitTo(2)
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic when truncating a committed entry")
		}
	}()
	l.maybeAppend(1, 1, entsFrom(2, 2))
}

func TestCommitNeverDecreases(t *testing.T) {
	l := newLog(Snapshot{}, ents(1, 1, 1))
	l.commitTo(3)
	if l.commitTo(1) || l.commit != 3 {
		t.Fatalf("commit went backwards to %d", l.commit)
	}
}

func TestCompactKeepsTermOfLastCompactedEntry(t *testing.T) {
	l := newLog(Snapshot{}, ents(1, 2, 3, 3))
	l.commitTo(3)
	l.applied = 3
	if err := l.compact(3, []byte("s")); err != nil {
		t.Fatal(err)
	}
	if l.firstIndex() != 4 || l.lastIndex() != 4 {
		t.Fatalf("after compact first=%d last=%d", l.firstIndex(), l.lastIndex())
	}
	if !l.matchTerm(3, 3) {
		t.Fatal("log matching across the compaction point must still work")
	}
	if err := l.compact(2, nil); !errors.Is(err, ErrCompacted) {
		t.Fatalf("second compaction err = %v", err)
	}
	if err := l.compact(4, nil); err == nil {
		t.Fatal("compacting past applied must fail")
	}
}
