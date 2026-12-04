package wal

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"doodleraft/raft"
)

func entries(from, to, term uint64) []raft.Entry {
	var out []raft.Entry
	for i := from; i <= to; i++ {
		out = append(out, raft.Entry{Index: i, Term: term, Data: []byte(fmt.Sprintf("e%d", i))})
	}
	return out
}

func mustOpen(t *testing.T, fsys FS) (*WAL, State) {
	t.Helper()
	w, st, err := Open(fsys)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	return w, st
}

func indexes(es []raft.Entry) string {
	var out []string
	for _, e := range es {
		out = append(out, fmt.Sprintf("%d/%d", e.Index, e.Term))
	}
	return fmt.Sprint(out)
}

func TestEmptyOpen(t *testing.T) {
	_, st := mustOpen(t, NewMemFS())
	if !st.HardState.IsEmpty() || st.Snapshot != nil || len(st.Entries) != 0 {
		t.Fatalf("fresh WAL recovered %+v", st)
	}
}

// Pitfall B1: term, vote and log survive a restart.
func TestRoundTrip(t *testing.T) {
	for name, fsys := range map[string]FS{"mem": NewMemFS(), "os": OSFS{Dir: t.TempDir()}} {
		t.Run(name, func(t *testing.T) {
			w, _ := mustOpen(t, fsys)
			hs := raft.HardState{Term: 3, Vote: 2, Commit: 4}
			if err := w.Save(&hs, entries(1, 5, 3)); err != nil {
				t.Fatal(err)
			}
			w.Close()
			_, st := mustOpen(t, fsys)
			if st.HardState != hs {
				t.Fatalf("hard state %+v want %+v", st.HardState, hs)
			}
			if got := indexes(st.Entries); got != indexes(entries(1, 5, 3)) {
				t.Fatalf("entries %s", got)
			}
			if string(st.Entries[4].Data) != "e5" {
				t.Fatalf("data %q", st.Entries[4].Data)
			}
		})
	}
}

// A later write of index i replaces i and everything after it.
func TestOverwriteTruncatesSuffix(t *testing.T) {
	fsys := NewMemFS()
	w, _ := mustOpen(t, fsys)
	_ = w.Save(nil, entries(1, 5, 1))
	_ = w.Save(nil, entries(3, 3, 2))
	_, st := mustOpen(t, fsys)
	if got := indexes(st.Entries); got != "[1/1 2/1 3/2]" {
		t.Fatalf("entries %s", got)
	}
}

// A torn final record, cut at any byte, is detected and discarded; every
// earlier record survives and appends work afterwards.
func TestTornTailAtEveryOffset(t *testing.T) {
	base := NewMemFS()
	w, _ := mustOpen(t, base)
	_ = w.Save(&raft.HardState{Term: 1}, entries(1, 3, 1))
	good, _ := base.ReadFile(walFile)
	_ = w.Save(nil, entries(4, 4, 1))
	full, _ := base.ReadFile(walFile)

	for cut := len(good); cut < len(full); cut++ {
		fsys := NewMemFS()
		f, _ := fsys.Create(walFile)
		_, _ = f.Write(full[:cut])
		_ = f.Sync()
		w, st := mustOpen(t, fsys)
		if got := indexes(st.Entries); got != "[1/1 2/1 3/1]" {
			t.Fatalf("cut at %d: entries %s", cut, got)
		}
		if st.TornBytes != cut-len(good) {
			t.Fatalf("cut at %d: torn bytes %d want %d", cut, st.TornBytes, cut-len(good))
		}
		if err := w.Save(nil, entries(4, 4, 2)); err != nil {
			t.Fatal(err)
		}
		_, st = mustOpen(t, fsys)
		if got := indexes(st.Entries); got != "[1/1 2/1 3/1 4/2]" {
			t.Fatalf("cut at %d: after append entries %s", cut, got)
		}
	}
}

// A flipped bit in the final record fails its checksum.
func TestCorruptTailChecksum(t *testing.T) {
	fsys := NewMemFS()
	w, _ := mustOpen(t, fsys)
	_ = w.Save(nil, entries(1, 2, 1))
	data, _ := fsys.ReadFile(walFile)
	data[len(data)-1] ^= 0xff
	f, _ := fsys.Create(walFile)
	_, _ = f.Write(data)
	_ = f.Sync()
	_, st := mustOpen(t, fsys)
	if got := indexes(st.Entries); got != "[1/1]" {
		t.Fatalf("entries %s", got)
	}
}

// Entries that skip an index cannot come from a crash; refuse to start.
func TestGapIsCorruption(t *testing.T) {
	fsys := NewMemFS()
	w, _ := mustOpen(t, fsys)
	_ = w.Save(nil, entries(1, 1, 1))
	_ = w.Save(nil, entries(3, 3, 1))
	if _, _, err := Open(fsys); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v want ErrCorrupt", err)
	}
}

func TestSnapshotRewritesLog(t *testing.T) {
	for name, fsys := range map[string]FS{"mem": NewMemFS(), "os": OSFS{Dir: t.TempDir()}} {
		t.Run(name, func(t *testing.T) {
			w, _ := mustOpen(t, fsys)
			_ = w.Save(&raft.HardState{Term: 2, Commit: 8}, entries(1, 10, 2))
			s := raft.Snapshot{Index: 8, Term: 2, Data: []byte("canvas@8")}
			if err := w.SaveSnapshot(s, raft.HardState{Term: 2, Commit: 8}, entries(9, 10, 2)); err != nil {
				t.Fatal(err)
			}
			_ = w.Save(nil, entries(11, 11, 2))
			// A second snapshot deletes the first.
			if err := w.SaveSnapshot(raft.Snapshot{Index: 10, Term: 2, Data: []byte("canvas@10")}, raft.HardState{Term: 2, Commit: 10}, entries(11, 11, 2)); err != nil {
				t.Fatal(err)
			}
			w.Close()
			_, st := mustOpen(t, fsys)
			if st.Snapshot == nil || st.Snapshot.Index != 10 || string(st.Snapshot.Data) != "canvas@10" {
				t.Fatalf("snapshot %+v", st.Snapshot)
			}
			if got := indexes(st.Entries); got != "[11/2]" {
				t.Fatalf("entries %s", got)
			}
			names, _ := fsys.List()
			snaps := 0
			for _, n := range names {
				if _, ok := parseSnapName(n); ok {
					snaps++
				}
			}
			if snaps != 1 {
				t.Fatalf("files %v: want one snapshot left", names)
			}
		})
	}
}

// InstallSnapshot on a follower replaces its whole log.
func TestSnapshotWithNoEntriesReplacesLog(t *testing.T) {
	fsys := NewMemFS()
	w, _ := mustOpen(t, fsys)
	_ = w.Save(nil, entries(1, 4, 1)) // uncommitted, conflicting
	_ = w.SaveSnapshot(raft.Snapshot{Index: 20, Term: 3}, raft.HardState{Term: 3, Commit: 20}, nil)
	_ = w.Save(nil, entries(21, 22, 3))
	_, st := mustOpen(t, fsys)
	if st.Snapshot.Index != 20 || indexes(st.Entries) != "[21/3 22/3]" {
		t.Fatalf("snapshot %+v entries %s", st.Snapshot, indexes(st.Entries))
	}
}

// A crash part-way through a snapshot leaves the old state recoverable:
// leftover temp files are removed and ignored.
func TestCrashDuringSnapshotLeavesOldState(t *testing.T) {
	fsys := NewMemFS()
	w, _ := mustOpen(t, fsys)
	_ = w.Save(&raft.HardState{Term: 1, Commit: 3}, entries(1, 3, 1))
	f, _ := fsys.Create(snapName(3) + tmpSuffix)
	_, _ = f.Write([]byte("half a snapshot"))
	f2, _ := fsys.Create(walTmp)
	_, _ = f2.Write([]byte("half a log"))
	_, st := mustOpen(t, fsys)
	if st.Snapshot != nil || indexes(st.Entries) != "[1/1 2/1 3/1]" {
		t.Fatalf("recovered %+v", st)
	}
	names, _ := fsys.List()
	for _, n := range names {
		if n != walFile {
			t.Fatalf("leftover file %s", n)
		}
	}
}

// Snapshot file written but the log not yet rewritten: entries the
// snapshot covers are skipped, later ones are kept.
func TestCrashBetweenSnapshotAndRewrite(t *testing.T) {
	fsys := NewMemFS()
	w, _ := mustOpen(t, fsys)
	_ = w.Save(&raft.HardState{Term: 1, Commit: 5}, entries(1, 6, 1))
	if err := writeAtomic(fsys, snapName(5), encodeSnapshot(raft.Snapshot{Index: 5, Term: 1, Data: []byte("s")})); err != nil {
		t.Fatal(err)
	}
	_, st := mustOpen(t, fsys)
	if st.Snapshot.Index != 5 || indexes(st.Entries) != "[6/1]" {
		t.Fatalf("snapshot %+v entries %s", st.Snapshot, indexes(st.Entries))
	}
}

// MemFS crash model: synced bytes always survive, unsynced may be torn.
func TestMemFSCrashKeepsSyncedData(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 1000 {
		fsys := NewMemFS()
		w, _ := mustOpen(t, fsys)
		_ = w.Save(&raft.HardState{Term: 1}, entries(1, 3, 1))
		// An unsynced write, as if the process died inside Save.
		_, _ = w.f.Write(encodeEntry(nil, raft.Entry{Index: 4, Term: 1}))
		fsys.Crash(rng)
		_, st := mustOpen(t, fsys)
		if n := len(st.Entries); n != 3 && n != 4 {
			t.Fatalf("recovered %d entries", n)
		}
	}
}
