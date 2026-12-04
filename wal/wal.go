// Package wal is doodle-raft's write-ahead log: the stable storage Raft
// requires for term, vote and log entries, plus snapshot files.
//
// The log is a sequence of records:
//
//	| length uint32 | crc32c uint32 | type byte | payload ... |
//
// length covers type and payload; the checksum covers the same bytes.
// Records are flushed (fsync) before Save returns, and the driver sends no
// message until Save has returned. A crash can tear only the final record;
// Open detects that by length or checksum and cuts it off.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"sort"
	"strings"

	"doodleraft/raft"
)

const (
	walFile    = "wal"
	walTmp     = "wal.tmp"
	snapPrefix = "snap-"
	snapSuffix = ".snap"
	tmpSuffix  = ".tmp"

	recHardState byte = 1
	recEntry     byte = 2
	recSnapshot  byte = 3

	headerSize = 8
	maxRecord  = 64 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt means the log is damaged somewhere other than a torn tail,
// which a crash cannot cause. The node refuses to start rather than guess.
var ErrCorrupt = errors.New("wal: corrupt log")

// State is what Open recovered.
type State struct {
	HardState raft.HardState
	Snapshot  *raft.Snapshot
	Entries   []raft.Entry
	// TornBytes is how many bytes of a torn final record were discarded.
	TornBytes int
}

// WAL appends records to the log file in an FS.
type WAL struct {
	fs FS
	f  File
}

// Open recovers state from fsys and opens the log for appending.
func Open(fsys FS) (*WAL, State, error) {
	var st State
	names, err := fsys.List()
	if err != nil {
		return nil, st, err
	}
	for _, n := range names {
		if strings.HasSuffix(n, tmpSuffix) {
			_ = fsys.Remove(n) // a snapshot or rewrite that never finished
		}
	}
	snap, err := loadNewestSnapshot(fsys, names)
	if err != nil {
		return nil, st, err
	}
	st.Snapshot = snap
	if err := replay(fsys, &st); err != nil {
		return nil, st, err
	}
	f, err := fsys.Append(walFile)
	if err != nil {
		return nil, st, err
	}
	return &WAL{fs: fsys, f: f}, st, nil
}

func replay(fsys FS, st *State) error {
	data, err := fsys.ReadFile(walFile)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var base uint64
	if st.Snapshot != nil {
		base = st.Snapshot.Index
	}
	off := 0
	for off < len(data) {
		body, ok := readRecord(data[off:])
		if !ok {
			break
		}
		if err := apply(st, &base, body); err != nil {
			return fmt.Errorf("%w at offset %d: %v", ErrCorrupt, off, err)
		}
		off += headerSize + len(body)
	}
	if off < len(data) {
		st.TornBytes = len(data) - off
		if err := fsys.Truncate(walFile, int64(off)); err != nil {
			return err
		}
	}
	return nil
}

// readRecord returns the body of the record at the start of b, or false
// when the record is incomplete or fails its checksum (a torn write).
func readRecord(b []byte) ([]byte, bool) {
	if len(b) < headerSize {
		return nil, false
	}
	n := binary.LittleEndian.Uint32(b[0:4])
	sum := binary.LittleEndian.Uint32(b[4:8])
	if n == 0 || n > maxRecord || int(n) > len(b)-headerSize {
		return nil, false
	}
	body := b[headerSize : headerSize+int(n)]
	if crc32.Checksum(body, crcTable) != sum {
		return nil, false
	}
	return body, true
}

func apply(st *State, base *uint64, body []byte) error {
	typ, p := body[0], body[1:]
	switch typ {
	case recHardState:
		if len(p) != 24 {
			return errors.New("bad hard state record")
		}
		st.HardState = raft.HardState{
			Term:   binary.LittleEndian.Uint64(p[0:]),
			Vote:   binary.LittleEndian.Uint64(p[8:]),
			Commit: binary.LittleEndian.Uint64(p[16:]),
		}
	case recEntry:
		if len(p) < 17 {
			return errors.New("bad entry record")
		}
		e := raft.Entry{
			Index: binary.LittleEndian.Uint64(p[0:]),
			Term:  binary.LittleEndian.Uint64(p[8:]),
			Type:  raft.EntryType(p[16]),
			Data:  append([]byte(nil), p[17:]...),
		}
		if e.Index <= *base {
			return nil // covered by the snapshot
		}
		next := *base + uint64(len(st.Entries)) + 1
		if e.Index > next {
			return fmt.Errorf("entry %d leaves a gap after %d", e.Index, next-1)
		}
		// Writing index i replaces i and everything after it, which is how
		// a follower's truncation of conflicting entries reaches the disk.
		st.Entries = append(st.Entries[:e.Index-*base-1], e)
	case recSnapshot:
		if len(p) != 16 {
			return errors.New("bad snapshot record")
		}
		idx := binary.LittleEndian.Uint64(p[0:])
		if st.Snapshot == nil || st.Snapshot.Index < idx {
			return fmt.Errorf("log starts at snapshot %d but no such snapshot file", idx)
		}
		st.Entries = st.Entries[:0]
	default:
		return fmt.Errorf("unknown record type %d", typ)
	}
	return nil
}

func appendRecord(buf []byte, typ byte, payload []byte) []byte {
	n := uint32(1 + len(payload))
	start := len(buf)
	buf = binary.LittleEndian.AppendUint32(buf, n)
	buf = binary.LittleEndian.AppendUint32(buf, 0)
	buf = append(buf, typ)
	buf = append(buf, payload...)
	sum := crc32.Checksum(buf[start+headerSize:], crcTable)
	binary.LittleEndian.PutUint32(buf[start+4:], sum)
	return buf
}

func encodeHardState(buf []byte, hs raft.HardState) []byte {
	p := make([]byte, 24)
	binary.LittleEndian.PutUint64(p[0:], hs.Term)
	binary.LittleEndian.PutUint64(p[8:], hs.Vote)
	binary.LittleEndian.PutUint64(p[16:], hs.Commit)
	return appendRecord(buf, recHardState, p)
}

func encodeEntry(buf []byte, e raft.Entry) []byte {
	p := make([]byte, 17, 17+len(e.Data))
	binary.LittleEndian.PutUint64(p[0:], e.Index)
	binary.LittleEndian.PutUint64(p[8:], e.Term)
	p[16] = byte(e.Type)
	p = append(p, e.Data...)
	return appendRecord(buf, recEntry, p)
}

// Save appends entries and then the hard state, and flushes them to disk
// before returning. ents[0].Index replaces whatever was at that index.
func (w *WAL) Save(hs *raft.HardState, ents []raft.Entry) error {
	if hs == nil && len(ents) == 0 {
		return nil
	}
	var buf []byte
	for _, e := range ents {
		buf = encodeEntry(buf, e)
	}
	if hs != nil {
		buf = encodeHardState(buf, *hs)
	}
	if _, err := w.f.Write(buf); err != nil {
		return err
	}
	return w.f.Sync()
}

// SaveSnapshot durably stores s, then rewrites the log to hold only hs and
// the entries after s.Index, and finally deletes older snapshots. A crash
// at any point leaves either the old state or the new one.
func (w *WAL) SaveSnapshot(s raft.Snapshot, hs raft.HardState, after []raft.Entry) error {
	name := snapName(s.Index)
	if err := writeAtomic(w.fs, name, encodeSnapshot(s)); err != nil {
		return err
	}
	marker := make([]byte, 16)
	binary.LittleEndian.PutUint64(marker[0:], s.Index)
	binary.LittleEndian.PutUint64(marker[8:], s.Term)
	buf := appendRecord(nil, recSnapshot, marker)
	for _, e := range after {
		buf = encodeEntry(buf, e)
	}
	buf = encodeHardState(buf, hs)
	if err := w.f.Close(); err != nil {
		return err
	}
	if err := writeAtomic(w.fs, walFile, buf); err != nil {
		return err
	}
	f, err := w.fs.Append(walFile)
	if err != nil {
		return err
	}
	w.f = f
	names, _ := w.fs.List()
	for _, n := range names {
		if idx, ok := parseSnapName(n); ok && idx < s.Index {
			_ = w.fs.Remove(n)
		}
	}
	return nil
}

// Close closes the log file.
func (w *WAL) Close() error { return w.f.Close() }

func writeAtomic(fsys FS, name string, data []byte) error {
	tmp := name + tmpSuffix
	f, err := fsys.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return fsys.Rename(tmp, name)
}

func snapName(index uint64) string { return fmt.Sprintf("%s%020d%s", snapPrefix, index, snapSuffix) }

func parseSnapName(n string) (uint64, bool) {
	if !strings.HasPrefix(n, snapPrefix) || !strings.HasSuffix(n, snapSuffix) {
		return 0, false
	}
	var idx uint64
	_, err := fmt.Sscanf(strings.TrimSuffix(strings.TrimPrefix(n, snapPrefix), snapSuffix), "%d", &idx)
	return idx, err == nil
}

// A snapshot file is a single record whose payload is index, term, data.
func encodeSnapshot(s raft.Snapshot) []byte {
	p := make([]byte, 16, 16+len(s.Data))
	binary.LittleEndian.PutUint64(p[0:], s.Index)
	binary.LittleEndian.PutUint64(p[8:], s.Term)
	p = append(p, s.Data...)
	return appendRecord(nil, recSnapshot, p)
}

func decodeSnapshot(b []byte) (*raft.Snapshot, bool) {
	body, ok := readRecord(b)
	if !ok || len(body) != len(b)-headerSize || body[0] != recSnapshot || len(body) < 17 {
		return nil, false
	}
	p := body[1:]
	return &raft.Snapshot{
		Index: binary.LittleEndian.Uint64(p[0:]),
		Term:  binary.LittleEndian.Uint64(p[8:]),
		Data:  append([]byte(nil), p[16:]...),
	}, true
}

func loadNewestSnapshot(fsys FS, names []string) (*raft.Snapshot, error) {
	type cand struct {
		idx  uint64
		name string
	}
	var cs []cand
	for _, n := range names {
		if idx, ok := parseSnapName(n); ok {
			cs = append(cs, cand{idx, n})
		}
	}
	sort.Slice(cs, func(i, j int) bool { return cs[i].idx > cs[j].idx })
	for _, c := range cs {
		b, err := fsys.ReadFile(c.name)
		if err != nil {
			return nil, err
		}
		if s, ok := decodeSnapshot(b); ok && s.Index == c.idx {
			return s, nil
		}
		// Snapshot files are renamed into place only after a flush, so a
		// bad one means real damage.
		return nil, fmt.Errorf("%w: snapshot %s fails its checksum", ErrCorrupt, c.name)
	}
	return nil, nil
}
