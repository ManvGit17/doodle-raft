package wal

import (
	"errors"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync"
)

// FS is the small slice of a filesystem the WAL needs. OSFS is the real
// one; MemFS models a disk that loses unsynced writes in a crash, so crash
// recovery can be tested thousands of times per second.
type FS interface {
	// Create opens name for writing, truncating it.
	Create(name string) (File, error)
	// Append opens name for appending, creating it if needed.
	Append(name string) (File, error)
	ReadFile(name string) ([]byte, error)
	// Truncate cuts name to size bytes and makes that durable.
	Truncate(name string, size int64) error
	// Rename atomically replaces newname with oldname and makes it durable.
	Rename(oldname, newname string) error
	Remove(name string) error
	List() ([]string, error)
}

// File is an open file. Data is durable only after Sync returns.
type File interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

// OSFS is a directory on the real disk.
type OSFS struct{ Dir string }

func (o OSFS) path(n string) string { return filepath.Join(o.Dir, n) }

func (o OSFS) Create(name string) (File, error) {
	return os.OpenFile(o.path(name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
}

func (o OSFS) Append(name string) (File, error) {
	return os.OpenFile(o.path(name), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
}

func (o OSFS) ReadFile(name string) ([]byte, error) { return os.ReadFile(o.path(name)) }

func (o OSFS) Truncate(name string, size int64) error {
	f, err := os.OpenFile(o.path(name), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		return err
	}
	return f.Sync()
}

func (o OSFS) Rename(oldname, newname string) error {
	if err := os.Rename(o.path(oldname), o.path(newname)); err != nil {
		return err
	}
	return o.syncDir()
}

func (o OSFS) Remove(name string) error { return os.Remove(o.path(name)) }

func (o OSFS) List() ([]string, error) {
	des, err := os.ReadDir(o.Dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, d := range des {
		if !d.IsDir() {
			out = append(out, d.Name())
		}
	}
	return out, nil
}

// syncDir makes a rename durable. Windows cannot fsync a directory and
// makes renames durable through the filesystem journal instead.
func (o OSFS) syncDir() error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(o.Dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// MemFS is an in-memory disk. Each file has a durable part and a pending
// tail of unsynced writes. Crash keeps the durable part plus a random
// prefix of the tail (a torn write), as a real disk might.
type MemFS struct {
	mu    sync.Mutex
	files map[string]*memFile
	// FailSyncs makes every Sync fail without flushing, modelling a
	// process that dies between write and fsync.
	FailSyncs bool
}

// ErrSyncFailed is returned by Sync while MemFS.FailSyncs is set.
var ErrSyncFailed = errors.New("memfs: sync failed")

type memFile struct {
	durable []byte
	pending []byte
}

func NewMemFS() *MemFS { return &MemFS{files: map[string]*memFile{}} }

type memHandle struct {
	fs   *MemFS
	name string
}

func (m *MemFS) Create(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Truncation is treated as durable, the way the WAL only truncates
	// files it is about to rewrite and rename.
	m.files[name] = &memFile{}
	return &memHandle{m, name}, nil
}

func (m *MemFS) Append(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.files[name] == nil {
		m.files[name] = &memFile{}
	}
	return &memHandle{m, name}, nil
}

func (h *memHandle) Write(p []byte) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	f := h.fs.files[h.name]
	if f == nil {
		return 0, fs.ErrNotExist
	}
	f.pending = append(f.pending, p...)
	return len(p), nil
}

func (h *memHandle) Sync() error {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.fs.FailSyncs {
		return ErrSyncFailed
	}
	if f := h.fs.files[h.name]; f != nil {
		f.durable = append(f.durable, f.pending...)
		f.pending = nil
	}
	return nil
}

func (h *memHandle) Close() error { return nil }

func (m *MemFS) ReadFile(name string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f := m.files[name]
	if f == nil {
		return nil, fs.ErrNotExist
	}
	return slices.Concat(f.durable, f.pending), nil
}

func (m *MemFS) Truncate(name string, size int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	f := m.files[name]
	if f == nil {
		return fs.ErrNotExist
	}
	all := slices.Concat(f.durable, f.pending)
	if int(size) > len(all) {
		return errors.New("memfs: truncate past end")
	}
	f.durable, f.pending = all[:size:size], nil
	return nil
}

func (m *MemFS) Rename(oldname, newname string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	f := m.files[oldname]
	if f == nil {
		return fs.ErrNotExist
	}
	delete(m.files, oldname)
	m.files[newname] = f
	return nil
}

func (m *MemFS) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.files[name] == nil {
		return fs.ErrNotExist
	}
	delete(m.files, name)
	return nil
}

func (m *MemFS) List() ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.files))
	for n := range m.files {
		out = append(out, n)
	}
	sort.Strings(out)
	return out, nil
}

// Crash simulates power loss: every file keeps its durable bytes plus a
// random prefix of its unsynced bytes.
func (m *MemFS) Crash(rng *rand.Rand) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.FailSyncs = false
	for _, f := range m.files {
		keep := 0
		if len(f.pending) > 0 {
			keep = rng.IntN(len(f.pending) + 1)
		}
		f.durable = append(f.durable, f.pending[:keep]...)
		f.pending = nil
	}
}
