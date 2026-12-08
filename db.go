// Package taukv is an embeddable LSM-tree key-value storage engine.
//
// Keys and values are byte strings. Keys are kept in bytewise sorted order,
// so range scans are supported. Writes go to a write-ahead log and an
// in-memory skip list, which is flushed to immutable sorted files (SSTables)
// when it fills up. Background compaction merges SSTables level by level.
//
// A DB is safe for concurrent use by multiple goroutines.
package taukv

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/cache"
	"github.com/Ziyadin23/TauKV/internal/fsutil"
	"github.com/Ziyadin23/TauKV/internal/manifest"
	"github.com/Ziyadin23/TauKV/internal/memtable"
	"github.com/Ziyadin23/TauKV/internal/sstable"
	"github.com/Ziyadin23/TauKV/internal/wal"
)

// DB is an open database.
type DB struct {
	dir  string
	opts Options
	lock *os.File

	// writeMu serialises writers: WAL appends, memtable inserts and memtable
	// rotation. The current WAL is only replaced while it is held; the
	// atomic pointer lets the background syncer read it without the lock.
	writeMu sync.Mutex
	wal     atomic.Pointer[wal.Writer]

	// mu guards the fields below. It is held only to read or swap pointers,
	// never during I/O. bgCond (on mu) is broadcast whenever a flush or
	// compaction finishes or a background error occurs.
	mu          sync.RWMutex
	bgCond      *sync.Cond
	mem         *memtable.Memtable // active memtable
	memLogNum   uint64             // WAL of the active memtable
	imm         *memtable.Memtable // frozen memtable being flushed, or nil
	immLogNum   uint64             // WAL of the frozen memtable
	current     *version
	logNumber   uint64 // oldest WAL still needed, as recorded in the manifest
	nextFileNum uint64
	bgErr       error
	closing     bool
	// compactPointer[level] is the largest user key of the last file
	// compacted from level, for round-robin file selection.
	compactPointer [numLevels][]byte

	// manifestMu serialises version changes (flush and compaction installs).
	manifestMu sync.Mutex

	// lastSeq is the sequence number of the newest write visible to readers.
	lastSeq atomic.Uint64
	closed  atomic.Bool

	cache      *cache.Cache
	tableStats sstable.Stats
	counters   counters

	stop chan struct{}
	bg   sync.WaitGroup
}

// Open opens the database in dir, creating it if needed. Data in the
// write-ahead logs is recovered and flushed to an SSTable.
func Open(dir string, opts *Options) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := fsutil.Lock(filepath.Join(dir, lockFileName))
	if err != nil {
		return nil, err
	}
	db := &DB{
		dir:  dir,
		opts: opts.withDefaults(),
		lock: lock,
		stop: make(chan struct{}),
	}
	db.bgCond = sync.NewCond(&db.mu)
	if db.opts.BlockCacheSize > 0 {
		db.cache = cache.New(db.opts.BlockCacheSize)
	}
	if err := db.recover(); err != nil {
		if db.current != nil {
			db.closeTables()
		}
		if w := db.wal.Load(); w != nil {
			w.Close()
		}
		lock.Close()
		return nil, err
	}
	db.bg.Add(1)
	go db.flushLoop()
	if db.opts.Sync == SyncBatch {
		db.bg.Add(1)
		go db.syncLoop()
	}
	db.startCompactor()
	return db, nil
}

// recover loads the manifest, opens the live tables, replays the WALs, flushes
// the recovered data to L0, starts a new WAL and removes obsolete files.
func (db *DB) recover() error {
	m, err := manifest.Read(db.dir)
	if err != nil {
		return err
	}
	if m == nil {
		m = &manifest.Manifest{NextFileNum: 1}
	}
	db.nextFileNum = m.NextFileNum
	db.logNumber = m.LogNumber
	db.lastSeq.Store(m.LastSeq)

	var levels [numLevels][]*fileMeta
	for _, mf := range m.Files {
		f, err := db.openTable(mf.Num, mf.Size, mf.Smallest, mf.Largest)
		if err != nil {
			for _, files := range levels {
				for _, f := range files {
					f.reader.Close()
				}
			}
			if errors.Is(err, os.ErrNotExist) {
				return base.Corruptf("table %06d listed in manifest is missing", mf.Num)
			}
			return fmt.Errorf("open table %06d: %w", mf.Num, err)
		}
		levels[mf.Level] = append(levels[mf.Level], f)
	}
	for level := range levels {
		sortLevel(level, levels[level])
	}
	db.current = newVersion(levels)

	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return err
	}
	var logs []uint64
	for _, e := range entries {
		t, num := parseFileName(e.Name())
		if t == fileTypeUnknown {
			continue
		}
		db.nextFileNum = max(db.nextFileNum, num+1)
		if t == fileTypeLog && num >= db.logNumber {
			logs = append(logs, num)
		}
	}
	slices.Sort(logs)
	mem := memtable.New()
	for i, num := range logs {
		if err := db.replayLog(mem, num, i == len(logs)-1); err != nil {
			return err
		}
	}

	var edit versionEdit
	if !mem.Empty() {
		f, err := db.writeLevel0Table(mem)
		if err != nil {
			return err
		}
		edit.addFile(0, f)
	}
	w, num, err := db.newLog()
	if err != nil {
		return err
	}
	db.wal.Store(w)
	db.mem, db.memLogNum = memtable.New(), num
	edit.logNumber = num
	if err := db.logAndApply(&edit, nil); err != nil {
		return err
	}
	return db.removeObsoleteFiles()
}

// replayLog applies the records of one WAL file to mem. A torn final record
// in the newest log is cut off so the file is clean afterwards.
func (db *DB) replayLog(mem *memtable.Memtable, num uint64, newest bool) error {
	path := logFileName(db.dir, num)
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	valid, err := wal.Decode(data, newest, func(payload []byte) error {
		first, count, err := decodeBatch(payload, func(seq uint64, kind base.Kind, key, value []byte) {
			mem.Add(seq, kind, key, value)
		})
		if err != nil {
			return err
		}
		if last := first + uint64(count) - 1; count > 0 && last > db.lastSeq.Load() {
			db.lastSeq.Store(last)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("replay %s: %w", path, err)
	}
	if valid < len(data) {
		return truncateFile(path, int64(valid))
	}
	return nil
}

func truncateFile(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	err = f.Truncate(size)
	if serr := f.Sync(); err == nil {
		err = serr
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// removeObsoleteFiles deletes WALs older than the log number, tables not in
// the current version, and leftover temporary files. Called during Open.
func (db *DB) removeObsoleteFiles() error {
	live := map[uint64]bool{}
	for _, files := range db.current.levels {
		for _, f := range files {
			live[f.num] = true
		}
	}
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		t, num := parseFileName(name)
		obsolete := (t == fileTypeLog && num < db.logNumber) ||
			(t == fileTypeTable && !live[num]) ||
			name == manifest.FileName+".tmp"
		if obsolete {
			if err := os.Remove(filepath.Join(db.dir, name)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (db *DB) newFileNum() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	n := db.nextFileNum
	db.nextFileNum++
	return n
}

// newLog creates a new WAL file and returns it with its number.
func (db *DB) newLog() (*wal.Writer, uint64, error) {
	num := db.newFileNum()
	w, err := wal.Create(logFileName(db.dir, num))
	if err != nil {
		return nil, 0, err
	}
	if err := fsutil.SyncDir(db.dir); err != nil {
		w.Close()
		return nil, 0, err
	}
	return w, num, nil
}

func (db *DB) writerOptions() sstable.WriterOptions {
	return sstable.WriterOptions{BlockSize: db.opts.BlockSize, BloomBitsPerKey: db.opts.BloomBitsPerKey}
}

// openTable opens an SSTable file as a fileMeta with no references.
func (db *DB) openTable(num, size uint64, smallest, largest []byte) (*fileMeta, error) {
	path := tableFileName(db.dir, num)
	r, err := sstable.Open(path, num, db.cache, &db.tableStats)
	if err != nil {
		return nil, err
	}
	return &fileMeta{num: num, size: size, smallest: smallest, largest: largest, reader: r, path: path}, nil
}

// logAndApply builds the next version from the current one and the edit,
// writes it to the manifest and installs it. install, if not nil, runs under
// db.mu together with the swap. Waiters on bgCond are woken.
func (db *DB) logAndApply(edit *versionEdit, install func()) error {
	db.manifestMu.Lock()
	defer db.manifestMu.Unlock()

	db.mu.RLock()
	next := db.current.apply(edit)
	logNumber := db.logNumber
	if edit.logNumber != 0 {
		logNumber = edit.logNumber
	}
	m := &manifest.Manifest{
		NextFileNum: db.nextFileNum,
		LogNumber:   logNumber,
		LastSeq:     db.lastSeq.Load(),
		Files:       next.manifestFiles(),
	}
	db.mu.RUnlock()

	if err := manifest.Write(db.dir, m); err != nil {
		// Drop the new version without deleting any file: the files it
		// added are not referenced anywhere and are cleaned up on Open.
		for _, files := range next.levels {
			for _, f := range files {
				f.refs.Add(-1)
			}
		}
		return err
	}

	db.mu.Lock()
	prev := db.current
	db.current = next
	db.logNumber = logNumber
	if install != nil {
		install()
	}
	db.bgCond.Broadcast()
	db.mu.Unlock()
	prev.unref()
	return nil
}

// syncLoop fsyncs the WAL periodically for SyncBatch.
func (db *DB) syncLoop() {
	defer db.bg.Done()
	t := time.NewTicker(db.opts.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-db.stop:
			return
		case <-t.C:
			if err := db.wal.Load().Sync(); err != nil {
				db.setBgErr(err)
			}
		}
	}
}

func (db *DB) setBgErr(err error) {
	db.mu.Lock()
	if db.bgErr == nil {
		db.bgErr = err
	}
	db.bgCond.Broadcast()
	db.mu.Unlock()
}

// Put sets the value for key.
func (db *DB) Put(key, value []byte) error {
	var b Batch
	b.Put(key, value)
	return db.Write(&b)
}

// Delete removes key. Deleting a missing key is not an error.
func (db *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	return db.Write(&b)
}

// Write applies all operations in b atomically: readers see all or none of
// them, and after a crash either all or none of them are present.
func (db *DB) Write(b *Batch) error {
	if b.err != nil {
		return b.err
	}
	if b.Len() == 0 {
		return nil
	}
	if b.size() > MaxBatchSize {
		return ErrBatchTooLarge
	}
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.closed.Load() {
		return ErrClosed
	}
	if err := db.makeRoomForWrite(); err != nil {
		return err
	}

	seq := db.lastSeq.Load() + 1
	if seq+uint64(b.count) > base.MaxSeq {
		return errors.New("taukv: sequence numbers exhausted")
	}
	data := b.encode(seq)
	w := db.wal.Load()
	if err := w.Append(data); err != nil {
		// The log may now end in a partial record; refuse further writes.
		db.setBgErr(err)
		return err
	}
	if db.opts.Sync == SyncAlways {
		if err := w.Sync(); err != nil {
			db.setBgErr(err)
			return err
		}
	}
	mem := db.mem // only replaced under writeMu, which we hold
	if _, _, err := decodeBatch(data, func(seq uint64, kind base.Kind, key, value []byte) {
		mem.Add(seq, kind, key, value)
	}); err != nil {
		return err
	}
	// Publishing lastSeq makes the whole batch visible at once.
	db.lastSeq.Store(seq + uint64(b.count) - 1)
	db.counters.userBytes.Add(int64(len(data) - batchHeaderLen))
	db.counters.walBytes.Add(int64(len(data) + wal.HeaderLen))
	return nil
}

// makeRoomForWrite rotates the memtable when it is full, stalling while the
// previous memtable is still being flushed or L0 has too many files.
// Requires writeMu.
func (db *DB) makeRoomForWrite() error {
	db.mu.Lock()
	for {
		switch {
		case db.bgErr != nil:
			err := db.bgErr
			db.mu.Unlock()
			return err
		case db.mem.ApproximateSize() < db.opts.MemtableSize:
			db.mu.Unlock()
			return nil
		case db.imm != nil,
			!db.opts.DisableCompaction && len(db.current.levels[0]) >= db.opts.L0StopTrigger:
			db.counters.writeStalls.Add(1)
			db.bgCond.Wait()
		default:
			db.mu.Unlock()
			w, num, err := db.newLog()
			if err != nil {
				db.setBgErr(err)
				return err
			}
			old := db.wal.Swap(w)
			if err := old.Close(); err != nil {
				db.setBgErr(err)
				return err
			}
			db.mu.Lock()
			db.imm, db.immLogNum = db.mem, db.memLogNum
			db.mem, db.memLogNum = memtable.New(), num
			db.bgCond.Broadcast() // wake the flusher
			db.mu.Unlock()
			return nil
		}
	}
}

// Get returns the value for key, or ErrNotFound. The returned slice is a copy
// owned by the caller.
func (db *DB) Get(key []byte) ([]byte, error) {
	if db.closed.Load() {
		return nil, ErrClosed
	}
	// Load the snapshot before the state: everything up to seq is then
	// guaranteed to be in mem, imm or the version (see docs/PLAN.md).
	seq := db.lastSeq.Load()
	db.mu.RLock()
	mem, imm, v := db.mem, db.imm, db.current
	v.ref()
	db.mu.RUnlock()
	defer v.unref()

	value, kind, found := mem.Get(key, seq)
	if !found && imm != nil {
		value, kind, found = imm.Get(key, seq)
	}
	if !found {
		var err error
		if value, kind, found, err = v.get(key, seq); err != nil {
			return nil, err
		}
	}
	if !found || kind == base.KindDelete {
		return nil, ErrNotFound
	}
	return slices.Clone(value), nil
}

// closeTables closes the readers of every table in the current version
// without deleting any file.
func (db *DB) closeTables() {
	for _, files := range db.current.levels {
		for _, f := range files {
			f.reader.Close()
		}
	}
}

// Close waits for background work to finish, syncs the WAL and releases the
// database. Unflushed data stays in the WAL and is recovered by the next
// Open. Iterators must be closed before Close. Calling Close more than once
// is safe.
func (db *DB) Close() error {
	db.writeMu.Lock()
	if db.closed.Swap(true) {
		db.writeMu.Unlock()
		return nil
	}
	db.writeMu.Unlock()

	db.mu.Lock()
	db.closing = true
	db.bgCond.Broadcast()
	db.mu.Unlock()
	close(db.stop)
	db.bg.Wait()

	err := db.wal.Load().Close()
	db.closeTables()
	if cerr := db.lock.Close(); err == nil {
		err = cerr
	}
	return err
}
