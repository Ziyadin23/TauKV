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

// frozenMemtable is a full memtable waiting to be flushed, with the WAL that
// holds its writes.
type frozenMemtable struct {
	mem    *memtable.Memtable
	logNum uint64
	// walClosed is closed once the WAL has been synced and closed in the
	// background (see makeRoomForWrite); the flusher waits for it before it
	// deletes the file.
	walClosed <-chan struct{}
	// expiry is set if active expiry froze the memtable before it was full.
	expiry bool
}

// walClose tracks the background sync and close of a rotated-out WAL.
type walClose struct {
	done chan struct{}
	err  error // valid once done is closed
}

func (c *walClose) wait() error {
	<-c.done
	return c.err
}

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
	// lastClose is the background close of the most recently rotated-out
	// WAL; guarded by writeMu.
	lastClose *walClose

	// mu guards the fields below. It is held only to read or swap pointers,
	// never during I/O. bgCond (on mu) is broadcast whenever a flush or
	// compaction finishes or a background error occurs.
	mu          sync.RWMutex
	bgCond      *sync.Cond
	mem         *memtable.Memtable // active memtable
	memLogNum   uint64             // WAL of the active memtable
	frozen      []frozenMemtable   // memtables waiting to be flushed, oldest first
	current     *version
	logNumber   uint64 // oldest WAL still needed, as recorded in the manifest
	nextFileNum uint64
	bgErr       error
	closing     bool
	// compactPointer[level] is the largest user key of the last file
	// compacted from level, for round-robin file selection.
	compactPointer [numLevels][]byte
	// running lists the compactions in progress; they never conflict with
	// each other (see conflicts).
	running []*compaction
	// expiryPaused stops expiry compactions after one failed, until the next
	// tick of expiryLoop.
	expiryPaused bool

	// Writers queue here; the writer at the head commits the whole queue
	// as one group (see write.go).
	queueMu  sync.Mutex
	queue    []*pendingWrite
	groupBuf []byte // reused by the group leader, guarded by writeMu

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
	if !db.opts.DisableCompaction && db.opts.ExpiryCheckInterval > 0 {
		db.bg.Add(1)
		go db.expiryLoop()
	}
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
		// Without a manifest every table would look obsolete and be deleted
		// by removeObsoleteFiles, so refuse to open instead.
		entries, err := os.ReadDir(db.dir)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if t, _ := parseFileName(e.Name()); t == fileTypeTable {
				return base.Corruptf("%s is missing but the directory contains tables", manifest.FileName)
			}
		}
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

	// The recovered table is not part of db.current until logAndApply
	// succeeds, so Open's cleanup cannot close it; do it here on failure.
	var edit versionEdit
	var recovered *fileMeta
	if !mem.Empty() {
		f, err := db.writeLevel0Table(mem)
		if err != nil {
			return err
		}
		recovered = f
		edit.addFile(0, f)
	}
	closeRecovered := func() {
		if recovered != nil {
			recovered.reader.Close()
		}
	}
	w, num, err := db.newLog()
	if err != nil {
		closeRecovered()
		return err
	}
	db.wal.Store(w)
	db.mem, db.memLogNum = memtable.New(), num
	edit.logNumber = num
	if err := db.logAndApply(&edit, nil); err != nil {
		closeRecovered()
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

// newLog creates a new WAL file and returns it with its number. The
// directory entry becomes durable with the log's first Sync (D28).
func (db *DB) newLog() (*wal.Writer, uint64, error) {
	num := db.newFileNum()
	w, err := wal.Create(logFileName(db.dir, num))
	if err != nil {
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
	f := &fileMeta{num: num, size: size, smallest: smallest, largest: largest, reader: r, path: path}
	f.expiryDueAt.Store(expiryUnknown)
	return f, nil
}

// installError is a failure of logAndApply after which the manifest on disk
// may already list the files of the edit. They must not be deleted, and the
// database must not go on as if nothing had happened.
type installError struct{ error }

func (e installError) Unwrap() error { return e.error }

// maybeInstalled reports whether err is, or wraps, an installError.
func maybeInstalled(err error) bool {
	var e installError
	return errors.As(err, &e)
}

// logAndApply builds the next version from the current one and the edit,
// writes it to the manifest and installs it. install, if not nil, runs under
// db.mu together with the swap. Waiters on bgCond are woken. Unless it fails
// with an installError, a failure leaves the manifest as it was.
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

	err := manifest.Write(db.dir, m)
	if err == nil && db.opts.testManifestWriteHook != nil {
		err = db.opts.testManifestWriteHook(edit)
	}
	if err != nil {
		// Drop the new version without deleting any file: that is up to the
		// caller. The manifest may be durable even so (the rename can succeed
		// before the directory sync fails), in which case the files the edit
		// added must stay; if it does not list them, Open cleans them up.
		for _, files := range next.levels {
			for _, f := range files {
				f.refs.Add(-1)
			}
		}
		if !errors.Is(err, fsutil.ErrUnchanged) {
			err = installError{err}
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

// makeRoomForWrite rotates the memtable when it is full, stalling while the
// frozen queue is full or L0 has too many files.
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
		case len(db.frozen) >= db.opts.MaxFrozenMemtables,
			!db.opts.DisableCompaction && len(db.current.levels[0]) >= db.opts.L0StopTrigger:
			db.counters.writeStalls.Add(1)
			t0 := time.Now()
			db.bgCond.Wait()
			db.counters.stallNanos.Add(int64(time.Since(t0)))
		default:
			db.mu.Unlock()
			return db.rotateMemtableLocked()
		}
	}
}

// rotateMemtableLocked freezes the active memtable and starts a new one.
// Requires writeMu; must be called without db.mu held.
func (db *DB) rotateMemtableLocked() error {
	w, num, err := db.newLog()
	if err != nil {
		db.setBgErr(err)
		return err
	}
	db.installMemtable(w, num, false)
	return nil
}

// installMemtable freezes the active memtable, starts closing its WAL in the
// background, and installs a fresh memtable with w, the WAL numbered num.
// expiry is as in frozenMemtable.
// Requires writeMu; must be called without db.mu held.
func (db *DB) installMemtable(w *wal.Writer, num uint64, expiry bool) {
	// Closing syncs the old log, which can take tens of milliseconds
	// for a full memtable's worth of dirty data; do it off the write
	// path (D27).
	//
	// The new log must not become durable before the old one: its
	// first sync waits for the old log's close and reports its error.
	prev := db.lastClose
	if prev != nil {
		w.SetPredecessor(prev.wait)
	}
	cur := &walClose{done: make(chan struct{})}
	db.lastClose = cur
	closed := cur.done
	old := db.wal.Swap(w)
	db.bg.Add(1)
	go func() {
		defer db.bg.Done()
		defer close(cur.done)
		if err := old.Close(); err != nil {
			cur.err = err
			db.setBgErr(err)
		}
	}()
	db.mu.Lock()
	db.frozen = append(db.frozen, frozenMemtable{db.mem, db.memLogNum, closed, expiry})
	db.mem, db.memLogNum = memtable.New(), num
	db.bgCond.Broadcast() // wake the flusher
	db.mu.Unlock()
}

// readState holds a consistent point-in-time view of the database's memtables,
// SSTable version and sequence number. The caller holds a reference on v and
// must release it with v.unref().
type readState struct {
	mem    *memtable.Memtable
	frozen []frozenMemtable
	v      *version
	seq    uint64
}

func (db *DB) captureReadState() (readState, error) {
	if db.closed.Load() {
		return readState{}, ErrClosed
	}
	if h := db.opts.testBeforeReadState; h != nil {
		h()
	}
	// Load the snapshot after capturing the state, while still holding the
	// lock: rotations and installs of flushes and compactions need it
	// exclusively, so nothing can drop a version at or below seq from the
	// captured memtables and version in between. Loading seq first would let
	// a flush or compaction discard shadowed versions the snapshot needs
	// (D14). See docs/PLAN.md.
	db.mu.RLock()
	var frozen []frozenMemtable
	if len(db.frozen) > 0 {
		frozen = slices.Clone(db.frozen)
	}
	st := readState{
		mem:    db.mem,
		frozen: frozen,
		v:      db.current,
		seq:    db.lastSeq.Load(),
	}
	st.v.ref()
	db.mu.RUnlock()
	return st, nil
}

// get returns a copy of the value of key and its expiry time, zero for none,
// as of now.
func (st readState) get(key []byte, now *clock) ([]byte, int64, error) {
	value, kind, found := st.mem.Get(key, st.seq)
	for i := len(st.frozen) - 1; i >= 0 && !found; i-- {
		value, kind, found = st.frozen[i].mem.Get(key, st.seq)
	}
	if !found {
		var err error
		if value, kind, found, err = st.v.get(key, st.seq); err != nil {
			return nil, 0, err
		}
	}
	if !found {
		return nil, 0, ErrNotFound
	}
	value, expireAt, err := resolve(kind, value, now)
	if err != nil {
		return nil, 0, err
	}
	return slices.Clone(value), expireAt, nil
}

// Get returns the value for key, or ErrNotFound. The returned slice is a copy
// owned by the caller. A key that has expired is not found.
func (db *DB) Get(key []byte) ([]byte, error) {
	now := clock{db: db}
	value, _, err := db.get(key, &now)
	return value, err
}

// get returns a copy of the value of key and its expiry time, zero for none,
// as of now.
func (db *DB) get(key []byte, now *clock) ([]byte, int64, error) {
	st, err := db.captureReadState()
	if err != nil {
		return nil, 0, err
	}
	defer st.v.unref()
	return st.get(key, now)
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
	// A failed flush, compaction or sync means the database did not do all
	// it was asked to; report it rather than a clean shutdown.
	db.mu.RLock()
	bgErr := db.bgErr
	db.mu.RUnlock()
	if err == nil && !errors.Is(bgErr, errCompactionAborted) {
		err = bgErr
	}
	return err
}
