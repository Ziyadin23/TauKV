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
	"github.com/Ziyadin23/TauKV/internal/fsutil"
	"github.com/Ziyadin23/TauKV/internal/memtable"
	"github.com/Ziyadin23/TauKV/internal/wal"
)

// DB is an open database.
type DB struct {
	dir  string
	opts Options
	lock *os.File

	// writeMu serialises writers: WAL appends, memtable inserts and memtable
	// rotation.
	writeMu sync.Mutex
	wal     *wal.Writer // guarded by writeMu
	walNum  uint64      // guarded by writeMu

	// mu guards the fields below. It is held only to read or swap pointers,
	// never during I/O.
	mu          sync.RWMutex
	mem         *memtable.Memtable
	nextFileNum uint64
	bgErr       error

	// lastSeq is the sequence number of the newest write visible to readers.
	lastSeq atomic.Uint64
	closed  atomic.Bool

	stop chan struct{}
	bg   sync.WaitGroup
}

// Open opens the database in dir, creating it if needed, and recovers any
// data in its write-ahead logs.
func Open(dir string, opts *Options) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := fsutil.Lock(lockFilePath(dir))
	if err != nil {
		return nil, err
	}
	db := &DB{
		dir:         dir,
		opts:        opts.withDefaults(),
		lock:        lock,
		mem:         memtable.New(),
		nextFileNum: 1,
		stop:        make(chan struct{}),
	}
	if err := db.recover(); err != nil {
		lock.Close()
		return nil, err
	}
	if db.opts.Sync == SyncBatch {
		db.bg.Add(1)
		go db.syncLoop()
	}
	return db, nil
}

func lockFilePath(dir string) string { return filepath.Join(dir, lockFileName) }

// recover replays the write-ahead logs found in the directory into the
// memtable and starts a new log.
func (db *DB) recover() error {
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
		if t == fileTypeLog {
			logs = append(logs, num)
		}
	}
	slices.Sort(logs)
	for i, num := range logs {
		if err := db.replayLog(num, i == len(logs)-1); err != nil {
			return err
		}
	}
	return db.newLog()
}

// replayLog applies the records of one log file to the memtable. A torn
// final record in the newest log is cut off so the log is clean afterwards.
func (db *DB) replayLog(num uint64, newest bool) error {
	path := logFileName(db.dir, num)
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	valid, err := wal.Decode(data, newest, func(payload []byte) error {
		first, count, err := decodeBatch(payload, func(seq uint64, kind base.Kind, key, value []byte) {
			db.mem.Add(seq, kind, key, value)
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
		if err := truncateFile(path, int64(valid)); err != nil {
			return err
		}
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

// newLog creates a new WAL file and makes it current. Requires writeMu (or
// exclusive access during Open).
func (db *DB) newLog() error {
	db.mu.Lock()
	num := db.nextFileNum
	db.nextFileNum++
	db.mu.Unlock()
	w, err := wal.Create(logFileName(db.dir, num))
	if err != nil {
		return err
	}
	if err := fsutil.SyncDir(db.dir); err != nil {
		w.Close()
		return err
	}
	db.wal, db.walNum = w, num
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
			db.writeMu.Lock()
			w := db.wal
			db.writeMu.Unlock()
			if err := w.Sync(); err != nil {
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
	db.mu.Unlock()
}

func (db *DB) backgroundError() error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.bgErr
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

// Write applies all operations in b atomically: after a crash either all or
// none of them are present.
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
	if err := db.backgroundError(); err != nil {
		return err
	}

	seq := db.lastSeq.Load() + 1
	if seq+uint64(b.count) > base.MaxSeq {
		return errors.New("taukv: sequence numbers exhausted")
	}
	data := b.encode(seq)
	if err := db.wal.Append(data); err != nil {
		// The log may now end in a partial record; refuse further writes.
		db.setBgErr(err)
		return err
	}
	if db.opts.Sync == SyncAlways {
		if err := db.wal.Sync(); err != nil {
			db.setBgErr(err)
			return err
		}
	}
	mem := db.mem
	if _, _, err := decodeBatch(data, func(seq uint64, kind base.Kind, key, value []byte) {
		mem.Add(seq, kind, key, value)
	}); err != nil {
		return err
	}
	// Publishing lastSeq makes the whole batch visible at once.
	db.lastSeq.Store(seq + uint64(b.count) - 1)
	return nil
}

// Get returns the value for key, or ErrNotFound. The returned slice is a copy
// owned by the caller.
func (db *DB) Get(key []byte) ([]byte, error) {
	if db.closed.Load() {
		return nil, ErrClosed
	}
	seq := db.lastSeq.Load()
	db.mu.RLock()
	mem := db.mem
	db.mu.RUnlock()
	if v, kind, ok := mem.Get(key, seq); ok {
		if kind == base.KindDelete {
			return nil, ErrNotFound
		}
		return slices.Clone(v), nil
	}
	return nil, ErrNotFound
}

// Close flushes the log and releases the database. It is safe to call more
// than once.
func (db *DB) Close() error {
	db.writeMu.Lock()
	if db.closed.Swap(true) {
		db.writeMu.Unlock()
		return nil
	}
	db.writeMu.Unlock()
	close(db.stop)
	db.bg.Wait()

	err := db.wal.Close()
	if cerr := db.lock.Close(); err == nil {
		err = cerr
	}
	return err
}
