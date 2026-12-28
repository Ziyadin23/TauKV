package taukv

import (
	"bytes"
	"os"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/memtable"
	"github.com/Ziyadin23/TauKV/internal/sstable"
)

// flushLoop writes frozen memtables to L0 SSTables, oldest first. On Close it
// flushes every frozen memtable before returning.
func (db *DB) flushLoop() {
	defer db.bg.Done()
	for {
		db.mu.Lock()
		for len(db.frozen) == 0 && !db.closing && db.bgErr == nil {
			db.bgCond.Wait()
		}
		var oldest frozenMemtable
		if len(db.frozen) > 0 {
			oldest = db.frozen[0]
		}
		failed := db.bgErr != nil
		db.mu.Unlock()
		if oldest.mem == nil || failed {
			return
		}
		if h := db.opts.testFlushHook; h != nil {
			h()
		}
		err := db.flush(oldest)
		if err != nil && oldest.expiry && !maybeInstalled(err) && !db.spaceNeeded() {
			// Active expiry froze this memtable to free space, not because a
			// writer needs it: a brief failure must not stop the database.
			select {
			case <-db.stop:
				return // the WAL still has the data
			case <-time.After(min(db.opts.ExpiryCheckInterval, time.Second)):
				continue
			}
		}
		if err != nil {
			db.setBgErr(err)
			return
		}
	}
}

// spaceNeeded reports whether writers have filled another memtable, so that
// they are, or soon will be, waiting for a flush.
func (db *DB) spaceNeeded() bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return len(db.frozen) > 1 || db.mem.ApproximateSize() >= db.opts.MemtableSize
}

// flush writes imm, the oldest frozen memtable, to a new L0 table, records it
// in the manifest, removes it from the queue and deletes its WAL. Unless it
// fails with an installError, a failure changes nothing.
func (db *DB) flush(imm frozenMemtable) error {
	f, err := db.writeLevel0Table(imm.mem)
	if err != nil {
		return err
	}
	// The oldest WAL still needed belongs to the next oldest memtable that is
	// not flushed: the second frozen one, or else the active one. Only this
	// goroutine removes frozen memtables and rotations append to the queue's
	// tail, so a rotation after this read cannot make the value too new.
	db.mu.RLock()
	logNum := db.memLogNum
	if len(db.frozen) > 1 {
		logNum = db.frozen[1].logNum
	}
	db.mu.RUnlock()
	var edit versionEdit
	edit.addFile(0, f)
	edit.logNumber = logNum
	if err := db.logAndApply(&edit, func() { db.frozen = db.frozen[1:] }); err != nil {
		f.reader.Close()
		if !maybeInstalled(err) {
			removeFile(f.path)
		}
		return err
	}
	db.counters.flushes.Add(1)
	<-imm.walClosed // an open file cannot be deleted on every platform
	removeFile(logFileName(db.dir, imm.logNum))
	return nil
}

// writeLevel0Table writes the newest version of every key in mem (including
// tombstones) to a new SSTable. Older versions are dropped: readers that
// still need them hold a reference to the memtable itself.
func (db *DB) writeLevel0Table(mem *memtable.Memtable) (*fileMeta, error) {
	num := db.newFileNum()
	w, err := sstable.Create(tableFileName(db.dir, num), db.writerOptions())
	if err != nil {
		return nil, err
	}
	it := mem.NewIterator()
	var lastUser []byte
	var profile expiryProfile
	for it.First(); it.Valid(); it.Next() {
		ukey := base.UserKey(it.Key())
		if lastUser != nil && bytes.Equal(ukey, lastUser) {
			continue
		}
		lastUser = ukey
		profile.add(it.Key(), it.Value())
		if err := w.Add(it.Key(), it.Value()); err != nil {
			w.Abort()
			return nil, err
		}
	}
	meta, err := w.Finish()
	if err != nil {
		return nil, err
	}
	db.counters.flushBytes.Add(int64(meta.Size))
	f, err := db.openTable(num, meta.Size, meta.Smallest, meta.Largest)
	if err != nil {
		removeFile(tableFileName(db.dir, num))
		return nil, err
	}
	profile.setTable(f)
	return f, nil
}

// removeFile deletes a file that is no longer needed. Failures are ignored:
// leftover files are removed by the next Open.
func removeFile(path string) { _ = os.Remove(path) }
