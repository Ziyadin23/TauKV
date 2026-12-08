package taukv

import (
	"bytes"
	"os"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/memtable"
	"github.com/Ziyadin23/TauKV/internal/sstable"
)

// flushLoop writes frozen memtables to L0 SSTables. On Close it finishes a
// pending flush before returning.
func (db *DB) flushLoop() {
	defer db.bg.Done()
	for {
		db.mu.Lock()
		for db.imm == nil && !db.closing && db.bgErr == nil {
			db.bgCond.Wait()
		}
		imm, immLog := db.imm, db.immLogNum
		failed := db.bgErr != nil
		db.mu.Unlock()
		if imm == nil || failed {
			return
		}
		if err := db.flush(imm, immLog); err != nil {
			db.setBgErr(err)
			return
		}
	}
}

// flush writes imm to a new L0 table, records it in the manifest, clears the
// frozen memtable and deletes its WAL.
func (db *DB) flush(imm *memtable.Memtable, immLog uint64) error {
	f, err := db.writeLevel0Table(imm)
	if err != nil {
		return err
	}
	db.mu.RLock()
	logNum := db.memLogNum // the WAL of the active memtable is now the oldest needed
	db.mu.RUnlock()
	var edit versionEdit
	edit.addFile(0, f)
	edit.logNumber = logNum
	if err := db.logAndApply(&edit, func() { db.imm = nil }); err != nil {
		f.reader.Close()
		return err
	}
	db.counters.flushes.Add(1)
	removeFile(logFileName(db.dir, immLog))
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
	for it.First(); it.Valid(); it.Next() {
		ukey := base.UserKey(it.Key())
		if lastUser != nil && bytes.Equal(ukey, lastUser) {
			continue
		}
		lastUser = ukey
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
	return db.openTable(num, meta.Size, meta.Smallest, meta.Largest)
}

// removeFile deletes a file that is no longer needed. Failures are ignored:
// leftover files are removed by the next Open.
func removeFile(path string) { _ = os.Remove(path) }
