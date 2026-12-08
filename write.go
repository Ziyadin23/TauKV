package taukv

import (
	"errors"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/wal"
)

// maxGroupBytes caps how many bytes of batches one group commit combines.
const maxGroupBytes = 1 << 20

// errBecomeLeader tells a queued writer that it is now at the head of the
// queue and must commit the next group itself.
var errBecomeLeader = errors.New("become leader")

// pendingWrite is a batch waiting in the commit queue.
type pendingWrite struct {
	batch *Batch
	done  chan error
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
//
// Concurrent writers are committed in groups: the writer at the head of the
// queue (the leader) appends the batches of everyone queued behind it as one
// WAL record, fsyncs once if required, applies them to the memtable and then
// wakes the others. Under SyncAlways this shares one fsync among many
// writers.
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
	w := &pendingWrite{batch: b, done: make(chan error, 1)}
	db.queueMu.Lock()
	db.queue = append(db.queue, w)
	leader := len(db.queue) == 1
	db.queueMu.Unlock()
	if !leader {
		if err := <-w.done; err != errBecomeLeader {
			return err // committed (or failed) by another leader
		}
	}

	// We are the leader: take every write queued so far, up to a limit.
	db.queueMu.Lock()
	n, size := 1, w.batch.size()
	for n < len(db.queue) && size+db.queue[n].batch.size() <= maxGroupBytes {
		size += db.queue[n].batch.size()
		n++
	}
	group := db.queue[:n:n]
	db.queueMu.Unlock()

	err := db.commitGroup(group)

	db.queueMu.Lock()
	db.queue = db.queue[n:]
	var next *pendingWrite
	if len(db.queue) > 0 {
		next = db.queue[0]
	}
	db.queueMu.Unlock()
	for _, g := range group[1:] {
		g.done <- err
	}
	if next != nil {
		next.done <- errBecomeLeader
	}
	return err
}

// commitGroup writes a group of batches as one WAL record and applies them.
func (db *DB) commitGroup(group []*pendingWrite) error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.closed.Load() {
		return ErrClosed
	}
	if err := db.makeRoomForWrite(); err != nil {
		return err
	}

	var count uint64
	for _, g := range group {
		count += uint64(g.batch.count)
	}
	seq := db.lastSeq.Load() + 1
	if seq+count > base.MaxSeq {
		return errors.New("taukv: sequence numbers exhausted")
	}
	var data []byte
	if len(group) == 1 {
		data = group[0].batch.encode(seq)
	} else {
		data = db.combine(group, seq, count)
	}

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
		db.counters.walSyncs.Add(1)
	}
	mem := db.mem // only replaced under writeMu, which we hold
	if _, _, err := decodeBatch(data, func(seq uint64, kind base.Kind, key, value []byte) {
		mem.Add(seq, kind, key, value)
	}); err != nil {
		return err
	}
	// Publishing lastSeq makes the whole group visible at once.
	db.lastSeq.Store(seq + count - 1)
	db.counters.userBytes.Add(int64(len(data) - batchHeaderLen))
	db.counters.walBytes.Add(int64(len(data) + wal.HeaderLen))
	return nil
}

// combine concatenates the operations of several batches into one encoded
// batch starting at seq. Requires writeMu.
func (db *DB) combine(group []*pendingWrite, seq, count uint64) []byte {
	var combined Batch
	combined.data = append(db.groupBuf[:0], make([]byte, batchHeaderLen)...)
	for _, g := range group {
		combined.data = append(combined.data, g.batch.data[batchHeaderLen:]...)
	}
	combined.count = uint32(count)
	data := combined.encode(seq)
	if cap(data) <= 4*maxGroupBytes {
		db.groupBuf = data
	}
	return data
}
