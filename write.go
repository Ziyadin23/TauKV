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

// pendingWrite is a write waiting in the commit queue: either a batch or an
// update function.
type pendingWrite struct {
	batch  *Batch
	update func(*Tx) error
	done   chan error
	// err and panicked are set by the leader before it signals done.
	err      error
	panicked *updatePanic
}

// size is the number of bytes the write is known to add to a group; what an
// update adds is known only after it has run.
func (w *pendingWrite) size() int {
	if w.batch == nil {
		return 0
	}
	return w.batch.size()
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
// queue (the leader) appends the writes of everyone queued behind it as one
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
	return db.commit(&pendingWrite{batch: b})
}

// commit queues w and returns once a group containing it has been committed.
func (db *DB) commit(w *pendingWrite) error {
	w.done = make(chan error, 1)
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
	n, size := 1, w.size()
	for n < len(db.queue) && size+db.queue[n].size() <= maxGroupBytes {
		size += db.queue[n].size()
		n++
	}
	group := db.queue[:n:n]
	db.queueMu.Unlock()

	// Updates can fill the group early; the rest stays queued.
	n, err := db.commitGroup(group)
	group = group[:n]
	if err != nil {
		// Nothing was written, and what the updates read may be lost.
		for _, g := range group {
			g.err = err
		}
	}

	db.queueMu.Lock()
	db.queue = db.queue[n:]
	var next *pendingWrite
	if len(db.queue) > 0 {
		next = db.queue[0]
	}
	db.queueMu.Unlock()
	for _, g := range group[1:] {
		g.done <- g.err
	}
	if next != nil {
		next.done <- errBecomeLeader
	}
	return w.err
}

// commitGroup writes the leading writes of group as one WAL record and applies
// them. It returns how many of them it took, which is at least one.
func (db *DB) commitGroup(group []*pendingWrite) (int, error) {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.closed.Load() {
		return len(group), ErrClosed
	}
	if err := db.makeRoomForWrite(); err != nil {
		return len(group), err
	}

	n, b := db.combine(group)
	if b == nil || b.count == 0 {
		return n, nil // only updates that wrote nothing
	}
	return n, db.apply(b)
}

// apply logs b as one WAL record, applies it to the memtable and makes it
// visible. Requires writeMu, and room in the memtable (makeRoomForWrite).
func (db *DB) apply(b *Batch) error {
	seq := db.lastSeq.Load() + 1
	count := uint64(b.count)
	if seq+count > base.MaxSeq {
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

// clearChunkBytes is the size of the batches in which Clear deletes keys.
const clearChunkBytes = 1 << 20

// Clear deletes every key. No other write comes between the deletions: what
// was written before Clear is gone when it returns, and what is written during
// it takes effect afterwards. It takes time proportional to the number of keys
// and holds up all writes meanwhile. As with Delete, compactions free the disk
// space later.
//
// The keys are deleted in batches of about 1 MiB, in ascending order. Readers,
// and a database reopened after a crash or an error, may find only some of
// them deleted.
func (db *DB) Clear() error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	it := db.Scan(nil, nil) // sees every write, as we hold writeMu
	defer it.Close()
	var b Batch
	for more := it.Next(); more; {
		b.Delete(it.Key())
		more = it.Next()
		if more && b.size() < clearChunkBytes {
			continue
		}
		if err := db.makeRoomForWrite(); err != nil {
			return err
		}
		if err := db.apply(&b); err != nil {
			return err
		}
		b.Reset()
	}
	return it.Err()
}

// combine runs the updates of a group in queue order and concatenates the
// operations of its writes into one batch, stopping early once it holds
// maxGroupBytes. It returns how many writes it took and the batch, which is
// nil if a lone update failed. Requires writeMu.
func (db *DB) combine(group []*pendingWrite) (int, *Batch) {
	if len(group) == 1 { // no copy needed
		if g := group[0]; g.update != nil {
			return 1, db.runUpdate(g, nil, nil)
		}
		return 1, group[0].batch
	}
	combined := &Batch{data: append(db.groupBuf[:0], make([]byte, batchHeaderLen)...)}
	var pending overlay // the group's writes, indexed when an update reads
	n := 0
	for ; n < len(group); n++ {
		g := group[n]
		if n > 0 && len(combined.data)+g.size() > maxGroupBytes {
			break
		}
		b := g.batch
		if g.update != nil {
			b = db.runUpdate(g, &pending, combined.data[batchHeaderLen:])
		}
		if b != nil && b.count > 0 {
			combined.data = append(combined.data, b.data[batchHeaderLen:]...)
			combined.count += b.count
		}
	}
	if cap(combined.data) <= 4*maxGroupBytes {
		db.groupBuf = combined.data
	}
	return n, combined
}
