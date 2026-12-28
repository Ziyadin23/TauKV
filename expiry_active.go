package taukv

import (
	"errors"
	"slices"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/iterator"
	"github.com/Ziyadin23/TauKV/internal/memtable"
)

// Active expiry frees the space of expired keys that no ordinary flush or
// compaction gets to. Reads never depend on it, so it only does work that
// pays for itself (D38).
const (
	// tableExpiryShare is the share of a table's bytes that must have expired
	// before the table is rewritten, so that rewriting it writes about three
	// bytes at most for each byte it frees.
	tableExpiryShare = 0.25
	// memtableExpiryShare is the share of an idle memtable's bytes that must
	// have expired before it is flushed early.
	memtableExpiryShare = 0.5
	// memtableExpiryMinFill is the fraction of MemtableSize below which an
	// idle memtable is left alone, whatever it holds.
	memtableExpiryMinFill = 0.25
)

// expiryUnknown is the expiryDueAt of a table that has not been inspected.
const expiryUnknown = -1

// expiryDue reports whether enough of the table has expired at now.
func (f *fileMeta) expiryDue(now int64) bool {
	at := f.expiryDueAt.Load()
	return at > 0 && expired(at, now)
}

// reclaimable reports whether rewriting f, a table of level, in place frees
// enough space at now: because enough of it has expired, or because it holds
// many tombstones, such as those of entries that expired before, and the
// tables below that they were kept for are gone.
func (v *version) reclaimable(level int, f *fileMeta, now int64) bool {
	if f.expiryDue(now) {
		return true
	}
	if !f.manyTombstones.Load() {
		return false
	}
	for _, files := range v.levels[level+1:] {
		i := findFile(files, f.smallestUser())
		if i < len(files) && files[i].overlaps(f.smallestUser(), f.largestUser()) {
			return false
		}
	}
	return true
}

// memtableExpiry is what expiryLoop, its only user, remembers about the active
// memtable between ticks.
type memtableExpiry struct {
	mem   *memtable.Memtable
	seq   uint64 // DB.lastSeq when mem was last looked at
	dueAt int64  // as fileMeta.expiryDueAt, for memtableExpiryShare
}

// expiryLoop runs expiryTick every ExpiryCheckInterval.
func (db *DB) expiryLoop() {
	defer db.bg.Done()
	t := time.NewTicker(db.opts.ExpiryCheckInterval)
	defer t.Stop()
	var mem memtableExpiry
	for {
		select {
		case <-db.stop:
			return
		case <-t.C:
			if !db.expiryTick(&mem) {
				return
			}
		}
	}
}

// expiryTick runs one iteration of active expiry: it inspects at most one table
// whose expiry times are unknown, flushes an idle memtable of mostly expired
// entries, and wakes the compactor if a table is due. It returns false when
// the database is closing or has recorded a background error.
func (db *DB) expiryTick(mem *memtableExpiry) bool {
	db.mu.Lock()
	if db.closing || db.bgErr != nil {
		db.mu.Unlock()
		return false
	}
	db.expiryPaused = false // retry what failed since the last tick
	v := db.current
	v.ref()
	db.mu.Unlock()
	defer v.unref()

	if !db.discoverTableExpiry(v) {
		return false
	}
	now := (&clock{db: db}).millis()
	if !db.flushExpiredMemtable(mem, now) {
		return false
	}
	if expiryWork(v, now) {
		db.mu.Lock()
		db.bgCond.Broadcast()
		db.mu.Unlock()
	}
	return true
}

// discoverTableExpiry inspects one table of v whose expiry times are unknown
// because it was loaded from the manifest. A table that cannot be read is not
// inspected again, so that it does not hold up the others; reads and ordinary
// compactions report its error. It returns false if db.stop was closed.
func (db *DB) discoverTableExpiry(v *version) bool {
	for _, files := range v.levels {
		for _, f := range files {
			if f.expiryDueAt.Load() != expiryUnknown {
				continue
			}
			p, stopped, err := db.scanExpiry(f.reader.NewIterator())
			if stopped {
				return false
			}
			if err != nil {
				p = new(expiryProfile)
			}
			p.setTable(f)
			return true
		}
	}
	return true
}

// scanExpiry returns the profile of all entries of it. stopped is true if
// db.stop was closed before the end.
func (db *DB) scanExpiry(it iterator.Iterator) (p *expiryProfile, stopped bool, err error) {
	p = new(expiryProfile)
	n := 0
	for it.First(); it.Valid(); it.Next() {
		if n++; n%1024 == 0 {
			select {
			case <-db.stop:
				return nil, true, nil
			default:
			}
		}
		p.add(it.Key(), it.Value())
	}
	if err := it.Err(); err != nil {
		return nil, false, err
	}
	return p, false, nil
}

// flushExpiredMemtable freezes the active memtable if nothing has been written
// since the last tick, it is large enough to matter and most of it has
// expired. A memtable in use is left alone: it fills up and is flushed anyway.
//
// This is optional work, so a failure to create the new WAL is not a
// background error: nothing has changed, and a later tick tries again. It
// returns false if db.stop was closed.
func (db *DB) flushExpiredMemtable(st *memtableExpiry, now int64) bool {
	db.mu.RLock()
	mem := db.mem
	db.mu.RUnlock()
	if seq := db.lastSeq.Load(); mem != st.mem || seq != st.seq {
		*st = memtableExpiry{mem: mem, seq: seq, dueAt: expiryUnknown}
		return true
	}
	if float64(mem.ApproximateSize()) < memtableExpiryMinFill*float64(db.opts.MemtableSize) {
		return true
	}
	if st.dueAt == expiryUnknown {
		p, stopped, _ := db.scanExpiry(mem.NewIterator()) // memory cannot fail
		if stopped {
			return false
		}
		st.dueAt = p.dueAt(memtableExpiryShare)
	}
	if st.dueAt == 0 || !expired(st.dueAt, now) {
		return true
	}

	if !db.writeMu.TryLock() {
		return true // a writer is active after all
	}
	defer db.writeMu.Unlock()
	db.mu.RLock()
	ok := db.bgErr == nil && !db.closing &&
		db.mem == mem && db.lastSeq.Load() == st.seq &&
		len(db.frozen) == 0 &&
		len(db.current.levels[0]) < db.opts.L0StopTrigger
	db.mu.RUnlock()
	if !ok || db.closed.Load() {
		return true
	}
	w, num, err := db.newLog()
	if err != nil {
		return true
	}
	db.installMemtable(w, num, true)
	return true
}

// expiryWork reports whether v may have a table for pickExpiryCompaction.
func expiryWork(v *version, now int64) bool {
	for level, files := range v.levels {
		for _, f := range files {
			if f.expiryDue(now) || level > 0 && v.reclaimable(level, f, now) {
				return true
			}
		}
	}
	return false
}

// pickExpiryCompaction picks tables that active expiry should rewrite.
// Requires db.mu.
//
// Below L0 a table is rewritten in place, on its own: its expired entries are
// dropped, or become tombstones where a deeper level may hold an older version
// of the key. The deepest tables go first, as that leaves fewer tombstones. L0
// tables can only move to L1 together, so that happens only if due tables make
// up at least half of what the compaction would rewrite; otherwise they wait
// for an ordinary one.
func (db *DB) pickExpiryCompaction(v *version, reserved *compaction) *compaction {
	now := (&clock{db: db}).millis()
	for level := numLevels - 1; level > 0; level-- {
		for _, f := range v.levels[level] {
			if !v.reclaimable(level, f, now) {
				continue
			}
			c := newExpiryCompaction(level, level, []*fileMeta{f}, nil)
			if !db.conflictsRunning(c, reserved) {
				return c
			}
		}
	}
	if db.l0Running() {
		return nil
	}
	var due, input uint64
	in0 := slices.Clone(v.levels[0])
	for _, f := range in0 {
		input += f.size
		if f.expiryDue(now) {
			due += f.size
		}
	}
	if due == 0 {
		return nil
	}
	smallest, largest := keyRange(in0)
	in1 := overlappingFiles(v.levels[1], smallest, largest)
	for _, f := range in1 {
		input += f.size
	}
	if 2*due < input {
		return nil
	}
	c := newExpiryCompaction(0, 1, in0, in1)
	if db.conflictsRunning(c, reserved) {
		return nil
	}
	return c
}

// expiryCompactionFailed handles the failure of an expiry compaction that
// changed nothing. It was optional, so the database carries on: tables with
// corrupt data are not tried again, and after any other error active expiry
// pauses until the next tick. Requires db.mu.
func (db *DB) expiryCompactionFailed(c *compaction, err error) {
	if errors.Is(err, base.ErrCorruption) {
		for _, files := range c.inputs {
			for _, f := range files {
				new(expiryProfile).setTable(f)
			}
		}
		return
	}
	db.expiryPaused = true
}
