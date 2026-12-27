package taukv

import (
	"sync/atomic"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
)

// updateMinExpire returns the earlier positive expiry timestamp of cur and
// expireAt (0 means none).
func updateMinExpire(cur, expireAt int64) int64 {
	if expireAt > 0 && (cur == 0 || expireAt < cur) {
		return expireAt
	}
	return cur
}

// lowerAtomicMinExpire atomically lowers a to expireAt when expireAt is
// positive and a is either 0 or greater than expireAt.
func lowerAtomicMinExpire(a *atomic.Int64, expireAt int64) {
	if expireAt <= 0 {
		return
	}
	for {
		cur := a.Load()
		if cur > 0 && cur <= expireAt {
			return
		}
		if a.CompareAndSwap(cur, expireAt) {
			return
		}
	}
}

// expiryLoop periodically discovers expiry metadata on reopened tables,
// rotates an active memtable holding expired entries so they flush and reclaim
// RAM/WAL space, and wakes the compactor when any live SSTable holds expired
// entries.
func (db *DB) expiryLoop() {
	defer db.bg.Done()
	t := time.NewTicker(db.opts.ExpiryCheckInterval)
	defer t.Stop()
	for {
		select {
		case <-db.stop:
			return
		case <-t.C:
			if !db.expiryTick() {
				return
			}
		}
	}
}

// expiryTick runs one iteration of active expiry. It returns false when the
// database is closing or has recorded a background error.
func (db *DB) expiryTick() bool {
	db.mu.RLock()
	if db.closing || db.bgErr != nil {
		db.mu.RUnlock()
		return false
	}
	v := db.current
	v.ref()
	db.mu.RUnlock()
	defer v.unref()

	// (a) Lazy metadata discovery for at most one reopened table per tick.
	if !db.discoverTableExpiry(v) {
		return false
	}

	now := (&clock{db: db}).millis()

	// (b) Rotate the active memtable if it holds an expired key.
	db.maybeRotateExpiredMemtable(now)

	// (c) Wake the compactor if any live SSTable has expired entries.
	if versionHasExpired(v, now) {
		db.mu.Lock()
		db.bgCond.Broadcast()
		db.mu.Unlock()
	}
	return true
}

// discoverTableExpiry finds at most one table in v with unknown expiry
// metadata (-1), scans its entries to determine its earliest expiry timestamp,
// and stores it on f.minExpireAt. Returns false if db.stop was closed during
// the scan.
func (db *DB) discoverTableExpiry(v *version) bool {
	var target *fileMeta
outer:
	for level := range v.levels {
		for _, f := range v.levels[level] {
			if f.minExpireAt.Load() == -1 {
				target = f
				break outer
			}
		}
	}
	if target == nil {
		return true
	}
	minExp, stopped, ok := db.scanTableMinExpire(target)
	if stopped {
		return false
	}
	if ok {
		target.minExpireAt.Store(minExp)
	}
	return true
}

// scanTableMinExpire scans f for the earliest positive expiry timestamp among
// its KindSetWithExpiry entries (0 if none). stopped is true if db.stop closed
// mid-scan; ok is false if the iterator reported an error.
func (db *DB) scanTableMinExpire(f *fileMeta) (minExp int64, stopped bool, ok bool) {
	it := f.reader.NewIterator()
	var n int
	for it.First(); it.Valid(); it.Next() {
		if n++; n%1024 == 0 {
			select {
			case <-db.stop:
				return 0, true, false
			default:
			}
		}
		_, kind := base.DecodeTrailer(it.Key())
		if kind == base.KindSetWithExpiry {
			if expireAt, _, valid := base.SplitExpiry(it.Value()); valid {
				minExp = updateMinExpire(minExp, expireAt)
			}
		}
	}
	if err := it.Err(); err != nil {
		return 0, false, false
	}
	return minExp, false, true
}

// maybeRotateExpiredMemtable rotates the active memtable when its earliest
// expiry timestamp has passed, without blocking on stalled writers.
func (db *DB) maybeRotateExpiredMemtable(now int64) {
	memMin := db.memMinExpireAt.Load()
	if memMin <= 0 || !expired(memMin, now) {
		return
	}
	if !db.writeMu.TryLock() {
		return
	}
	defer db.writeMu.Unlock()
	if db.closed.Load() {
		return
	}
	db.mu.RLock()
	canRotate := db.bgErr == nil &&
		!db.closing &&
		!db.mem.Empty() &&
		len(db.frozen) == 0 &&
		len(db.current.levels[0]) < db.opts.L0StopTrigger
	db.mu.RUnlock()
	if !canRotate {
		return
	}
	memMin = db.memMinExpireAt.Load()
	if memMin <= 0 || !expired(memMin, now) {
		return
	}
	_ = db.rotateMemtableLocked()
}

// versionHasExpired reports whether any file in v is known to contain an
// entry whose expiry timestamp has passed at now.
func versionHasExpired(v *version, now int64) bool {
	for level := range v.levels {
		for _, f := range v.levels[level] {
			if exp := f.minExpireAt.Load(); exp > 0 && expired(exp, now) {
				return true
			}
		}
	}
	return false
}
