package taukv

import (
	"testing"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
)

// compactLevel merges every file of level into the next one.
func compactLevel(t *testing.T, db *DB, level int) {
	t.Helper()
	db.mu.RLock()
	v := db.current
	v.ref()
	db.mu.RUnlock()
	defer v.unref()
	if len(v.levels[level]) == 0 {
		return
	}
	lo, hi := keyRange(v.levels[level])
	c := newCompaction(level, v.levels[level], overlappingFiles(v.levels[level+1], lo, hi))
	if err := db.runCompaction(c, v); err != nil {
		t.Fatal(err)
	}
}

// entriesAt lists the entries for key in the tables of level.
func entriesAt(t *testing.T, db *DB, level int, key string) (kinds []base.Kind) {
	t.Helper()
	for _, f := range db.current.levels[level] {
		it := f.reader.NewIterator()
		for it.First(); it.Valid(); it.Next() {
			if string(base.UserKey(it.Key())) == key {
				_, kind := base.DecodeTrailer(it.Key())
				kinds = append(kinds, kind)
			}
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
	}
	return kinds
}

// TestExpiredCompaction checks that compacting away an expired entry never
// brings back an older version of its key from a deeper level.
func TestExpiredCompaction(t *testing.T) {
	clock := newTestClock()
	dir := t.TempDir()
	opts := clock.options(&Options{Sync: SyncOff, DisableCompaction: true})
	db := openTest(t, dir, opts)
	reopen := func() { // flushes the memtable to L0
		t.Helper()
		db.Close()
		db = openTest(t, dir, opts)
	}
	defer func() { db.Close() }()

	db.Put([]byte("k"), []byte("old"))
	reopen()
	compactLevel(t, db, 0)
	compactLevel(t, db, 1) // the old version is now in L2

	// Two overlapping L0 files, so that L0 is merged and not just moved.
	at := clock.in(10)
	putExpiring(t, db, "k", "newer", at)
	putExpiring(t, db, "live", "v", clock.in(1000))
	reopen()
	putExpiring(t, db, "k", "newest", at)
	putExpiring(t, db, "solo", "v", at)
	reopen()
	clock.advance(11)
	compactLevel(t, db, 0)

	if got := entriesAt(t, db, 1, "k"); len(got) != 1 || got[0] != base.KindDelete {
		t.Fatalf("L1 entries of k = %v, want a tombstone", got)
	}
	if got := entriesAt(t, db, 1, "live"); len(got) != 1 || got[0] != base.KindSetWithExpiry {
		t.Fatalf("L1 entries of live = %v", got)
	}
	mustNotFound(t, db, "k")
	// Even a clock set back does not revive what was compacted into a
	// tombstone.
	clock.advance(-11)
	mustNotFound(t, db, "k")
	clock.advance(11)

	compactLevel(t, db, 1) // meets the old version in the base level
	for level := range numLevels {
		for _, key := range []string{"k", "solo"} {
			if got := entriesAt(t, db, level, key); len(got) != 0 {
				t.Fatalf("L%d still holds %s: %v", level, key, got)
			}
		}
	}
	mustNotFound(t, db, "k")
	reopen()
	mustNotFound(t, db, "k")
	checkExpiry(t, db, "live", "v", time.UnixMilli(clock.ms.Load()-11+1000))
}
