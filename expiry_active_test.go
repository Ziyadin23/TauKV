package taukv

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
)

func waitUntil(t testing.TB, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func totalLevelFiles(s Stats) int {
	var n int
	for _, lv := range s.Levels {
		n += lv.Files
	}
	return n
}

func totalLevelBytes(s Stats) int64 {
	var n int64
	for _, lv := range s.Levels {
		n += lv.Bytes
	}
	return n
}

func forceFlushMemtable(t *testing.T, db *DB) {
	t.Helper()
	db.writeMu.Lock()
	err := db.rotateMemtableLocked()
	db.writeMu.Unlock()
	if err != nil {
		t.Fatalf("rotateMemtableLocked: %v", err)
	}
	waitUntil(t, 5*time.Second, "memtable flush", func() bool {
		return db.Stats().FrozenMemtables == 0
	})
}

func TestActiveExpiryMemtable(t *testing.T) {
	clk := newTestClock()
	opts := clk.options(&Options{
		Sync:                SyncOff,
		MemtableSize:        64 << 10,
		L0CompactionTrigger: 100,
		ExpiryCheckInterval: 10 * time.Millisecond,
	})
	db := openTest(t, t.TempDir(), opts)
	defer db.Close()

	val := string(bytes.Repeat([]byte("m"), 1024))
	at := clk.in(100)
	const nKeys = 20
	for i := 0; i < nKeys; i++ {
		putExpiring(t, db, fmt.Sprintf("mem-%03d", i), val, at)
	}

	st := db.Stats()
	if st.MemtableBytes == 0 {
		t.Fatalf("expected non-empty active memtable")
	}
	if totalLevelFiles(st) != 0 {
		t.Fatalf("expected 0 SSTables before expiry, got %d", totalLevelFiles(st))
	}

	// Advance clock past expiry with no further writes.
	clk.advance(101)

	waitUntil(t, 5*time.Second, "active memtable expiry reclamation", func() bool {
		s := db.Stats()
		return s.MemtableBytes == 0 &&
			s.FrozenMemtables == 0 &&
			totalLevelFiles(s) == 0 &&
			totalLevelBytes(s) == 0 &&
			s.ExpiryCompactions > 0 &&
			s.ExpiredKeysReclaimed >= nKeys
	})

	for i := 0; i < nKeys; i++ {
		mustNotFound(t, db, fmt.Sprintf("mem-%03d", i))
	}
	if got := scanAll(t, db, nil, nil); len(got) != 0 {
		t.Fatalf("expected empty scan, got %d keys", len(got))
	}

	// Ensure no runaway background rotations or expiry compactions once clean.
	before := db.Stats()
	time.Sleep(80 * time.Millisecond)
	after := db.Stats()
	if after.Flushes != before.Flushes || after.ExpiryCompactions != before.ExpiryCompactions {
		t.Fatalf("unexpected background activity after cleanup: flushes %d->%d, expiryCompactions %d->%d",
			before.Flushes, after.Flushes, before.ExpiryCompactions, after.ExpiryCompactions)
	}
}

func TestActiveExpiryColdSSTables(t *testing.T) {
	levels := []struct {
		name  string
		level int
	}{
		{"L0", 0},
		{"L1", 1},
		{"L6", numLevels - 1},
	}

	for _, tc := range levels {
		t.Run(tc.name, func(t *testing.T) {
			clk := newTestClock()
			opts := clk.options(&Options{
				Sync:                SyncOff,
				L0CompactionTrigger: 100,
				ExpiryCheckInterval: 10 * time.Millisecond,
			})
			db := openTest(t, t.TempDir(), opts)
			defer db.Close()

			bigVal := string(bytes.Repeat([]byte("x"), 2048))
			expAt := clk.in(100)
			liveAt := clk.in(10_000)

			const nExpired = 10
			for i := 0; i < nExpired; i++ {
				putExpiring(t, db, fmt.Sprintf("exp-%03d", i), bigVal, expAt)
			}
			putExpiring(t, db, "live-ttl", "still-alive", liveAt)
			if err := db.Put([]byte("perm"), []byte("forever")); err != nil {
				t.Fatal(err)
			}

			forceFlushMemtable(t, db)
			for lv := 0; lv < tc.level; lv++ {
				compactLevel(t, db, lv)
			}

			before := db.Stats()
			if before.Levels[tc.level].Files != 1 {
				t.Fatalf("expected 1 file at L%d, got stats %+v", tc.level, before.Levels)
			}
			bytesBefore := totalLevelBytes(before)

			// Expire only exp-* keys; live-ttl and perm remain valid.
			clk.advance(101)

			waitUntil(t, 5*time.Second, fmt.Sprintf("%s expiry compaction", tc.name), func() bool {
				s := db.Stats()
				return s.ExpiryCompactions >= 1 && s.ExpiredKeysReclaimed >= nExpired
			})
			waitForCompactions(t, db)

			for i := 0; i < nExpired; i++ {
				mustNotFound(t, db, fmt.Sprintf("exp-%03d", i))
			}
			checkExpiry(t, db, "live-ttl", "still-alive", liveAt)
			checkExpiry(t, db, "perm", "forever", time.Time{})

			afterFirst := db.Stats()
			if totalLevelBytes(afterFirst) >= bytesBefore {
				t.Fatalf("expected disk bytes to shrink: before=%d after=%d", bytesBefore, totalLevelBytes(afterFirst))
			}
			if tc.level == numLevels-1 && afterFirst.Levels[numLevels-1].Files != 1 {
				t.Fatalf("expected in-place L6 output file, got %+v", afterFirst.Levels)
			}

			// Verify no infinite compaction loop while live-ttl is not yet expired.
			time.Sleep(80 * time.Millisecond)
			if got := db.Stats().ExpiryCompactions; got != afterFirst.ExpiryCompactions {
				t.Fatalf("expiry compaction looped while no keys expired: %d -> %d", afterFirst.ExpiryCompactions, got)
			}

			// Now expire live-ttl as well; perm must stay intact and nothing is due any more.
			clk.advance(10_000)
			waitUntil(t, 5*time.Second, fmt.Sprintf("%s second expiry compaction", tc.name), func() bool {
				s := db.Stats()
				return s.ExpiryCompactions > afterFirst.ExpiryCompactions && s.ExpiredKeysReclaimed >= nExpired+1
			})
			waitForCompactions(t, db)

			mustNotFound(t, db, "live-ttl")
			checkExpiry(t, db, "perm", "forever", time.Time{})

			afterSecond := db.Stats()
			time.Sleep(80 * time.Millisecond)
			if got := db.Stats().ExpiryCompactions; got != afterSecond.ExpiryCompactions {
				t.Fatalf("expiry compaction looped after all expiring keys reclaimed: %d -> %d", afterSecond.ExpiryCompactions, got)
			}
		})
	}
}

func TestActiveExpiryAllExpiredL6Deleted(t *testing.T) {
	clk := newTestClock()
	opts := clk.options(&Options{
		Sync:                SyncOff,
		L0CompactionTrigger: 100,
		ExpiryCheckInterval: 10 * time.Millisecond,
	})
	db := openTest(t, t.TempDir(), opts)
	defer db.Close()

	at := clk.in(100)
	for i := 0; i < 8; i++ {
		putExpiring(t, db, fmt.Sprintf("k-%02d", i), "payload", at)
	}
	forceFlushMemtable(t, db)
	for lv := 0; lv < numLevels-1; lv++ {
		compactLevel(t, db, lv)
	}
	if db.Stats().Levels[numLevels-1].Files != 1 {
		t.Fatalf("expected 1 file at L6")
	}

	clk.advance(101)
	waitUntil(t, 5*time.Second, "all-expired L6 file deletion", func() bool {
		s := db.Stats()
		return s.Levels[numLevels-1].Files == 0 &&
			totalLevelFiles(s) == 0 &&
			totalLevelBytes(s) == 0 &&
			s.ExpiryCompactions >= 1 &&
			s.ExpiredKeysReclaimed >= 8
	})
}

func TestActiveExpiryAfterReopen(t *testing.T) {
	clk := newTestClock()
	dir := t.TempDir()

	// Create SSTables on disk with compaction disabled so they are loaded from
	// MANIFEST (expiryDueAt == expiryUnknown) on reopen.
	prepOpts := clk.options(&Options{
		Sync:              SyncOff,
		DisableCompaction: true,
	})
	db := openTest(t, dir, prepOpts)
	at := clk.in(100)
	const nExpired = 10
	for i := 0; i < nExpired; i++ {
		putExpiring(t, db, fmt.Sprintf("reopen-%02d", i), string(bytes.Repeat([]byte("r"), 1024)), at)
	}
	if err := db.Put([]byte("keep"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	db.Close()

	// First reopen flushes WAL to an L0 SSTable and records it in MANIFEST;
	// closing ensures the next open loads that table purely from MANIFEST.
	db = openTest(t, dir, prepOpts)
	if db.Stats().Levels[0].Files != 1 {
		t.Fatalf("expected 1 L0 file after WAL recovery, got %d", db.Stats().Levels[0].Files)
	}
	db.Close()

	// Advance clock while closed so the persisted SSTable is already expired on reopen.
	clk.advance(101)

	activeOpts := clk.options(&Options{
		Sync:                SyncOff,
		L0CompactionTrigger: 100,
		ExpiryCheckInterval: 10 * time.Millisecond,
	})
	db = openTest(t, dir, activeOpts)
	defer db.Close()

	waitUntil(t, 5*time.Second, "lazy discovery and reclamation after reopen", func() bool {
		s := db.Stats()
		return s.ExpiryCompactions >= 1 && s.ExpiredKeysReclaimed >= nExpired
	})
	waitForCompactions(t, db)

	for i := 0; i < nExpired; i++ {
		mustNotFound(t, db, fmt.Sprintf("reopen-%02d", i))
	}
	checkExpiry(t, db, "keep", "v", time.Time{})

	after := db.Stats()
	time.Sleep(80 * time.Millisecond)
	if got := db.Stats().ExpiryCompactions; got != after.ExpiryCompactions {
		t.Fatalf("unexpected repeated expiry compaction after reopen: %d -> %d", after.ExpiryCompactions, got)
	}
}

func TestActiveExpiryNoResurrection(t *testing.T) {
	clk := newTestClock()
	opts := clk.options(&Options{
		Sync:                SyncOff,
		L0CompactionTrigger: 100,
		ExpiryCheckInterval: 10 * time.Millisecond,
	})
	db := openTest(t, t.TempDir(), opts)
	defer db.Close()

	// Place an older permanent version of "k" in L2.
	if err := db.Put([]byte("k"), []byte("old-l2")); err != nil {
		t.Fatal(err)
	}
	forceFlushMemtable(t, db)
	compactLevel(t, db, 0)
	compactLevel(t, db, 1)
	if len(entriesAt(t, db, 2, "k")) != 1 {
		t.Fatalf("expected old version of k in L2")
	}

	// Overwrite "k" with an expiring value in L0.
	putExpiring(t, db, "k", "newer-l0", clk.in(100))
	forceFlushMemtable(t, db)
	if db.Stats().Levels[0].Files != 1 {
		t.Fatalf("expected 1 file in L0")
	}

	// Advance clock so L0 entry expires and triggers L0 -> L1 expiry compaction.
	clk.advance(101)
	waitUntil(t, 5*time.Second, "L0 expiry compaction", func() bool {
		s := db.Stats()
		return s.Levels[0].Files == 0 && s.ExpiryCompactions >= 1 && s.ExpiredKeysReclaimed >= 1
	})
	waitForCompactions(t, db)

	// Older value in L2 must NOT be resurrected; L1 must retain a tombstone.
	mustNotFound(t, db, "k")
	if got := scanAll(t, db, nil, nil); len(got) != 0 {
		t.Fatalf("scan resurrected key: %v", got)
	}
	if got := entriesAt(t, db, 1, "k"); len(got) != 1 || got[0] != base.KindDelete {
		t.Fatalf("L1 entries of k = %v, want [KindDelete]", got)
	}

	// A table of tombstones is never due, so it must not loop expiry compactions.
	afterL0 := db.Stats().ExpiryCompactions
	time.Sleep(80 * time.Millisecond)
	if got := db.Stats().ExpiryCompactions; got != afterL0 {
		t.Fatalf("tombstone table re-triggered expiry compaction: %d -> %d", afterL0, got)
	}

	// Also verify that rewriting L1 in place does not resurrect an L3 value.
	if err := db.Put([]byte("k2"), []byte("old-l3")); err != nil {
		t.Fatal(err)
	}
	forceFlushMemtable(t, db)
	compactLevel(t, db, 0)
	compactLevel(t, db, 1)
	compactLevel(t, db, 2)

	putExpiring(t, db, "k2", "newer-l1", clk.in(100))
	forceFlushMemtable(t, db)
	compactLevel(t, db, 0) // now in L1

	clk.advance(101)
	waitUntil(t, 5*time.Second, "L1 expiry compaction", func() bool {
		s := db.Stats()
		return s.ExpiryCompactions > afterL0 && s.ExpiredKeysReclaimed >= 2
	})
	waitForCompactions(t, db)

	mustNotFound(t, db, "k2")
	if got := entriesAt(t, db, 1, "k2"); len(got) != 1 || got[0] != base.KindDelete {
		t.Fatalf("L1 entries of k2 = %v, want [KindDelete]", got)
	}
}

func TestActiveExpiryDisabled(t *testing.T) {
	clk := newTestClock()
	opts := clk.options(&Options{
		Sync:                SyncOff,
		L0CompactionTrigger: 100,
		ExpiryCheckInterval: -1,
	})
	db := openTest(t, t.TempDir(), opts)
	defer db.Close()

	at := clk.in(100)
	for i := 0; i < 5; i++ {
		putExpiring(t, db, fmt.Sprintf("sst-%02d", i), "val", at)
	}
	forceFlushMemtable(t, db)
	putExpiring(t, db, "mem-k", "val", at)

	clk.advance(200)
	time.Sleep(80 * time.Millisecond)

	s := db.Stats()
	if s.ExpiryCompactions != 0 {
		t.Fatalf("ExpiryCompactions = %d, want 0 when disabled", s.ExpiryCompactions)
	}
	if s.ExpiredKeysReclaimed != 0 {
		t.Fatalf("ExpiredKeysReclaimed = %d, want 0 when disabled", s.ExpiredKeysReclaimed)
	}
	if s.Levels[0].Files != 1 {
		t.Fatalf("L0 files = %d, want 1 untouched file", s.Levels[0].Files)
	}
	if s.MemtableBytes == 0 {
		t.Fatalf("expected active memtable to remain unrotated when disabled")
	}

	// Lazy expiry on read still hides expired keys.
	mustNotFound(t, db, "sst-00")
	mustNotFound(t, db, "mem-k")
}

func TestConflictsInPlaceL6(t *testing.T) {
	l6 := numLevels - 1
	l5ToL6 := newCompaction(l6-1, []*fileMeta{fakeFile(1, 1, "a", "f")}, []*fileMeta{fakeFile(2, 1, "b", "h")})
	l6Overlap := newExpiryCompaction(l6, l6, []*fileMeta{fakeFile(3, 1, "g", "k")}, nil)
	l6Disjoint := newExpiryCompaction(l6, l6, []*fileMeta{fakeFile(4, 1, "m", "z")}, nil)
	l6Overlap2 := newExpiryCompaction(l6, l6, []*fileMeta{fakeFile(5, 1, "j", "n")}, nil)

	if !conflicts(l5ToL6, l6Overlap) || !conflicts(l6Overlap, l5ToL6) {
		t.Fatalf("expected L5->L6 and overlapping L6->L6 to conflict")
	}
	if conflicts(l5ToL6, l6Disjoint) || conflicts(l6Disjoint, l5ToL6) {
		t.Fatalf("expected L5->L6 and disjoint L6->L6 not to conflict")
	}
	if !conflicts(l6Overlap, l6Overlap2) || !conflicts(l6Overlap2, l6Overlap) {
		t.Fatalf("expected overlapping L6->L6 compactions to conflict")
	}
	if conflicts(l6Overlap, l6Disjoint) || conflicts(l6Disjoint, l6Overlap) {
		t.Fatalf("expected disjoint L6->L6 compactions not to conflict")
	}
}
