package taukv

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
)

// TestExpiryProfile compares dueAt with the exact answer for entries of many
// sizes and expiry times. It may be late by a small share of the bytes only,
// and never early.
func TestExpiryProfile(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	orders := map[string]func(i, n int) int64{
		"ascending":  func(i, n int) int64 { return int64(1 + i) },
		"descending": func(i, n int) int64 { return int64(n - i) },
		"random":     func(i, n int) int64 { return 1 + r.Int63n(int64(n)) },
		"one time":   func(i, n int) int64 { return 7 },
	}
	for name, at := range orders {
		for _, n := range []int{1, 10, maxExpiryPoints - 1, maxExpiryPoints, 50_000} {
			var p expiryProfile
			bytesAt := map[int64]int64{}
			var total int64
			for i := range n {
				ikey := base.MakeInternalKey(nil, []byte(fmt.Sprintf("k%06d", i)), 1, base.KindSetWithExpiry)
				stored := base.AppendExpiry(nil, at(i, n))
				stored = append(stored, make([]byte, r.Intn(200))...)
				p.add(ikey, stored)
				when, _, _ := base.SplitExpiry(stored)
				bytesAt[when] += int64(len(ikey) + len(stored))
				total += int64(len(ikey) + len(stored))
				// As many bytes again never expire.
				p.add(base.MakeInternalKey(nil, []byte("p"), 1, base.KindSet), make([]byte, len(ikey)+len(stored)-9))
			}
			if p.total != 2*total || p.expiring != total || len(p.points) >= maxExpiryPoints {
				t.Fatalf("%s/%d: total=%d expiring=%d points=%d, want %d, %d", name, n, p.total, p.expiring, len(p.points), 2*total, total)
			}
			expiredBy := func(when int64) (sum int64) {
				for at, b := range bytesAt {
					if at <= when {
						sum += b
					}
				}
				return sum
			}
			for _, share := range []float64{0.01, 0.25, 0.5} {
				due := p.dueAt(share)
				need := share * float64(p.total)
				if got := float64(expiredBy(due)); due == 0 || got < need {
					t.Errorf("%s/%d: %.0f bytes expired at dueAt(%v) = %d, want at least %.0f", name, n, got, share, due, need)
				}
				if before := float64(expiredBy(due - 1)); n > 1000 && name != "one time" && before > need+0.01*float64(p.total) {
					t.Errorf("%s/%d: dueAt(%v) = %d is late: %.0f bytes had expired before, need %.0f", name, n, share, due, before, need)
				}
			}
			if due := p.dueAt(0.51); due != 0 {
				t.Errorf("%s/%d: dueAt(0.51) = %d, but only half ever expires", name, n, due)
			}
		}
	}
	if due := new(expiryProfile).dueAt(0.25); due != 0 {
		t.Errorf("empty profile is due at %d", due)
	}
}

// fillSpread writes n keys of about 120 bytes. Key i expires at expireAt(i).
func fillSpread(t *testing.T, db *DB, n int, expireAt func(i int) time.Time) {
	t.Helper()
	val := bytes.Repeat([]byte("v"), 100)
	var b Batch
	for i := range n {
		// Visit the keys in a scattered order, so that tables overlap.
		k := i * 7919 % n
		b.PutWithExpiry([]byte(fmt.Sprintf("key-%07d", k)), val, expireAt(k))
		if b.Len() == 500 || i == n-1 {
			if err := db.Write(&b); err != nil {
				t.Fatal(err)
			}
			b.Reset()
		}
	}
}

// ticks waits for n more runs of the expiry loop and for what they started.
func ticks(t *testing.T, db *DB, n int) {
	t.Helper()
	time.Sleep(time.Duration(n) * db.opts.ExpiryCheckInterval)
	waitForCompactions(t, db)
}

// TestActiveExpiryCostSpreadTTLs lets keys expire a few at a time. Rewriting a
// table for every key that expires would write the database over and over.
func TestActiveExpiryCostSpreadTTLs(t *testing.T) {
	clk := newTestClock()
	db := openTest(t, t.TempDir(), clk.options(&Options{
		Sync:                SyncOff,
		MemtableSize:        128 << 10,
		LevelSizeBase:       256 << 10,
		TargetFileSize:      64 << 10,
		ExpiryCheckInterval: 5 * time.Millisecond,
	}))
	defer db.Close()

	const n, span = 6000, 100_000 // keys, and milliseconds over which they expire
	start := clk.in(0)
	fillSpread(t, db, n, func(k int) time.Time {
		return start.Add(time.Duration(1+k*7919%span) * time.Millisecond)
	})
	forceFlushMemtable(t, db)
	waitForCompactions(t, db)
	loaded := db.Stats()

	clk.advance(span / 10) // a tenth of every table expires
	ticks(t, db, 10)
	if s := db.Stats(); s.CompactionBytes != loaded.CompactionBytes {
		t.Fatalf("%d bytes rewritten with a tenth expired", s.CompactionBytes-loaded.CompactionBytes)
	}

	for range 9 {
		clk.advance(span / 10)
		ticks(t, db, 4)
	}
	clk.advance(span)
	waitUntil(t, 10*time.Second, "all tables to be deleted", func() bool {
		return totalLevelFiles(db.Stats()) == 0
	})
	s := db.Stats()
	size := totalLevelBytes(loaded)
	if wrote := s.CompactionBytes - loaded.CompactionBytes; wrote > 6*size {
		t.Fatalf("active expiry wrote %d bytes to free %d", wrote, size)
	}
	if s.ExpiredKeysReclaimed == 0 || s.ExpiryCompactions == 0 {
		t.Fatalf("nothing reclaimed: %+v", s)
	}
	if got := scanAll(t, db, nil, nil); len(got) != 0 {
		t.Fatalf("%d keys left", len(got))
	}
}

// TestActiveExpiryCostTrickle writes a few short-lived keys to a database of
// permanent ones. They must cause neither flushes nor compactions.
func TestActiveExpiryCostTrickle(t *testing.T) {
	clk := newTestClock()
	db := openTest(t, t.TempDir(), clk.options(&Options{
		Sync:                SyncOff,
		MemtableSize:        128 << 10,
		ExpiryCheckInterval: 5 * time.Millisecond,
	}))
	defer db.Close()
	fillSpread(t, db, 5000, func(int) time.Time { return time.Time{} })
	forceFlushMemtable(t, db)
	waitForCompactions(t, db)

	before := db.Stats()
	for i := range 50 {
		putExpiring(t, db, fmt.Sprintf("key-%07d-lock", i*97), "owner", clk.in(10))
		clk.advance(100)
		if i%10 == 0 {
			ticks(t, db, 4) // idle long enough to be looked at
		}
	}
	after := db.Stats()
	if after.Flushes != before.Flushes || after.Compactions != before.Compactions {
		t.Fatalf("50 small writes caused %d flushes and %d compactions",
			after.Flushes-before.Flushes, after.Compactions-before.Compactions)
	}

	// A small expired L0 table must not be merged with all of L1 either.
	for db.Stats().Levels[1].Files == 0 {
		compactLevel(t, db, 0)
	}
	if db.Stats().Levels[0].Files != 0 {
		compactLevel(t, db, 0)
	}
	forceFlushMemtable(t, db)
	before = db.Stats()
	ticks(t, db, 10)
	if s := db.Stats(); s.Levels[0].Files != 1 || s.CompactionBytes != before.CompactionBytes {
		t.Fatalf("L0 has %d files after %d bytes of compaction, want the small table left alone",
			s.Levels[0].Files, s.CompactionBytes-before.CompactionBytes)
	}
}

// TestActiveExpiryLeavesBusyMemtable checks that a memtable of expired entries
// is not flushed early while writes go on.
func TestActiveExpiryLeavesBusyMemtable(t *testing.T) {
	clk := newTestClock()
	opts := (&Options{Sync: SyncOff, MemtableSize: 64 << 10, DisableCompaction: true, testNow: clk.now}).withDefaults()
	db := openTest(t, t.TempDir(), &opts)
	defer db.Close()

	var st memtableExpiry
	tick := func() int64 {
		t.Helper()
		if !db.expiryTick(&st) {
			t.Fatal("expiryTick stopped")
		}
		waitUntil(t, 5*time.Second, "flush", func() bool { return db.Stats().FrozenMemtables == 0 })
		return db.Stats().Flushes
	}
	val := string(make([]byte, 1000))
	for i := range 40 { // up to two thirds full
		putExpiring(t, db, fmt.Sprintf("k%03d", i), val, clk.in(10))
		clk.advance(100)
		if n := tick(); n != 0 {
			t.Fatalf("flushed after write %d", i)
		}
	}
	if tick() != 1 { // no write since the last tick
		t.Fatal("idle memtable of expired entries was not flushed")
	}

	// An idle memtable that is mostly live, or nearly empty, stays.
	for i := range 40 {
		at := clk.in(1_000_000)
		if i < 15 {
			at = clk.in(10)
		}
		putExpiring(t, db, fmt.Sprintf("m%03d", i), val, at)
	}
	clk.advance(100)
	for range 3 {
		if tick() != 1 {
			t.Fatal("memtable of mostly live entries was flushed")
		}
	}
}

// TestActiveExpiryRewritesInPlace checks that reclaiming an L1 table leaves
// the overlapping tables of L2 alone.
func TestActiveExpiryRewritesInPlace(t *testing.T) {
	clk := newTestClock()
	db := openTest(t, t.TempDir(), clk.options(&Options{
		Sync:                SyncOff,
		L0CompactionTrigger: 100,
		ExpiryCheckInterval: 5 * time.Millisecond,
	}))
	defer db.Close()
	fillSpread(t, db, 2000, func(int) time.Time { return time.Time{} })
	forceFlushMemtable(t, db)
	compactLevel(t, db, 0)
	compactLevel(t, db, 1)
	fillSpread(t, db, 200, func(k int) time.Time {
		if k%2 == 0 {
			return time.Time{}
		}
		return clk.in(100)
	})
	forceFlushMemtable(t, db)
	compactLevel(t, db, 0)
	l2 := db.current.levels[2]

	clk.advance(101)
	waitUntil(t, 5*time.Second, "expiry compaction", func() bool { return db.Stats().ExpiryCompactions == 1 })
	waitForCompactions(t, db)
	v := db.current
	if len(v.levels[1]) != 1 || len(v.levels[2]) != len(l2) || v.levels[2][0] != l2[0] {
		t.Fatalf("L1 has %d tables and L2 changed from %d to %d", len(v.levels[1]), len(l2), len(v.levels[2]))
	}
	for k := range 200 { // the versions in L2 must stay hidden
		if key := fmt.Sprintf("key-%07d", k); k%2 == 0 {
			mustGet(t, db, key)
		} else {
			mustNotFound(t, db, key)
		}
	}
	checkLevels(t, db)
}

// breakDir makes the creation of files in dir fail until the returned function
// is called.
func breakDir(t *testing.T, dir string) (repair func()) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root can write to read-only directories")
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	repair = func() { os.Chmod(dir, 0o755) }
	t.Cleanup(repair)
	return repair
}

// TestActiveExpirySurvivesFileErrors makes the directory unwritable while
// active expiry needs a new file, at each step that creates one. Once it is
// writable again, writes must work and the space must be freed.
func TestActiveExpirySurvivesFileErrors(t *testing.T) {
	const keys = 30
	fill := func(t *testing.T, db *DB, clk *testClock) {
		for i := range keys {
			putExpiring(t, db, fmt.Sprintf("k%02d", i), string(make([]byte, 1000)), clk.in(100))
		}
	}
	check := func(t *testing.T, db *DB, repair func()) {
		t.Helper()
		time.Sleep(50 * time.Millisecond) // several failing ticks
		if err := db.Put([]byte("during"), []byte("v")); err != nil {
			t.Errorf("Put during the outage: %v", err)
		}
		repair()
		if err := db.Put([]byte("after"), []byte("v")); err != nil {
			t.Errorf("Put after the outage: %v", err)
		}
		waitUntil(t, 5*time.Second, "reclamation after the outage", func() bool {
			return db.Stats().ExpiredKeysReclaimed >= keys
		})
		mustGet(t, db, "during")
		mustGet(t, db, "after")
		mustNotFound(t, db, "k00")
		waitForCompactions(t, db)
		checkNoLeaks(t, db, db.dir)
	}
	options := func(clk *testClock) *Options {
		return clk.options(&Options{
			Sync:                SyncOff,
			MemtableSize:        64 << 10,
			L0CompactionTrigger: 100,
			ExpiryCheckInterval: 5 * time.Millisecond,
		})
	}

	t.Run("new WAL", func(t *testing.T) {
		clk := newTestClock()
		db := openTest(t, t.TempDir(), options(clk))
		defer db.Close()
		fill(t, db, clk)
		repair := breakDir(t, db.dir)
		clk.advance(101)
		time.Sleep(50 * time.Millisecond)
		if err := db.Put([]byte("x"), []byte("v")); err != nil {
			t.Fatalf("Put during the outage: %v", err)
		}
		repair()
		if err := db.Delete([]byte("x")); err != nil {
			t.Fatalf("Delete after the outage: %v", err)
		}
		waitUntil(t, 5*time.Second, "reclamation after the outage", func() bool {
			return db.Stats().ExpiredKeysReclaimed >= keys
		})
	})
	t.Run("flush", func(t *testing.T) {
		clk := newTestClock()
		opts := options(clk)
		dir := t.TempDir()
		broken := make(chan func(), 1)
		first := true
		opts.testFlushHook = func() {
			if first { // the new WAL exists, the table does not
				first = false
				broken <- breakDir(t, dir)
			}
		}
		db := openTest(t, dir, opts)
		defer db.Close()
		fill(t, db, clk)
		clk.advance(101)
		check(t, db, <-broken)
	})
	t.Run("compaction", func(t *testing.T) {
		clk := newTestClock()
		db := openTest(t, t.TempDir(), options(clk))
		defer db.Close()
		fill(t, db, clk)
		if err := db.Put([]byte("live"), []byte("v")); err != nil { // so that there is an output
			t.Fatal(err)
		}
		forceFlushMemtable(t, db)
		repair := breakDir(t, db.dir)
		clk.advance(101)
		check(t, db, repair)
	})
	t.Run("manifest", func(t *testing.T) {
		clk := newTestClock()
		opts := options(clk)
		dir := t.TempDir()
		broken := make(chan func(), 1)
		first := true
		opts.testBeforeInstall = func(*compaction) {
			if first {
				first = false
				broken <- breakDir(t, dir)
			}
		}
		db := openTest(t, dir, opts)
		defer db.Close()
		fill(t, db, clk)
		forceFlushMemtable(t, db)
		clk.advance(101)
		check(t, db, <-broken)
	})
}

// TestFlushFailureStopsWritersWhenFull checks that a lasting failure to flush
// a memtable frozen by active expiry is reported once writers need the space.
func TestFlushFailureStopsWritersWhenFull(t *testing.T) {
	clk := newTestClock()
	opts := clk.options(&Options{
		Sync:                SyncOff,
		MemtableSize:        64 << 10,
		MaxFrozenMemtables:  1,
		ExpiryCheckInterval: 5 * time.Millisecond,
	})
	dir := t.TempDir()
	broken := make(chan func(), 1)
	first := true
	opts.testFlushHook = func() {
		if first {
			first = false
			broken <- breakDir(t, dir)
		}
	}
	db := openTest(t, dir, opts)
	for i := range 30 {
		putExpiring(t, db, fmt.Sprintf("k%02d", i), string(make([]byte, 1000)), clk.in(100))
	}
	clk.advance(101)
	repair := <-broken
	done := make(chan error, 1)
	go func() {
		for {
			if err := db.Put([]byte("w"), make([]byte, 1000)); err != nil {
				done <- err
				return
			}
		}
	}()
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrPermission) {
			t.Errorf("Put = %v, want the flush error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("writer hangs although flushes keep failing")
	}
	repair()
	if err := db.Close(); err == nil {
		t.Error("Close did not report the background error")
	}
}

// TestActiveExpirySkipsUnreadableTable damages one of several reopened tables.
// It must not keep active expiry from the others, nor stop the database.
func TestActiveExpirySkipsUnreadableTable(t *testing.T) {
	clk := newTestClock()
	dir := t.TempDir()
	db := openTest(t, dir, clk.options(&Options{Sync: SyncOff, DisableCompaction: true}))
	for i := range 3 {
		putExpiring(t, db, fmt.Sprintf("k%d", i), string(make([]byte, 500)), clk.in(100))
		forceFlushMemtable(t, db)
		compactLevel(t, db, 0) // moves the table of this key to L1
	}
	if n := db.Stats().Levels[1].Files; n != 3 {
		t.Fatalf("%d tables in L1, want 3", n)
	}
	victim := db.current.levels[1][0].path
	db.Close()
	data, err := os.ReadFile(victim)
	if err != nil {
		t.Fatal(err)
	}
	data[10] ^= 0xff // inside the data block
	if err := os.WriteFile(victim, data, 0o644); err != nil {
		t.Fatal(err)
	}

	clk.advance(101)
	db = openTest(t, dir, clk.options(&Options{Sync: SyncOff, ExpiryCheckInterval: 5 * time.Millisecond}))
	defer db.Close()
	waitUntil(t, 5*time.Second, "the readable tables to be reclaimed", func() bool {
		return db.Stats().ExpiredKeysReclaimed == 2
	})
	if err := db.Put([]byte("x"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := db.Get([]byte("k0")); !errors.Is(err, ErrCorruption) {
		t.Fatalf("Get from the damaged table = %v, want ErrCorruption", err)
	}
}

// TestExpiryCompactionOfCorruptTable damages a table after it was inspected,
// so that the compaction is what fails.
func TestExpiryCompactionOfCorruptTable(t *testing.T) {
	clk := newTestClock()
	db := openTest(t, t.TempDir(), clk.options(&Options{
		Sync:                SyncOff,
		BlockCacheSize:      -1,
		L0CompactionTrigger: 100,
		ExpiryCheckInterval: 5 * time.Millisecond,
	}))
	defer db.Close()
	putExpiring(t, db, "k", string(make([]byte, 500)), clk.in(100))
	forceFlushMemtable(t, db)
	f, err := os.OpenFile(db.current.levels[0][0].path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff, 0xff}, 10); err != nil {
		t.Fatal(err)
	}
	f.Close()
	clk.advance(101)
	waitUntil(t, 5*time.Second, "the table to be given up", func() bool {
		return db.current.levels[0][0].expiryDueAt.Load() == 0
	})
	if err := db.Put([]byte("x"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
}
