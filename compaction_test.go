package taukv

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ziyadin23/TauKV/internal/manifest"
)

// compactOpts returns options with tiny sizes so that flushes and
// compactions across several levels happen quickly.
func compactOpts() *Options {
	return &Options{
		Sync:                SyncOff,
		MemtableSize:        16 << 10,
		BlockSize:           512,
		L0CompactionTrigger: 2,
		L0StopTrigger:       6,
		LevelSizeBase:       32 << 10,
		TargetFileSize:      8 << 10,
	}
}

// waitForCompactions waits until no flush or compaction is pending.
func waitForCompactions(t testing.TB, db *DB) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		db.mu.Lock()
		idle := len(db.frozen) == 0 && !db.needsCompaction()
		bgErr := db.bgErr
		db.mu.Unlock()
		if bgErr != nil {
			t.Fatalf("background error: %v", bgErr)
		}
		if idle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("compactions did not finish")
		}
		time.Sleep(time.Millisecond)
	}
}

// checkLevels verifies the LSM shape invariants: levels >= 1 are sorted and
// non-overlapping, and every file's bounds are ordered.
func checkLevels(t testing.TB, db *DB) {
	t.Helper()
	db.mu.RLock()
	defer db.mu.RUnlock()
	for level, files := range db.current.levels {
		for i, f := range files {
			if bytes.Compare(f.smallestUser(), f.largestUser()) > 0 {
				t.Fatalf("L%d file %d: smallest > largest", level, f.num)
			}
			if level > 0 && i > 0 && bytes.Compare(files[i-1].largestUser(), f.smallestUser()) >= 0 {
				t.Fatalf("L%d files %d and %d overlap", level, files[i-1].num, f.num)
			}
		}
	}
}

type model map[string]string

func (m model) sortedKeys() []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// scanAll returns all key/value pairs in [start, end) as a slice of pairs.
func scanAll(t testing.TB, db *DB, start, end []byte) [][2]string {
	t.Helper()
	it := db.Scan(start, end)
	defer it.Close()
	var out [][2]string
	for it.Next() {
		out = append(out, [2]string{string(it.Key()), string(it.Value())})
	}
	if err := it.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	return out
}

// checkModel compares the database with the model using Get for every
// possible key and a full Scan.
func checkModel(t testing.TB, db *DB, m model, keySpace int) {
	t.Helper()
	for i := 0; i < keySpace; i++ {
		k := fmt.Sprintf("key-%05d", i)
		got, err := db.Get([]byte(k))
		want, ok := m[k]
		switch {
		case !ok && err != ErrNotFound:
			t.Fatalf("%s resurrected: %q %v", k, got, err)
		case ok && err != nil:
			t.Fatalf("%s lost: %v", k, err)
		case ok && string(got) != want:
			t.Fatalf("%s = %q, want %q", k, got, want)
		}
	}
	got := scanAll(t, db, nil, nil)
	keys := m.sortedKeys()
	if len(got) != len(keys) {
		t.Fatalf("scan returned %d keys, model has %d", len(got), len(keys))
	}
	for i, k := range keys {
		if got[i][0] != k || got[i][1] != m[k] {
			t.Fatalf("scan entry %d = %v, want %s=%s", i, got[i], k, m[k])
		}
	}
}

// TestCompactionModel runs random puts, overwrites, expiring writes and
// deletes with compaction running while the clock moves, and checks that no
// key is ever lost or resurrected, including across reopens.
func TestCompactionModel(t *testing.T) {
	for _, workers := range []int{1, 3} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) { testCompactionModel(t, workers) })
	}
}

func testCompactionModel(t *testing.T, workers int) {
	dir := t.TempDir()
	opts := compactOpts()
	opts.MaxConcurrentCompactions = workers
	clock := newTestClock()
	clock.options(opts)
	// Record how many compactions were seen running at once.
	var cur atomic.Pointer[DB]
	var maxRunning atomic.Int64
	opts.testCompactionHook = func(*compaction) {
		d := cur.Load()
		d.mu.RLock()
		n := int64(len(d.running))
		for i, a := range d.running {
			for _, b := range d.running[i+1:] {
				if conflicts(a, b) {
					t.Errorf("conflicting compactions of levels %d and %d run together", a.level, b.level)
				}
			}
		}
		d.mu.RUnlock()
		for old := maxRunning.Load(); n > old && !maxRunning.CompareAndSwap(old, n); old = maxRunning.Load() {
		}
	}
	const keySpace = 2000
	db := openTest(t, dir, opts)
	cur.Store(db)
	m := model{}
	expiry := map[string]time.Time{} // of the keys in m that expire
	check := func() {
		t.Helper()
		for k, at := range expiry {
			if clock.now().After(at) {
				delete(m, k)
				delete(expiry, k)
			}
		}
		checkModel(t, db, m, keySpace)
		for k, at := range expiry {
			checkExpiry(t, db, k, m[k], at)
		}
	}
	r := rand.New(rand.NewPCG(21, 22))
	totalCompactions := int64(0) // counters restart with every Open
	ops := 60000
	if testing.Short() {
		ops = 20000
	}
	for i := 0; i < ops; i++ {
		k := fmt.Sprintf("key-%05d", r.IntN(keySpace))
		if r.IntN(20) == 0 {
			clock.advance(int64(r.IntN(200)))
		}
		switch op := r.IntN(10); {
		case op < 3:
			if err := db.Delete([]byte(k)); err != nil {
				t.Fatal(err)
			}
			delete(m, k)
			delete(expiry, k)
		case op < 6:
			v := fmt.Sprintf("e%d-%s", i, bytes.Repeat([]byte("x"), r.IntN(60)))
			// Lifetimes from already over to longer than the test.
			at := clock.in(int64(r.IntN(1<<r.IntN(24))) - 4)
			putExpiring(t, db, k, v, at)
			m[k], expiry[k] = v, at
		case op < 9:
			v := fmt.Sprintf("v%d-%s", i, bytes.Repeat([]byte("x"), r.IntN(60)))
			if err := db.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			m[k] = v
			delete(expiry, k)
		default:
			var b Batch
			for j := 0; j < 5; j++ {
				bk := fmt.Sprintf("key-%05d", r.IntN(keySpace))
				bv := fmt.Sprintf("b%d-%d", i, j)
				b.Put([]byte(bk), []byte(bv))
				m[bk] = bv
				delete(expiry, bk)
			}
			if err := db.Write(&b); err != nil {
				t.Fatal(err)
			}
		}
		if i%(ops/4) == ops/4-1 {
			check()
			checkLevels(t, db)
			totalCompactions += db.Stats().Compactions
			db.Close()
			db = openTest(t, dir, opts)
			cur.Store(db)
			check()
		}
	}
	waitForCompactions(t, db)
	check()
	checkLevels(t, db)
	st := db.Stats()
	deepest := 0
	for level, ls := range st.Levels {
		if ls.Files > 0 {
			deepest = level
		}
	}
	totalCompactions += st.Compactions
	t.Logf("compactions=%d max running together=%d deepest level=L%d levels=%+v", totalCompactions, maxRunning.Load(), deepest, st.Levels)
	if workers > 1 && maxRunning.Load() < 2 {
		t.Errorf("compactions never overlapped with %d workers", workers)
	}
	if totalCompactions == 0 || deepest < 2 {
		t.Fatalf("expected compactions into L2 or deeper, got %d compactions, deepest L%d", totalCompactions, deepest)
	}
	db.Close()
}

// TestTombstonesDropped deletes everything and checks that compaction
// eventually discards the data and the tombstones.
func TestTombstonesDropped(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	defer db.Close()
	for i := 0; i < 5000; i++ {
		db.Put(fmt.Appendf(nil, "key-%05d", i), bytes.Repeat([]byte("v"), 50))
	}
	waitForCompactions(t, db)
	full := db.Stats()
	for i := 0; i < 5000; i++ {
		db.Delete(fmt.Appendf(nil, "key-%05d", i))
	}
	// Writing unrelated keys keeps pushing data down through the levels.
	for i := 0; i < 5000; i++ {
		db.Put(fmt.Appendf(nil, "other-%05d", i), []byte("x"))
	}
	waitForCompactions(t, db)
	if got := scanAll(t, db, nil, []byte("other")); len(got) != 0 {
		t.Fatalf("deleted keys visible: %d", len(got))
	}
	var before, after int64
	for _, l := range full.Levels {
		before += l.Bytes
	}
	for _, l := range db.Stats().Levels {
		after += l.Bytes
	}
	t.Logf("bytes on disk: %d with data, %d after deleting it", before, after)
	if after >= before {
		t.Fatalf("compaction did not reclaim space: %d >= %d", after, before)
	}
}

func TestScanBounds(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	defer db.Close()
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		db.Put([]byte(k), []byte("v"+k))
	}
	db.Delete([]byte("c"))
	keys := func(start, end string) string {
		var s, e []byte
		if start != "" {
			s = []byte(start)
		}
		if end != "" {
			e = []byte(end)
		}
		var out []byte
		for _, kv := range scanAll(t, db, s, e) {
			out = append(out, kv[0]...)
		}
		return string(out)
	}
	cases := []struct{ start, end, want string }{
		{"", "", "abde"},
		{"b", "", "bde"},
		{"", "d", "ab"},
		{"b", "e", "bd"},
		{"bb", "dd", "d"},
		{"c", "d", ""},
		{"x", "", ""},
		{"e", "a", ""},
	}
	for _, c := range cases {
		if got := keys(c.start, c.end); got != c.want {
			t.Errorf("Scan(%q,%q) = %q, want %q", c.start, c.end, got, c.want)
		}
	}
}

func TestScanSnapshotIsolation(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	defer db.Close()
	for i := 0; i < 100; i++ {
		db.Put(fmt.Appendf(nil, "k%03d", i), []byte("old"))
	}
	it := db.Scan(nil, nil)
	defer it.Close()
	// Writes after Scan, including enough to flush and compact, must not
	// be visible to the iterator.
	for i := 0; i < 100; i++ {
		db.Put(fmt.Appendf(nil, "k%03d", i), []byte("new"))
		db.Delete(fmt.Appendf(nil, "k%03d", i+1))
	}
	for i := 0; i < 3000; i++ {
		db.Put(fmt.Appendf(nil, "z%05d", i), make([]byte, 50))
	}
	waitForCompactions(t, db)
	n := 0
	for it.Next() {
		if string(it.Value()) != "old" || string(it.Key()) != fmt.Sprintf("k%03d", n) {
			t.Fatalf("snapshot broken at %d: %s=%s", n, it.Key(), it.Value())
		}
		n++
	}
	if it.Err() != nil || n != 100 {
		t.Fatalf("saw %d keys, err %v", n, it.Err())
	}
}

func TestScanAfterClose(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	db.Close()
	it := db.Scan(nil, nil)
	if it.Next() || it.Err() != ErrClosed {
		t.Fatalf("want ErrClosed, got %v", it.Err())
	}
	it.Close()
}

// TestConcurrentScansWritesCompaction runs writers, point readers and
// scanners together while compaction runs; the race detector checks the
// locking, and scanners check ordering.
func TestConcurrentScansWritesCompaction(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	defer db.Close()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 99))
			for i := 0; i < 8000; i++ {
				k := fmt.Appendf(nil, "key-%05d", r.IntN(3000))
				if r.IntN(5) == 0 {
					db.Delete(k)
				} else {
					db.Put(k, bytes.Repeat([]byte("v"), r.IntN(80)))
				}
			}
		}()
	}
	for s := 0; s < 3; s++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				it := db.Scan([]byte("key-01000"), []byte("key-02000"))
				var prev []byte
				for it.Next() {
					if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
						t.Errorf("scan out of order: %q then %q", prev, it.Key())
					}
					prev = append(prev[:0], it.Key()...)
				}
				if err := it.Err(); err != nil {
					t.Error(err)
				}
				it.Close()
				db.Get([]byte("key-01500"))
			}
		}()
	}
	// Wait for the writers (the first two goroutines) by polling stats.
	deadline := time.Now().Add(60 * time.Second)
	for db.Stats().LastSeq < 16000 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	waitForCompactions(t, db)
	checkLevels(t, db)
	if db.Stats().Compactions == 0 {
		t.Fatal("expected compactions")
	}
}

// TestCompactionManifestFailureKeepsOutputs fails the manifest write after the
// new manifest is already in place, as a failed directory sync would. The
// manifest then lists the compaction outputs, so they must not be deleted.
func TestCompactionManifestFailureKeepsOutputs(t *testing.T) {
	dir := t.TempDir()
	opts := compactOpts()
	opts.testManifestWriteHook = func(edit *versionEdit) error {
		if len(edit.deleted) > 0 { // only compactions delete files
			return errors.New("injected manifest failure")
		}
		return nil
	}
	db := openTest(t, dir, opts)
	// Two flushes trigger one compaction; stop writing so that no later
	// flush rewrites the manifest.
	want := map[string]string{}
	for i := 0; db.Stats().Flushes < 2; i++ {
		k, v := fmt.Sprintf("key-%05d", i), fmt.Sprintf("val-%d", i)
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		db.mu.RLock()
		bgErr := db.bgErr
		db.mu.RUnlock()
		if bgErr != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("compaction did not fail")
		}
		time.Sleep(time.Millisecond)
	}
	db.Close()

	// Every table the manifest lists must still exist.
	m, err := manifest.Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Files) == 0 {
		t.Fatal("manifest lists no tables")
	}
	for _, f := range m.Files {
		if _, err := os.Stat(tableFileName(dir, f.Num)); err != nil {
			t.Fatalf("table listed in the manifest was deleted: %v", err)
		}
	}

	db = openTest(t, dir, compactOpts())
	defer db.Close()
	for k, v := range want {
		if got := mustGet(t, db, k); got != v {
			t.Fatalf("%s = %q, want %q", k, got, v)
		}
	}
}

// TestSequentialWritesMoveWithoutRewrite checks that L0 files that overlap
// neither each other nor L1 change level without being rewritten.
func TestSequentialWritesMoveWithoutRewrite(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	const n = 6000
	for i := 0; i < n; i++ {
		if err := db.Put([]byte(fmt.Sprintf("key-%06d", i)), bytes.Repeat([]byte("v"), 50)); err != nil {
			t.Fatal(err)
		}
	}
	waitForCompactions(t, db)
	checkLevels(t, db)
	st := db.Stats()
	if st.Compactions == 0 {
		t.Fatal("expected compactions")
	}
	if st.CompactionBytes != 0 {
		t.Fatalf("sequential writes rewrote %d bytes in compaction, want 0", st.CompactionBytes)
	}
	if st.Levels[0].Files >= db.opts.L0CompactionTrigger {
		t.Fatalf("L0 still holds %d files", st.Levels[0].Files)
	}
	for i := 0; i < n; i += 97 {
		if _, err := db.Get([]byte(fmt.Sprintf("key-%06d", i))); err != nil {
			t.Fatalf("key %d: %v", i, err)
		}
	}
}

// TestOverlappingL0IsMerged checks that L0 files overlapping each other are
// merged, not moved down, so newer versions keep shadowing older ones.
func TestOverlappingL0IsMerged(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	m := model{}
	for round := 0; round < 40; round++ {
		for i := 0; i < 300; i++ {
			k := fmt.Sprintf("key-%05d", i)
			v := fmt.Sprintf("r%d-%d", round, i)
			if err := db.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			m[k] = v
		}
	}
	waitForCompactions(t, db)
	checkLevels(t, db)
	checkModel(t, db, m, 300)
	if db.Stats().CompactionBytes == 0 {
		t.Fatal("overlapping files were not rewritten")
	}
}

// TestL1DrainsWhileL0StaysFull plays writers that outpace compaction: L0 is
// back at its trigger or above every time a compaction is chosen. L1 must
// still be compacted, or it grows without bound and every L0 -> L1 compaction
// rewrites all of it.
func TestL1DrainsWhileL0StaysFull(t *testing.T) {
	opts := compactOpts()
	opts.DisableCompaction = true // the test runs one compaction at a time
	db := openTest(t, t.TempDir(), opts)
	defer db.Close()
	m := model{}
	r := rand.New(rand.NewPCG(31, 32))
	const keySpace = 20000
	var largestL1 uint64
	for round := 0; round < 200; round++ {
		for db.Stats().Levels[0].Files < db.opts.L0CompactionTrigger {
			for i := 0; i < 200; i++ {
				k := fmt.Sprintf("key-%05d", r.IntN(keySpace))
				v := fmt.Sprintf("v%d-%d-%s", round, i, pad)
				if err := db.Put([]byte(k), []byte(v)); err != nil {
					t.Fatal(err)
				}
				m[k] = v
			}
			flushAll(t, db)
		}
		db.mu.Lock()
		c := db.startCompaction()
		v := db.current
		v.ref()
		db.mu.Unlock()
		finish(t, db, c, v)
		largestL1 = max(largestL1, uint64(db.Stats().Levels[1].Bytes))
	}
	checkLevels(t, db)
	checkModel(t, db, m, keySpace)
	// An L0 compaction adds to L1 whatever L0 holds, so L1 may exceed its
	// budget for a while, but not by more than a few times.
	if limit := 5 * db.maxBytesForLevel(1); largestL1 > limit {
		t.Fatalf("L1 reached %d bytes, want at most %d", largestL1, limit)
	}
}
