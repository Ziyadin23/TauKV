package taukv

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/manifest"
)

// fakeFile returns a table-less fileMeta covering user keys [lo, hi].
var pad = string(bytes.Repeat([]byte("p"), 80))

func fakeFile(num uint64, size uint64, lo, hi string) *fileMeta {
	return &fileMeta{
		num:      num,
		size:     size,
		smallest: base.MakeInternalKey(nil, []byte(lo), 1, base.KindSet),
		largest:  base.MakeInternalKey(nil, []byte(hi), 1, base.KindSet),
	}
}

func spanOf(c *compaction, i int) string {
	return fmt.Sprintf("%s-%s", c.span[i].lo, c.span[i].hi)
}

func TestConflicts(t *testing.T) {
	mk := func(level int, in0, in1 [2]string) *compaction {
		var f1, f2 []*fileMeta
		f1 = append(f1, fakeFile(1, 1, in0[0], in0[1]))
		if in1[0] != "" {
			f2 = append(f2, fakeFile(2, 1, in1[0], in1[1]))
		}
		return newCompaction(level, f1, f2)
	}
	cases := []struct {
		name string
		a, b *compaction
		want bool
	}{
		{"two L0", mk(0, [2]string{"a", "b"}, [2]string{}), mk(0, [2]string{"x", "y"}, [2]string{}), true},
		{"same pair, disjoint", mk(1, [2]string{"a", "c"}, [2]string{"a", "d"}), mk(1, [2]string{"e", "f"}, [2]string{"e", "g"}), false},
		{"same pair, overlap in output level", mk(1, [2]string{"a", "c"}, [2]string{"a", "m"}), mk(1, [2]string{"h", "i"}, [2]string{"h", "j"}), true},
		{"output level is input level, overlap", mk(1, [2]string{"a", "c"}, [2]string{"b", "f"}), mk(2, [2]string{"e", "g"}, [2]string{"e", "h"}), true},
		{"output level is input level, disjoint", mk(1, [2]string{"a", "c"}, [2]string{"a", "d"}), mk(2, [2]string{"e", "g"}, [2]string{"e", "h"}), false},
		{"no common level", mk(0, [2]string{"a", "z"}, [2]string{"a", "z"}), mk(2, [2]string{"a", "z"}, [2]string{"a", "z"}), false},
		{"touching bounds overlap", mk(3, [2]string{"a", "c"}, [2]string{}), mk(3, [2]string{"c", "d"}, [2]string{}), true},
	}
	for _, tc := range cases {
		if got := conflicts(tc.a, tc.b); got != tc.want {
			t.Errorf("%s: conflicts = %v, want %v", tc.name, got, tc.want)
		}
		if got := conflicts(tc.b, tc.a); got != tc.want {
			t.Errorf("%s (swapped): conflicts = %v, want %v", tc.name, got, tc.want)
		}
	}
	c := mk(1, [2]string{"b", "c"}, [2]string{"a", "d"})
	if spanOf(c, 0) != "b-c" || spanOf(c, 1) != "a-d" {
		t.Errorf("spans = %s, %s", spanOf(c, 0), spanOf(c, 1))
	}
}

// pickerDB returns a DB with just enough state to run pickCompaction.
func pickerDB(levels [numLevels][]*fileMeta) *DB {
	db := &DB{opts: (&Options{L0CompactionTrigger: 2, LevelSizeBase: 100}).withDefaults()}
	db.current = newVersion(levels)
	return db
}

func TestPickSkipsConflicts(t *testing.T) {
	var levels [numLevels][]*fileMeta
	levels[0] = []*fileMeta{fakeFile(1, 10, "a", "z"), fakeFile(2, 10, "a", "z"), fakeFile(9, 10, "a", "z"), fakeFile(10, 10, "a", "z")}
	levels[1] = []*fileMeta{fakeFile(3, 60, "a", "f"), fakeFile(4, 60, "g", "m"), fakeFile(5, 60, "n", "s")}
	levels[2] = []*fileMeta{fakeFile(6, 500, "a", "c"), fakeFile(7, 500, "g", "k"), fakeFile(8, 500, "o", "q")}
	db := pickerDB(levels)

	// Nothing running: L0 has the highest score (2, against 1.8 and 1.5)
	// and takes every L0 file and L1 file.
	c := db.pickCompaction(db.current)
	if c == nil || c.level != 0 || len(c.inputs[0]) != 4 || len(c.inputs[1]) != 3 {
		t.Fatalf("first pick = %+v", c)
	}
	db.running = []*compaction{c}
	for _, f := range c.inputs[0] {
		f.compacting = true
	}
	for _, f := range c.inputs[1] {
		f.compacting = true
	}
	// While it runs, an L1 -> L2 compaction would conflict with it at L1,
	// but L2 -> L3 touches neither level and may start.
	got := db.pickCompaction(db.current)
	if got == nil || got.level != 2 {
		t.Fatalf("pick during L0 compaction = %+v, want a level 2 compaction", got)
	}
	// With an L2 -> L3 compaction on the same files running instead, L2 is
	// blocked and so are the L1 files that overlap it; L0 is not.
	for _, f := range append(c.inputs[0], c.inputs[1]...) {
		f.compacting = false
	}
	db.running = []*compaction{newCompaction(2, levels[2], nil)}
	for _, f := range levels[2] {
		f.compacting = true
	}
	got = db.pickCompaction(db.current)
	if got == nil || got.level != 0 {
		t.Fatalf("pick with deep compaction running = %+v, want the L0 compaction", got)
	}
}

func TestPickReservesBlockedL0(t *testing.T) {
	var levels [numLevels][]*fileMeta
	// L0 scores 3, L1 1.2: L0 ranks first.
	for i := uint64(1); i <= 6; i++ {
		levels[0] = append(levels[0], fakeFile(i, 10, "a", "z"))
	}
	levels[1] = []*fileMeta{fakeFile(7, 60, "a", "f"), fakeFile(8, 60, "g", "m")}
	levels[2] = []*fileMeta{fakeFile(9, 100, "a", "c")}
	db := pickerDB(levels)
	// An L1 -> L2 compaction on file 7 is running (blocks L0 -> L1), and a
	// second L1 file is over budget: it must not start while L0 waits.
	run := newCompaction(1, []*fileMeta{levels[1][0]}, []*fileMeta{levels[2][0]})
	db.running = []*compaction{run}
	levels[1][0].compacting = true
	levels[2][0].compacting = true
	if got := db.pickCompaction(db.current); got != nil {
		t.Fatalf("started level %d compaction that would starve L0", got.level)
	}
	// Without the L0 backlog the second L1 file is picked.
	db.current = newVersion([numLevels][]*fileMeta{nil, levels[1], levels[2]})
	got := db.pickCompaction(db.current)
	if got == nil || got.level != 1 || got.inputs[0][0].num != 8 {
		t.Fatalf("pick = %+v, want L1 file 8", got)
	}
}

// TestPickRanksL0ByScore checks that L0 does not take precedence over a
// level that is further over its budget. If it did, sustained writes would
// keep L0 at its trigger, L1 would never drain and every L0 -> L1 compaction
// would rewrite an ever larger L1.
func TestPickRanksL0ByScore(t *testing.T) {
	l0 := func(n int) []*fileMeta {
		var files []*fileMeta
		for i := 1; i <= n; i++ {
			files = append(files, fakeFile(uint64(i), 10, "a", "z"))
		}
		return files
	}
	var levels [numLevels][]*fileMeta
	levels[1] = []*fileMeta{fakeFile(100, 150, "a", "f"), fakeFile(101, 150, "g", "m")} // score 3
	for _, tc := range []struct {
		files, want int
	}{
		{2, 1},  // score 1
		{5, 1},  // score 2.5
		{6, 1},  // score 3: the deeper level wins a tie
		{7, 0},  // score 3.5
		{12, 0}, // score 6
	} {
		levels[0] = l0(tc.files)
		db := pickerDB(levels)
		c := db.pickCompaction(db.current)
		if c == nil || c.level != tc.want {
			t.Errorf("%d L0 files: pick = %+v, want level %d", tc.files, c, tc.want)
		}
	}
}

func TestPickRoundRobinAndTies(t *testing.T) {
	var levels [numLevels][]*fileMeta
	levels[1] = []*fileMeta{fakeFile(1, 60, "a", "b"), fakeFile(2, 60, "c", "d"), fakeFile(3, 60, "e", "f")}
	db := pickerDB(levels)
	db.compactPointer[1] = []byte("b")
	if c := db.pickCompaction(db.current); c == nil || c.inputs[0][0].num != 2 {
		t.Fatalf("pick after pointer = %+v", c)
	}
	db.compactPointer[1] = []byte("f")
	if c := db.pickCompaction(db.current); c == nil || c.inputs[0][0].num != 1 {
		t.Fatalf("pick after the last file = %+v", c)
	}
	// Equal scores: the deeper level wins.
	levels[1] = []*fileMeta{fakeFile(1, 100, "a", "b")}
	levels[2] = []*fileMeta{fakeFile(2, 1000, "a", "b")}
	db = pickerDB(levels)
	if c := db.pickCompaction(db.current); c == nil || c.level != 2 {
		t.Fatalf("tie pick = %+v, want level 2", c)
	}
}

// settle runs compactions of levels 0 and 1 one at a time until none is
// left, using the picker directly (the DB is opened with DisableCompaction).
// It stops at the first compaction of level 2 or deeper, leaving it pending.
func settle(t *testing.T, db *DB) {
	t.Helper()
	for {
		db.mu.Lock()
		c := db.startCompaction()
		if c != nil && c.level >= 2 {
			db.finishCompaction(c)
			c = nil
		}
		v := db.current
		if c != nil {
			v.ref()
		}
		db.mu.Unlock()
		if c == nil {
			return
		}
		err := db.runCompaction(c, v)
		v.unref()
		db.mu.Lock()
		db.finishCompaction(c)
		db.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}
}

func flushAll(t *testing.T, db *DB) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		db.mu.RLock()
		n := len(db.frozen)
		db.mu.RUnlock()
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("flush did not finish")
		}
		time.Sleep(time.Millisecond)
	}
}

// checkNoLeaks closes the database and verifies that the table files in the
// directory are exactly those the manifest lists, and that every one of
// them can be opened.
func checkNoLeaks(t *testing.T, db *DB, dir string) {
	t.Helper()
	db.mu.RLock()
	for level, files := range db.current.levels {
		for _, f := range files {
			if n := f.refs.Load(); n != 1 {
				t.Errorf("L%d file %d has %d references, want 1", level, f.num, n)
			}
			if f.compacting {
				t.Errorf("file %d still marked as compacting", f.num)
			}
		}
	}
	if len(db.running) != 0 {
		t.Errorf("%d compactions still registered", len(db.running))
	}
	db.mu.RUnlock()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	m, err := manifest.Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	live := map[uint64]bool{}
	for _, f := range m.Files {
		live[f.Num] = true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	onDisk := map[uint64]bool{}
	for _, e := range entries {
		if typ, num := parseFileName(e.Name()); typ == fileTypeTable {
			onDisk[num] = true
		}
	}
	for num := range live {
		if !onDisk[num] {
			t.Errorf("table %d is in the manifest but missing", num)
		}
	}
	for num := range onDisk {
		if !live[num] {
			t.Errorf("table %d leaked: on disk but not in the manifest", num)
		}
	}
}

// twoJobs opens a database with compactions disabled and sets it up so that
// two compactions can run together: a pending one of level 2 or deeper on
// "a" keys and an L0 -> L1 one on "z" keys. Both are registered as running.
// The returned version is referenced once for each of them.
func twoJobs(t *testing.T) (db *DB, dir string, m model, c1, c2 *compaction, v *version) {
	dir = t.TempDir()
	opts := compactOpts()
	opts.LevelSizeBase = 8 << 10
	opts.DisableCompaction = true // the test drives compactions itself
	opts.L0StopTrigger = 1000
	opts.MaxConcurrentCompactions = 2
	db = openTest(t, dir, opts)
	m = model{}
	put := func(k string, i int) {
		v := fmt.Sprintf("v%d-%s", i, pad)
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		m[k] = v
	}
	// Enough "a" keys that settling levels 0 and 1 pushes data into L2
	// beyond its budget, leaving an L2 -> L3 compaction pending.
	r := rand.New(rand.NewPCG(5, 6))
	for i := 0; i < 30000; i++ {
		put(fmt.Sprintf("a-%05d", r.IntN(6000)), i)
	}
	flushAll(t, db)
	settle(t, db)
	// Overlapping "z" files in L0 for an independent L0 -> L1, enough of
	// them that L0 ranks among the two highest scores.
	for round := 0; round < 12; round++ {
		for i := 0; i < 400; i++ {
			put(fmt.Sprintf("z-%05d", r.IntN(400)), 100000+round*1000+i)
		}
	}
	flushAll(t, db)

	db.mu.Lock()
	c1 = db.startCompaction()
	c2 = db.startCompaction()
	v = db.current
	v.ref()
	v.ref()
	db.mu.Unlock()
	if c1 == nil || c2 == nil {
		t.Fatalf("expected two compactions, got %v and %v", c1, c2)
	}
	if c2.level == 0 {
		c1, c2 = c2, c1 // the picker takes the highest score first
	}
	if c1.level != 0 || c2.level < 2 {
		t.Fatalf("compactions are at levels %d and %d, want 0 and >= 2", c1.level, c2.level)
	}
	return db, dir, m, c1, c2, v
}

// finish runs c against v, unregisters it and reports failures.
func finish(t *testing.T, db *DB, c *compaction, v *version) {
	err := db.runCompaction(c, v)
	v.unref()
	db.mu.Lock()
	db.finishCompaction(c)
	db.mu.Unlock()
	if err != nil {
		t.Error(err)
	}
}

// TestConcurrentInstallsKeepBothResults runs two compactions that conflict
// with nothing and install at the same moment. Each install must be applied
// to the version the other produced, not to the one it started from.
func TestConcurrentInstallsKeepBothResults(t *testing.T) {
	db, dir, m, c1, c2, v := twoJobs(t)
	var arrive sync.WaitGroup
	arrive.Add(2)
	db.opts.testBeforeInstall = func(*compaction) {
		arrive.Done()
		arrive.Wait() // both have merged; install together
	}
	var wg sync.WaitGroup
	for _, c := range []*compaction{c1, c2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			finish(t, db, c, v)
		}()
	}
	wg.Wait()
	checkLevels(t, db)
	checkModel(t, db, m, 0)
	checkNoLeaks(t, db, dir)

	db = openTest(t, dir, compactOpts())
	defer db.Close()
	checkModel(t, db, m, 0)
}

// TestL0CompactionInstallsWhileDeeperIsHeld holds a deep compaction in
// progress, just before its install, and checks that an L0 compaction runs
// and installs meanwhile.
func TestL0CompactionInstallsWhileDeeperIsHeld(t *testing.T) {
	db, dir, m, c1, c2, v := twoJobs(t)
	reached := make(chan struct{})
	release := make(chan struct{})
	db.opts.testBeforeInstall = func(c *compaction) {
		if c == c2 {
			close(reached)
			<-release
		}
	}
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		finish(t, db, c2, v)
	}()
	<-reached
	before := db.Stats().Compactions
	finish(t, db, c1, v)
	if got := db.Stats().Compactions; got != before+1 {
		t.Errorf("L0 compaction did not install while the deep one was held (%d -> %d)", before, got)
	}
	db.mu.RLock()
	l0 := len(db.current.levels[0])
	held := len(db.running) == 1 && db.running[0] == c2
	db.mu.RUnlock()
	if l0 != 0 || !held {
		t.Errorf("after the L0 compaction: %d L0 files, held compaction registered = %v", l0, held)
	}
	checkModel(t, db, m, 0)
	close(release)
	<-done2
	checkLevels(t, db)
	checkModel(t, db, m, 0)
	checkNoLeaks(t, db, dir)
}

// TestTombstoneAcrossConcurrentCompactions checks that a tombstone survives a
// compaction while an older version of the key sits deeper, including when a
// compaction that moves that version is held in progress.
func TestTombstoneAcrossConcurrentCompactions(t *testing.T) {
	opts := compactOpts()
	opts.MaxConcurrentCompactions = 3
	dir := t.TempDir()
	db := openTest(t, dir, opts)
	val := bytes.Repeat([]byte("v"), 100)
	for i := 0; i < 4000; i++ {
		db.Put(fmt.Appendf(nil, "key-%05d", i), val)
	}
	waitForCompactions(t, db)
	for i := 0; i < 4000; i += 2 {
		db.Delete(fmt.Appendf(nil, "key-%05d", i))
	}
	// Push the tombstones down while more data keeps the deeper levels busy.
	for round := 0; round < 3; round++ {
		for i := 4000; i < 8000; i++ {
			db.Put(fmt.Appendf(nil, "key-%05d", i), val)
		}
	}
	waitForCompactions(t, db)
	for i := 0; i < 4000; i++ {
		_, err := db.Get(fmt.Appendf(nil, "key-%05d", i))
		if i%2 == 0 && err != ErrNotFound {
			t.Fatalf("deleted key %d resurrected: %v", i, err)
		}
		if i%2 == 1 && err != nil {
			t.Fatalf("key %d lost: %v", i, err)
		}
	}
	checkNoLeaks(t, db, dir)
}
