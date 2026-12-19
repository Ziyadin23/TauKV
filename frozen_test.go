package taukv

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// blockFlushes returns options that hold every flush until release is
// called. The first call of the hook signals started.
func blockFlushes(max int) (opts *Options, started <-chan struct{}, release func()) {
	gate := make(chan struct{})
	st := make(chan struct{})
	var once, relOnce sync.Once
	opts = &Options{
		Sync:               SyncOff,
		MemtableSize:       4 << 10,
		BlockSize:          512,
		DisableCompaction:  true,
		MaxFrozenMemtables: max,
		testFlushHook: func() {
			once.Do(func() { close(st) })
			<-gate
		},
	}
	return opts, st, func() { relOnce.Do(func() { close(gate) }) }
}

// rotate writes filler keys until the active memtable has been frozen.
func rotate(t *testing.T, db *DB, tag string) {
	t.Helper()
	before := db.Stats().FrozenMemtables + int(db.Stats().Flushes)
	for i := 0; db.Stats().FrozenMemtables+int(db.Stats().Flushes) == before; i++ {
		if err := db.Put(fmt.Appendf(nil, "fill-%s-%05d", tag, i), make([]byte, 100)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWritersContinueWhileFlushesBlocked(t *testing.T) {
	opts, started, release := blockFlushes(3)
	db := openTest(t, t.TempDir(), opts)
	defer db.Close()
	defer release()

	done := make(chan int)
	go func() {
		n := 0
		for ; ; n++ {
			if err := db.Put(fmt.Appendf(nil, "k-%06d", n), make([]byte, 100)); err != nil {
				break
			}
			if db.Stats().WriteStalls > 0 {
				break
			}
		}
		done <- n
	}()
	// The writer must stall only once 3 memtables are frozen.
	deadline := time.After(10 * time.Second)
	for db.Stats().WriteStalls == 0 {
		select {
		case <-deadline:
			t.Fatal("writer never stalled with flushes blocked")
		case <-time.After(time.Millisecond):
		}
	}
	<-started
	st := db.Stats()
	if st.FrozenMemtables != 3 {
		t.Fatalf("expected 3 frozen memtables when stalled, got %d", st.FrozenMemtables)
	}
	if st.Flushes != 0 {
		t.Fatalf("flushes ran while blocked: %d", st.Flushes)
	}
	// Stalled writers proceed once flushes resume.
	release()
	n := <-done
	waitIdle(t, db)
	for i := 0; i < n; i++ {
		mustGet(t, db, fmt.Sprintf("k-%06d", i))
	}
}

func TestReadsSeeEveryFrozenMemtable(t *testing.T) {
	opts, _, release := blockFlushes(4)
	db := openTest(t, t.TempDir(), opts)
	defer db.Close()
	defer release()

	// Successive memtables overwrite and delete the same keys.
	db.Put([]byte("a"), []byte("a0"))
	db.Put([]byte("b"), []byte("b0"))
	db.Put([]byte("c"), []byte("c0"))
	db.Put([]byte("only0"), []byte("x"))
	rotate(t, db, "0")
	db.Put([]byte("a"), []byte("a1"))
	db.Delete([]byte("b"))
	db.Put([]byte("only1"), []byte("y"))
	rotate(t, db, "1")
	db.Put([]byte("a"), []byte("a2"))
	db.Put([]byte("b"), []byte("b2"))
	db.Delete([]byte("c"))
	rotate(t, db, "2")
	db.Delete([]byte("a"))
	db.Put([]byte("c"), []byte("c3")) // in the active memtable
	if got := db.Stats().FrozenMemtables; got != 3 {
		t.Fatalf("want 3 frozen memtables, got %d", got)
	}

	mustNotFound(t, db, "a")
	if got := mustGet(t, db, "b"); got != "b2" {
		t.Fatalf("b = %q", got)
	}
	if got := mustGet(t, db, "c"); got != "c3" {
		t.Fatalf("c = %q", got)
	}
	if got := mustGet(t, db, "only0"); got != "x" {
		t.Fatalf("only0 = %q", got)
	}
	if got := mustGet(t, db, "only1"); got != "y" {
		t.Fatalf("only1 = %q", got)
	}

	var got []string
	for _, kv := range scanAll(t, db, []byte("a"), []byte("d")) {
		got = append(got, kv[0]+"="+kv[1])
	}
	if fmt.Sprint(got) != "[b=b2 c=c3]" {
		t.Fatalf("scan = %v", got)
	}
}

// A scan opened before more rotations and flushes keeps its snapshot.
func TestScanSnapshotAcrossFrozenFlush(t *testing.T) {
	opts, _, release := blockFlushes(3)
	db := openTest(t, t.TempDir(), opts)
	defer db.Close()
	defer release()
	db.Put([]byte("a"), []byte("1"))
	rotate(t, db, "0")
	db.Put([]byte("a"), []byte("2"))
	it := db.Scan(nil, []byte("b"))
	db.Put([]byte("a"), []byte("3"))
	release()
	waitIdle(t, db)
	if !it.Next() || string(it.Value()) != "2" {
		t.Fatalf("snapshot value = %q", it.Value())
	}
	if it.Next() {
		t.Fatal("extra key")
	}
	it.Close()
}

// With several frozen memtables unflushed, a copy of the directory (what a
// crash leaves behind) recovers every write and no deleted key reappears.
func TestRecoverWithManyFrozenMemtables(t *testing.T) {
	opts, started, release := blockFlushes(4)
	dir := t.TempDir()
	db := openTest(t, dir, opts)
	defer db.Close()
	defer release()

	want := map[string]string{}
	put := func(k, v string) {
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	del := func(k string) {
		if err := db.Delete([]byte(k)); err != nil {
			t.Fatal(err)
		}
		delete(want, k)
	}
	for round := 0; round < 4; round++ {
		for i := 0; i < 20; i++ {
			put(fmt.Sprintf("k%02d", i), fmt.Sprintf("v%d-%d", round, i))
		}
		for i := round; i < 20; i += 4 {
			del(fmt.Sprintf("k%02d", i))
		}
		if round < 3 {
			rotate(t, db, fmt.Sprint(round))
		}
	}
	<-started
	if got := db.Stats().FrozenMemtables; got != 3 {
		t.Fatalf("want 3 frozen memtables, got %d", got)
	}
	if got := db.Stats().Flushes; got != 0 {
		t.Fatalf("flushed %d times", got)
	}
	crashed := copyDir(t, dir)

	re := openTest(t, crashed, smallOpts())
	defer re.Close()
	for k, v := range want {
		if got := mustGet(t, re, k); got != v {
			t.Fatalf("%s = %q, want %q", k, got, v)
		}
	}
	for _, kv := range scanAll(t, re, []byte("k"), []byte("l")) {
		if _, ok := want[kv[0]]; !ok {
			t.Fatalf("deleted key %s resurrected", kv[0])
		}
	}
}

// The manifest's log number after each flush is the WAL of the oldest
// memtable that is still unflushed.
func TestFlushLogNumber(t *testing.T) {
	var open atomic.Pointer[DB]
	var mu sync.Mutex
	var logs []uint64
	opts, _, release := blockFlushes(3)
	opts.testManifestWriteHook = func(edit *versionEdit) error {
		if db := open.Load(); db != nil && edit.logNumber != 0 {
			db.mu.RLock()
			// Called with the pre-install state: frozen[0] is being flushed.
			want := db.memLogNum
			if len(db.frozen) > 1 {
				want = db.frozen[1].logNum
			}
			db.mu.RUnlock()
			if edit.logNumber != want {
				mu.Lock()
				logs = append(logs, edit.logNumber)
				mu.Unlock()
			}
		}
		return nil
	}
	db := openTest(t, t.TempDir(), opts)
	open.Store(db)
	defer db.Close()
	for i := 0; i < 3; i++ {
		db.Put([]byte("k"), []byte{byte(i)})
		rotate(t, db, fmt.Sprint(i))
	}
	release()
	waitIdle(t, db)
	mu.Lock()
	defer mu.Unlock()
	if len(logs) != 0 {
		t.Fatalf("unexpected log numbers %v", logs)
	}
}
