package taukv

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// smallOpts returns options that force frequent flushes.
func smallOpts() *Options {
	return &Options{Sync: SyncOff, MemtableSize: 8 << 10, BlockSize: 512, DisableCompaction: true}
}

func tableFiles(t testing.TB, dir string) []string {
	m, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
	return m
}

// waitIdle waits until no flush is pending.
func waitIdle(t testing.TB, db *DB) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for db.Stats().FlushPending {
		if time.Now().After(deadline) {
			t.Fatal("flush did not finish")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFlushToSSTables(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, smallOpts())
	const n = 3000
	for i := 0; i < n; i++ {
		if err := db.Put(fmt.Appendf(nil, "key-%05d", i), fmt.Appendf(nil, "value-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	waitIdle(t, db)
	st := db.Stats()
	if st.Flushes < 3 || st.Levels[0].Files < 3 {
		t.Fatalf("expected several flushes, got %d flushes, %d L0 files", st.Flushes, st.Levels[0].Files)
	}
	if len(logFiles(t, dir)) != 1 {
		t.Fatalf("flushed WALs must be deleted, have %v", logFiles(t, dir))
	}
	for i := 0; i < n; i++ {
		if got := mustGet(t, db, fmt.Sprintf("key-%05d", i)); got != fmt.Sprintf("value-%d", i) {
			t.Fatalf("key-%05d = %q", i, got)
		}
	}
	db.Close()

	// After reopening, everything is served from SSTables.
	db = openTest(t, dir, smallOpts())
	defer db.Close()
	if db.Stats().MemtableBytes != 0 {
		t.Fatal("memtable must be empty after recovery flush")
	}
	for i := 0; i < n; i += 17 {
		if got := mustGet(t, db, fmt.Sprintf("key-%05d", i)); got != fmt.Sprintf("value-%d", i) {
			t.Fatalf("after reopen key-%05d = %q", i, got)
		}
	}
	if len(tableFiles(t, dir)) != db.Stats().Levels[0].Files {
		t.Fatal("table files on disk do not match the manifest")
	}
}

func TestTombstonesHideOlderTables(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, smallOpts())
	defer db.Close()
	fill := func(prefix string) {
		for i := 0; i < 400; i++ {
			db.Put(fmt.Appendf(nil, "%s-%03d", prefix, i), make([]byte, 50))
		}
	}
	db.Put([]byte("victim"), []byte("old"))
	fill("a") // push "victim" into an SSTable
	waitIdle(t, db)
	db.Delete([]byte("victim"))
	mustNotFound(t, db, "victim") // tombstone in the memtable
	fill("b")                     // push the tombstone into a newer SSTable
	waitIdle(t, db)
	mustNotFound(t, db, "victim")
	db.Put([]byte("victim"), []byte("new"))
	fill("c")
	waitIdle(t, db)
	if got := mustGet(t, db, "victim"); got != "new" {
		t.Fatalf("victim = %q", got)
	}
}

func TestBloomFilterSkipsTables(t *testing.T) {
	for _, bits := range []int{10, -1} {
		t.Run(fmt.Sprint("bits=", bits), func(t *testing.T) {
			opts := smallOpts()
			opts.BloomBitsPerKey = bits
			opts.BlockCacheSize = -1 // count every block read
			db := openTest(t, t.TempDir(), opts)
			defer db.Close()
			for i := 0; i < 2000; i++ {
				db.Put(fmt.Appendf(nil, "key-%05d", 2*i), make([]byte, 20))
			}
			waitIdle(t, db)
			before := db.Stats()
			for i := 0; i < 1000; i++ {
				mustNotFound(t, db, fmt.Sprintf("key-%05d", 2*i+1))
			}
			after := db.Stats()
			reads := after.BlockReads - before.BlockReads
			t.Logf("block reads for 1000 missing keys: %d (bloom negatives %d)", reads, after.BloomNegatives-before.BloomNegatives)
			if bits > 0 && reads > 100 {
				t.Fatalf("Bloom filters should avoid most reads, got %d", reads)
			}
			if bits < 0 && reads < 900 { // keys between file ranges need no read
				t.Fatalf("without filters nearly every lookup reads a block, got %d", reads)
			}
		})
	}
}

func TestBlockCache(t *testing.T) {
	db := openTest(t, t.TempDir(), smallOpts())
	defer db.Close()
	for i := 0; i < 2000; i++ {
		db.Put(fmt.Appendf(nil, "key-%05d", i), make([]byte, 20))
	}
	waitIdle(t, db)
	for round := 0; round < 3; round++ {
		for i := 0; i < 100; i++ {
			mustGet(t, db, fmt.Sprintf("key-%05d", i))
		}
	}
	if st := db.Stats(); st.CacheHits == 0 {
		t.Fatalf("expected cache hits, stats %+v", st)
	}
}

// TestModelWithFlushes runs random operations against a map model while
// memtables are flushed, checking reads during the run and after reopen.
func TestModelWithFlushes(t *testing.T) {
	dir := t.TempDir()
	opts := smallOpts()
	db := openTest(t, dir, opts)
	model := map[string]string{}
	r := rand.New(rand.NewPCG(11, 12))
	check := func(db *DB) {
		t.Helper()
		for i := 0; i < 300; i++ {
			k := fmt.Sprintf("k%03d", i)
			want, ok := model[k]
			got, err := db.Get([]byte(k))
			if !ok {
				if err != ErrNotFound {
					t.Fatalf("%s: got %q %v, want not found", k, got, err)
				}
			} else if err != nil || string(got) != want {
				t.Fatalf("%s: got %q %v, want %q", k, got, err, want)
			}
		}
	}
	for i := 0; i < 20000; i++ {
		k := fmt.Sprintf("k%03d", r.IntN(300))
		if r.IntN(4) == 0 {
			db.Delete([]byte(k))
			delete(model, k)
		} else {
			v := fmt.Sprintf("v%d-%s", i, make([]byte, r.IntN(40)))
			db.Put([]byte(k), []byte(v))
			model[k] = v
		}
		if i%5000 == 0 {
			check(db)
		}
	}
	check(db)
	db.Close()
	db = openTest(t, dir, opts)
	defer db.Close()
	check(db)
}

// TestReadsDuringFlush hammers Get while writers force rotations, so reads
// hit the active memtable, the frozen memtable and SSTables concurrently.
func TestReadsDuringFlush(t *testing.T) {
	db := openTest(t, t.TempDir(), smallOpts())
	defer db.Close()
	const n = 4000
	var wg sync.WaitGroup
	written := make(chan int, n)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(written)
		for i := 0; i < n; i++ {
			if err := db.Put(fmt.Appendf(nil, "key-%05d", i), fmt.Appendf(nil, "v%d", i)); err != nil {
				t.Error(err)
				return
			}
			written <- i
		}
	}()
	for g := 0; g < 3; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range written {
				// Every acknowledged write must be readable immediately.
				if got, err := db.Get(fmt.Appendf(nil, "key-%05d", i)); err != nil || string(got) != fmt.Sprintf("v%d", i) {
					t.Errorf("key-%05d: %q %v", i, got, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
