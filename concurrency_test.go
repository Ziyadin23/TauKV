package taukv

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestGroupCommit checks that concurrent SyncAlways writers are all durable
// and visible, and that they share fsyncs.
func TestGroupCommit(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, &Options{Sync: SyncAlways})
	const writers, perWriter = 16, 100
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				var b Batch
				b.Put(fmt.Appendf(nil, "w%02d-%03d", w, i), []byte("a"))
				b.Put(fmt.Appendf(nil, "w%02d-%03d-twin", w, i), []byte("b"))
				if err := db.Write(&b); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	st := db.Stats()
	t.Logf("%d writes, %d fsyncs", writers*perWriter, st.WALSyncs)
	if st.WALSyncs >= writers*perWriter {
		t.Errorf("no fsync sharing: %d fsyncs for %d writes", st.WALSyncs, writers*perWriter)
	}
	db.Close()
	db = openTest(t, dir, nil)
	defer db.Close()
	if n := len(scanAll(t, db, nil, nil)); n != 2*writers*perWriter {
		t.Fatalf("recovered %d keys, want %d", n, 2*writers*perWriter)
	}
}

// TestBatchAtomicVisibility checks that readers never see half of a batch:
// every batch sets the same value under two keys, and readers compare them
// within one snapshot.
func TestBatchAtomicVisibility(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	defer db.Close()
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			v := fmt.Appendf(nil, "%d-%s", i, bytes.Repeat([]byte("p"), 100))
			var b Batch
			b.Put([]byte("left"), v)
			b.Put([]byte("right"), v)
			if err := db.Write(&b); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		kv := scanAll(t, db, nil, nil)
		if len(kv) == 2 && kv[0][1] != kv[1][1] {
			t.Fatalf("torn batch: left=%.10s right=%.10s", kv[0][1], kv[1][1])
		}
	}
	stop.Store(true)
	wg.Wait()
}

// TestReadersDoNotBlockOnCompaction holds a compaction in progress and
// checks that Get, Scan and Put still complete promptly.
func TestReadersDoNotBlockOnCompaction(t *testing.T) {
	opts := compactOpts()
	opts.L0StopTrigger = 100 // keep writes from stalling while compaction is held
	paused := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	opts.testCompactionHook = func(*compaction) {
		once.Do(func() {
			close(paused)
			<-release
		})
	}
	db := openTest(t, t.TempDir(), opts)
	defer db.Close()
	defer close(release)
	for i := 0; i < 5000 && !isClosed(paused); i++ {
		// Cycling over a small key range makes the L0 files overlap, so
		// compaction has to merge them.
		db.Put(fmt.Appendf(nil, "key-%05d", i%300), make([]byte, 40))
	}
	select {
	case <-paused:
	case <-time.After(10 * time.Second):
		t.Fatal("compaction never started")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			if _, err := db.Get([]byte("key-00010")); err != nil {
				t.Error(err)
				return
			}
			it := db.Scan([]byte("key-00100"), []byte("key-00200"))
			for it.Next() {
			}
			it.Close()
			if err := db.Put([]byte("during"), []byte("compaction")); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("reads or writes blocked while a compaction was in progress")
	}
}

func isClosed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
