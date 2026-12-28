package taukv

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestClear(t *testing.T) {
	clk := newTestClock()
	dir := t.TempDir()
	opts := clk.options(&Options{Sync: SyncOff, MemtableSize: 256 << 10})
	db := openTest(t, dir, opts)
	if err := db.Clear(); err != nil {
		t.Fatalf("Clear of an empty database: %v", err)
	}
	// More than one chunk of deletions, in tables and memtables.
	const n = 20_000
	var b Batch
	for i := range n {
		b.PutWithExpiry([]byte(fmt.Sprintf("%0100d", i)), []byte("v"), clk.in(int64(1+i)))
		if b.Len() == 1000 {
			if err := db.Write(&b); err != nil {
				t.Fatal(err)
			}
			b.Reset()
		}
	}
	it := db.Scan(nil, nil)
	defer it.Close()
	if err := db.Clear(); err != nil {
		t.Fatal(err)
	}
	if got := scanAll(t, db, nil, nil); len(got) != 0 {
		t.Fatalf("%d keys left", len(got))
	}
	seen := 0
	for it.Next() {
		seen++
	}
	if seen != n || it.Err() != nil {
		t.Fatalf("an earlier scan sees %d keys, %v; want %d", seen, it.Err(), n)
	}
	if err := db.Put([]byte("new"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	it.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Clear(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Clear after Close = %v, want ErrClosed", err)
	}
	db = openTest(t, dir, opts)
	defer db.Close()
	if got := scanAll(t, db, nil, nil); len(got) != 1 || got[0][0] != "new" {
		t.Fatalf("after reopening: %d keys, want only the new one", len(got))
	}
}

// TestClearIsAtomicForWriters runs Clear against writers that move a value
// from key to key and that write pairs of keys. No value from before a Clear
// may survive it, and no pair may be split.
func TestClearIsAtomicForWriters(t *testing.T) {
	db := openTest(t, t.TempDir(), &Options{Sync: SyncOff, MemtableSize: 64 << 10})
	defer db.Close()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	loop := func(f func(i int) error) {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := f(i); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	// The token moves back and forth across the key space.
	loop(func(i int) error {
		from, to := []byte("zz-token"), []byte("aa-token")
		if i%2 == 1 {
			from, to = to, from
		}
		return db.Update(func(tx *Tx) error {
			v, err := tx.Get(from)
			if errors.Is(err, ErrNotFound) {
				return nil
			}
			tx.Delete(from)
			tx.Put(to, v)
			return err
		})
	})
	loop(func(i int) error {
		var b Batch
		b.Put([]byte("ab-pair"), []byte{byte(i)})
		b.Put([]byte("zy-pair"), []byte{byte(i)})
		return db.Write(&b)
	})

	deadline := time.Now().Add(2 * time.Second)
	for round := 0; time.Now().Before(deadline) && !t.Failed(); round++ {
		var b Batch
		for i := range 2000 {
			b.Put([]byte(fmt.Sprintf("k%05d", i)), []byte("v"))
		}
		b.Put([]byte("zz-token"), []byte("old"))
		if err := db.Write(&b); err != nil {
			t.Fatal(err)
		}
		if err := db.Clear(); err != nil {
			t.Fatal(err)
		}
		snap, err := db.NewSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"aa-token", "zz-token", "k00000", "k01999"} {
			if _, err := snap.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
				t.Errorf("round %d: %s survived Clear: %v", round, k, err)
			}
		}
		v1, err1 := snap.Get([]byte("ab-pair"))
		v2, err2 := snap.Get([]byte("zy-pair"))
		if string(v1) != string(v2) || !errors.Is(err1, err2) {
			t.Errorf("round %d: pair split: %v %v, %v %v", round, v1, err1, v2, err2)
		}
		snap.Close()
	}
	close(stop)
	wg.Wait()
}
