package taukv

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func scanIter(t testing.TB, it *Iterator) [][2]string {
	t.Helper()
	defer it.Close()
	var out [][2]string
	for it.Next() {
		out = append(out, [2]string{string(it.Key()), string(it.Value())})
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	return out
}

func TestSnapshotPointInTime(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()

	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("c"), []byte("3")); err != nil {
		t.Fatal(err)
	}

	snap1, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap1.Close()

	// Mutate via Put, Delete, Batch, and Update.
	if err := db.Put([]byte("a"), []byte("10")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("b")); err != nil {
		t.Fatal(err)
	}
	var b Batch
	b.Put([]byte("c"), []byte("30"))
	b.Put([]byte("d"), []byte("40"))
	if err := db.Write(&b); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		tx.Put([]byte("a"), []byte("100"))
		tx.Put([]byte("e"), []byte("50"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap2, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()

	if err := db.Put([]byte("a"), []byte("999")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("c")); err != nil {
		t.Fatal(err)
	}

	// Verify snap1 still sees the original point-in-time state.
	for k, want := range map[string]string{"a": "1", "b": "2", "c": "3"} {
		got, err := snap1.Get([]byte(k))
		if err != nil || string(got) != want {
			t.Fatalf("snap1.Get(%q) = %q, %v; want %q", k, got, err, want)
		}
	}
	for _, k := range []string{"d", "e"} {
		if v, err := snap1.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("snap1.Get(%q) = %q, %v; want ErrNotFound", k, v, err)
		}
	}

	// Verify Snapshot.Get returns an independent copy.
	v, err := snap1.Get([]byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	v[0] = 'X'
	if v2, err := snap1.Get([]byte("a")); err != nil || string(v2) != "1" {
		t.Fatalf("snap1.Get mutated underlying value: got %q, %v", v2, err)
	}

	// Verify snap2 sees the intermediate state.
	for k, want := range map[string]string{"a": "100", "c": "30", "d": "40", "e": "50"} {
		got, err := snap2.Get([]byte(k))
		if err != nil || string(got) != want {
			t.Fatalf("snap2.Get(%q) = %q, %v; want %q", k, got, err, want)
		}
	}
	if v, err := snap2.Get([]byte("b")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("snap2.Get(b) = %q, %v; want ErrNotFound", v, err)
	}

	// Verify DB sees the newest state.
	if got := mustGet(t, db, "a"); got != "999" {
		t.Fatalf("db.Get(a) = %q, want 999", got)
	}
	mustNotFound(t, db, "b")
	mustNotFound(t, db, "c")
}

func TestSnapshotAcrossFlushesAndCompactions(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	defer db.Close()

	const nKeys = 60
	// Write initial keys and flush them into SSTables.
	for i := range nKeys / 2 {
		k := fmt.Sprintf("k-%03d", i)
		v := fmt.Sprintf("v1-%03d-%064d", i, i)
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	churn(t, db, "seed", "1", 1)
	// Write the second half into the active memtable so the snapshot spans
	// both SSTables and memtable.
	for i := nKeys / 2; i < nKeys; i++ {
		k := fmt.Sprintf("k-%03d", i)
		v := fmt.Sprintf("v1-%03d-%064d", i, i)
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}

	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}

	// Record all SSTable files pinned by the snapshot's version.
	pinned := map[uint64]string{}
	for _, files := range snap.state.v.levels {
		for _, f := range files {
			pinned[f.num] = f.path
		}
	}
	if len(pinned) == 0 {
		t.Fatal("expected at least one SSTable in snapshot version")
	}

	// Overwrite even keys, delete odd keys, and force multiple flushes and compactions.
	for i := range nKeys {
		k := []byte(fmt.Sprintf("k-%03d", i))
		if i%2 == 0 {
			if err := db.Put(k, fmt.Appendf(nil, "v2-%03d", i)); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := db.Delete(k); err != nil {
				t.Fatal(err)
			}
		}
	}
	churn(t, db, "after", "2", 4)
	if db.Stats().Compactions == 0 {
		t.Fatal("expected compactions to have run")
	}

	// Identify which pinned files were removed from db.current by compaction.
	db.mu.RLock()
	live := map[uint64]bool{}
	for _, files := range db.current.levels {
		for _, f := range files {
			live[f.num] = true
		}
	}
	db.mu.RUnlock()

	var superseded []string
	for num, path := range pinned {
		if !live[num] {
			superseded = append(superseded, path)
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("superseded file %s should stay pinned while snapshot is open: %v", path, err)
			}
		}
	}
	if len(superseded) == 0 {
		t.Fatal("expected at least one pinned SSTable to be superseded by compaction")
	}

	// Snapshot must still read every original key via both Get and Scan.
	for i := range nKeys {
		k := fmt.Sprintf("k-%03d", i)
		want := fmt.Sprintf("v1-%03d-%064d", i, i)
		got, err := snap.Get([]byte(k))
		if err != nil || string(got) != want {
			t.Fatalf("snap.Get(%q) = %q, %v; want %q", k, got, err, want)
		}
	}
	scanned := scanIter(t, snap.Scan([]byte("k-"), []byte("k.")))
	if len(scanned) != nKeys {
		t.Fatalf("snap.Scan returned %d keys, want %d", len(scanned), nKeys)
	}
	for i, kv := range scanned {
		wantK := fmt.Sprintf("k-%03d", i)
		wantV := fmt.Sprintf("v1-%03d-%064d", i, i)
		if kv[0] != wantK || kv[1] != wantV {
			t.Fatalf("scan[%d] = %q=%q, want %q=%q", i, kv[0], kv[1], wantK, wantV)
		}
	}

	// Closing the snapshot must unpin and delete the superseded SSTables.
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range superseded {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("superseded file %s still exists after snapshot Close: err=%v", path, err)
		}
	}
}

func TestSnapshotExpiry(t *testing.T) {
	clk := newTestClock()
	db := openTest(t, t.TempDir(), clk.options(compactOpts()))
	defer db.Close()

	alreadyAt := clk.in(5)
	laterAt := clk.in(50)
	overwrittenAt := clk.in(60)

	if err := db.Put([]byte("a-forever"), []byte("keep")); err != nil {
		t.Fatal(err)
	}
	putExpiring(t, db, "b-already", "gone", alreadyAt)
	putExpiring(t, db, "c-later", "alive", laterAt)
	if err := db.Put([]byte("d-over"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	putExpiring(t, db, "d-over", "new", overwrittenAt)

	// Advance past b-already's expiry, but before c-later and d-over.
	clk.advance(6)

	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	// Advance well past all expiries and trigger flushes/compactions.
	clk.advance(1000)
	churn(t, db, "z-churn", "1", 3)

	// DB itself should no longer see the expired keys.
	mustNotFound(t, db, "b-already")
	mustNotFound(t, db, "c-later")
	mustNotFound(t, db, "d-over")

	// Snapshot should see keys according to the clock frozen at NewSnapshot.
	if v, exp, err := snap.GetWithExpiry([]byte("a-forever")); err != nil || string(v) != "keep" || !exp.IsZero() {
		t.Fatalf("GetWithExpiry(a-forever) = %q, %v, %v", v, exp, err)
	}
	if v, exp, err := snap.GetWithExpiry([]byte("b-already")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetWithExpiry(b-already) = %q, %v, %v; want ErrNotFound", v, exp, err)
	}
	if _, err := snap.Get([]byte("b-already")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(b-already) = %v; want ErrNotFound", err)
	}
	if v, exp, err := snap.GetWithExpiry([]byte("c-later")); err != nil || string(v) != "alive" || !exp.Equal(laterAt) {
		t.Fatalf("GetWithExpiry(c-later) = %q, %v, %v; want alive, %v", v, exp, err, laterAt)
	}
	if v, exp, err := snap.GetWithExpiry([]byte("d-over")); err != nil || string(v) != "new" || !exp.Equal(overwrittenAt) {
		t.Fatalf("GetWithExpiry(d-over) = %q, %v, %v; want new, %v", v, exp, err, overwrittenAt)
	}

	// Snapshot.Scan must also honor the frozen clock.
	got := scanIter(t, snap.Scan(nil, nil))
	want := [][2]string{
		{"a-forever", "keep"},
		{"c-later", "alive"},
		{"d-over", "new"},
	}
	if len(got) != len(want) {
		t.Fatalf("snap.Scan = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("snap.Scan[%d] = %v, want %v", i, got[i], want[i])
		}
	}
}

func TestSnapshotScanValidAfterClose(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	defer db.Close()

	for c := byte('a'); c <= 'z'; c++ {
		if err := db.Put([]byte{'s', '-', c}, []byte{c, '1'}); err != nil {
			t.Fatal(err)
		}
	}
	churn(t, db, "zz", "1", 1)

	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	pinned := map[uint64]string{}
	for _, files := range snap.state.v.levels {
		for _, f := range files {
			pinned[f.num] = f.path
		}
	}

	itFull := snap.Scan([]byte("s-a"), []byte("s-z\x00"))
	itRange := snap.Scan([]byte("s-d"), []byte("s-k"))

	// Close the snapshot before consuming either iterator.
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := snap.Get([]byte("s-a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("snap.Get after Close = %v, want ErrClosed", err)
	}

	// Mutate all keys and trigger flushes and compactions.
	for c := byte('a'); c <= 'z'; c++ {
		if err := db.Delete([]byte{'s', '-', c}); err != nil {
			t.Fatal(err)
		}
	}
	churn(t, db, "zz", "2", 4)

	// Both iterators must still see the full snapshot view.
	full := scanIter(t, itFull)
	if len(full) != 26 {
		t.Fatalf("itFull len = %d, want 26", len(full))
	}
	for i, kv := range full {
		c := byte('a' + i)
		if kv[0] != string([]byte{'s', '-', c}) || kv[1] != string([]byte{c, '1'}) {
			t.Fatalf("itFull[%d] = %v", i, kv)
		}
	}

	sub := scanIter(t, itRange)
	if len(sub) != int('k'-'d') {
		t.Fatalf("itRange len = %d, want %d", len(sub), 'k'-'d')
	}
	for i, kv := range sub {
		c := byte('d' + i)
		if kv[0] != string([]byte{'s', '-', c}) || kv[1] != string([]byte{c, '1'}) {
			t.Fatalf("itRange[%d] = %v", i, kv)
		}
	}

	// Once both iterators are closed, any superseded pinned files must be gone.
	db.mu.RLock()
	live := map[uint64]bool{}
	for _, files := range db.current.levels {
		for _, f := range files {
			live[f.num] = true
		}
	}
	db.mu.RUnlock()
	for num, path := range pinned {
		if !live[num] {
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("superseded file %s still exists after iterators closed: err=%v", path, err)
			}
		}
	}
}

func TestSnapshotClosedAndIdempotent(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}

	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	if _, err := snap.Get([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get on closed snapshot = %v, want ErrClosed", err)
	}
	if _, _, err := snap.GetWithExpiry([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("GetWithExpiry on closed snapshot = %v, want ErrClosed", err)
	}
	it := snap.Scan(nil, nil)
	if it.Next() {
		t.Fatal("Scan.Next on closed snapshot returned true")
	}
	if !errors.Is(it.Err(), ErrClosed) {
		t.Fatalf("Scan.Err on closed snapshot = %v, want ErrClosed", it.Err())
	}
	if err := it.Close(); err != nil {
		t.Fatalf("Scan.Close on closed snapshot = %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.NewSnapshot(); !errors.Is(err, ErrClosed) {
		t.Fatalf("NewSnapshot on closed DB = %v, want ErrClosed", err)
	}
}

func TestNewSnapshotRaceHook(t *testing.T) {
	for _, tc := range snapshotRaceCases {
		t.Run(tc.name, func(t *testing.T) {
			db := openTest(t, t.TempDir(), tc.opts())
			defer db.Close()
			if err := db.Put([]byte("k"), []byte("old")); err != nil {
				t.Fatal(err)
			}
			if tc.flushFirst {
				churn(t, db, "other", "x", 1)
			}
			fired := false
			db.opts.testBeforeReadState = func() {
				if fired {
					return
				}
				fired = true
				churn(t, db, "k", "new", tc.flushes)
			}
			snap, err := db.NewSnapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()
			if !fired {
				t.Fatal("hook did not run")
			}
			got, err := snap.Get([]byte("k"))
			if err != nil {
				t.Fatalf("snap.Get lost key: %v", err)
			}
			if s := string(got); s != "old" && s != "new" {
				t.Fatalf("got %q", s)
			}
			scanned := scanIter(t, snap.Scan([]byte("k"), []byte("k\x00")))
			if len(scanned) != 1 || scanned[0][1] != string(got) {
				t.Fatalf("scan = %v, want %q", scanned, got)
			}
		})
	}
}

func TestSnapshotConcurrentAccessAndClose(t *testing.T) {
	db := openTest(t, t.TempDir(), compactOpts())
	defer db.Close()

	const nKeys = 20
	for i := range nKeys {
		k := fmt.Sprintf("k-%02d", i)
		v := fmt.Sprintf("init-%02d", i)
		if i%2 == 0 {
			if err := db.PutWithExpiry([]byte(k), []byte(v), time.Now().Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := db.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Background writer mutates the database continuously to exercise frozen
	// memtable cloning, flushes, and compactions while snapshots are opened,
	// read, scanned, and closed concurrently.
	stopWriter := make(chan struct{})
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for round := 0; ; round++ {
			select {
			case <-stopWriter:
				return
			default:
			}
			var b Batch
			for i := range nKeys {
				b.Put(fmt.Appendf(nil, "k-%02d", i), fmt.Appendf(nil, "mut-%d-%02d", round, i))
			}
			if err := db.Write(&b); err != nil {
				t.Errorf("background write: %v", err)
				return
			}
		}
	}()

	const rounds = 20
	for range rounds {
		snap, err := db.NewSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		// Read key 0 before launching goroutines to know which consistent
		// value prefix this snapshot observes.
		v0, err := snap.Get([]byte("k-00"))
		if err != nil {
			snap.Close()
			t.Fatal(err)
		}
		wantPrefix := string(v0[:len(v0)-2]) // "init-" or "mut-<r>-"

		var wg sync.WaitGroup
		const readers = 6
		for r := range readers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for iter := range 30 {
					key := fmt.Appendf(nil, "k-%02d", (id+iter)%nKeys)
					want := fmt.Sprintf("%s%02d", wantPrefix, (id+iter)%nKeys)
					switch iter % 3 {
					case 0:
						got, err := snap.Get(key)
						if errors.Is(err, ErrClosed) {
							return
						}
						if err != nil {
							t.Errorf("Get(%q): %v", key, err)
							return
						}
						if string(got) != want {
							t.Errorf("Get(%q) = %q, want %q", key, got, want)
							return
						}
					case 1:
						got, _, err := snap.GetWithExpiry(key)
						if errors.Is(err, ErrClosed) {
							return
						}
						if err != nil {
							t.Errorf("GetWithExpiry(%q): %v", key, err)
							return
						}
						if string(got) != want {
							t.Errorf("GetWithExpiry(%q) = %q, want %q", key, got, want)
							return
						}
					case 2:
						it := snap.Scan([]byte("k-"), []byte("k."))
						count := 0
						for it.Next() {
							wantVal := fmt.Sprintf("%s%02d", wantPrefix, count)
							if string(it.Value()) != wantVal {
								t.Errorf("Scan[%d] = %q, want %q", count, it.Value(), wantVal)
								it.Close()
								return
							}
							count++
						}
						err := it.Err()
						it.Close()
						if errors.Is(err, ErrClosed) {
							return
						}
						if err != nil {
							t.Errorf("Scan err: %v", err)
							return
						}
						if count != nKeys {
							t.Errorf("Scan count = %d, want %d", count, nKeys)
							return
						}
					}
				}
			}(r)
		}

		// Two goroutines race to Close the snapshot while readers are active.
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := snap.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}()
		}
		wg.Wait()
	}

	close(stopWriter)
	writerWG.Wait()
}
