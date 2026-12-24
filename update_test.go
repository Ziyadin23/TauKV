package taukv

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// increment adds one to the decimal counter at key.
func increment(db *DB, key string) error {
	return db.Update(func(tx *Tx) error {
		v, err := tx.Get([]byte(key))
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		n, _ := strconv.Atoi(string(v))
		tx.Put([]byte(key), strconv.AppendInt(nil, int64(n+1), 10))
		return nil
	})
}

func txGet(tx *Tx, key string) string {
	v, err := tx.Get([]byte(key))
	if errors.Is(err, ErrNotFound) {
		return "(nil)"
	}
	if err != nil {
		return err.Error()
	}
	return string(v)
}

// queueGroup makes the given calls commit as one group, in order: it holds a
// first commit inside an Update while the calls line up behind it. It returns
// the error of each call.
func queueGroup(t *testing.T, db *DB, calls ...func() error) []error {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := db.Update(func(*Tx) error {
			close(entered)
			<-release
			return nil
		}); err != nil {
			t.Error(err)
		}
	}()
	<-entered
	errs := make([]error, len(calls))
	for i, call := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = call()
		}()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			db.queueMu.Lock()
			n := len(db.queue)
			db.queueMu.Unlock()
			if n == i+2 {
				break
			}
			if time.Now().After(deadline) {
				close(release)
				t.Fatalf("call %d did not queue", i)
			}
		}
	}
	close(release)
	wg.Wait()
	return errs
}

func TestUpdateSeesOwnWrites(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()
	db.Put([]byte("a"), []byte("old"))
	var got []string
	err := db.Update(func(tx *Tx) error {
		got = append(got, txGet(tx, "a"))
		key, value := []byte("a"), []byte("new")
		tx.Put(key, value)
		key[0], value[0] = 'z', 'z' // the Tx keeps copies
		got = append(got, txGet(tx, "a"))
		tx.Delete([]byte("a"))
		got = append(got, txGet(tx, "a"))
		tx.Put([]byte("a"), []byte("last"))
		v, _ := tx.Get([]byte("a"))
		v[0] = 'X' // and returns them
		got = append(got, txGet(tx, "a"))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if s := strings.Join(got, " "); s != "old new (nil) last" {
		t.Fatalf("Tx saw %q", s)
	}
	if v := mustGet(t, db, "a"); v != "last" {
		t.Fatalf("a = %q", v)
	}
}

func TestUpdateReadsFlushedTables(t *testing.T) {
	db := openTest(t, t.TempDir(), &Options{Sync: SyncOff, MemtableSize: 4 << 10})
	defer db.Close()
	db.Put([]byte("n"), []byte("41"))
	for i := range 200 {
		db.Put(fmt.Appendf(nil, "fill%03d", i), make([]byte, 100))
	}
	if err := increment(db, "n"); err != nil {
		t.Fatal(err)
	}
	if v := mustGet(t, db, "n"); v != "42" {
		t.Fatalf("n = %q", v)
	}
}

func TestUpdateSeesEarlierWritesInGroup(t *testing.T) {
	db := openTest(t, t.TempDir(), &Options{Sync: SyncAlways})
	defer db.Close()
	db.Put([]byte("gone"), []byte("x"))
	syncs := db.Stats().WALSyncs
	var seen [2][]string
	look := func(i int, then func(tx *Tx)) func() error {
		return func() error {
			return db.Update(func(tx *Tx) error {
				seen[i] = []string{txGet(tx, "a"), txGet(tx, "b"), txGet(tx, "gone")}
				then(tx)
				return nil
			})
		}
	}
	errs := queueGroup(t, db,
		func() error {
			var b Batch
			b.Put([]byte("a"), []byte("1"))
			b.Delete([]byte("gone"))
			return db.Write(&b)
		},
		look(0, func(tx *Tx) { tx.Put([]byte("b"), []byte("2")) }),
		func() error { return db.Put([]byte("a"), []byte("3")) },
		look(1, func(tx *Tx) { tx.Delete([]byte("b")) }),
		func() error { return db.Put([]byte("c"), []byte("4")) },
	)
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range []string{"1 (nil) (nil)", "3 2 (nil)"} {
		if got := strings.Join(seen[i], " "); got != want {
			t.Errorf("update %d saw %q, want %q", i, got, want)
		}
	}
	if got := mustGet(t, db, "a") + mustGet(t, db, "c"); got != "34" {
		t.Errorf("a, c = %q", got)
	}
	mustNotFound(t, db, "b")
	mustNotFound(t, db, "gone")
	// The blocking Update wrote nothing, so the only fsync is the group's.
	if n := db.Stats().WALSyncs - syncs; n != 1 {
		t.Errorf("%d fsyncs, want 1", n)
	}
}

func TestUpdateErrorDiscardsOnlyItsWrites(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()
	boom := errors.New("boom")
	var after string
	errs := queueGroup(t, db,
		func() error { return db.Put([]byte("a"), []byte("1")) },
		func() error {
			return db.Update(func(tx *Tx) error {
				tx.Put([]byte("a"), []byte("bad"))
				tx.Put([]byte("b"), []byte("bad"))
				return boom
			})
		},
		func() error {
			return db.Update(func(tx *Tx) error {
				after = txGet(tx, "a") + " " + txGet(tx, "b")
				tx.Put([]byte("c"), []byte("3"))
				return nil
			})
		},
	)
	if errs[0] != nil || errs[1] != boom || errs[2] != nil {
		t.Fatalf("errors = %v", errs)
	}
	if after != "1 (nil)" {
		t.Errorf("the next update saw %q", after)
	}
	if got := mustGet(t, db, "a") + mustGet(t, db, "c"); got != "13" {
		t.Errorf("a, c = %q", got)
	}
	mustNotFound(t, db, "b")
}

func TestUpdatePanic(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()
	var recovered [2]any
	panics := func(i int) func() error {
		return func() error {
			defer func() { recovered[i] = recover() }()
			return db.Update(func(tx *Tx) error {
				tx.Put([]byte("bad"), []byte("x"))
				panic("kaboom")
			})
		}
	}
	// The first of the queued calls leads the group, the others follow.
	errs := queueGroup(t, db, panics(0),
		func() error { return db.Put([]byte("a"), []byte("1")) },
		panics(1),
		func() error { return increment(db, "n") },
	)
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for i, p := range recovered {
		if err, _ := p.(error); err == nil || !strings.Contains(err.Error(), "kaboom") {
			t.Errorf("caller %d recovered %v", i, p)
		}
	}
	mustNotFound(t, db, "bad")
	if got := mustGet(t, db, "a") + mustGet(t, db, "n"); got != "11" {
		t.Errorf("a, n = %q", got)
	}
}

func TestUpdateLimits(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()
	for want, fn := range map[error]func(tx *Tx){
		ErrKeyTooLarge:   func(tx *Tx) { tx.Put(make([]byte, MaxKeySize+1), nil) },
		ErrValueTooLarge: func(tx *Tx) { tx.Put([]byte("k"), make([]byte, MaxValueSize+1)) },
	} {
		err := db.Update(func(tx *Tx) error {
			tx.Put([]byte("first"), []byte("x"))
			fn(tx)
			return nil
		})
		if !errors.Is(err, want) {
			t.Errorf("error = %v, want %v", err, want)
		}
	}
	err := db.Update(func(tx *Tx) error {
		tx.Delete(make([]byte, MaxKeySize+1))
		return nil
	})
	if !errors.Is(err, ErrKeyTooLarge) {
		t.Errorf("Delete: error = %v", err)
	}
	mustNotFound(t, db, "first")
	mustNotFound(t, db, "k")
	if seq := db.Stats().LastSeq; seq != 0 {
		t.Errorf("last sequence = %d after failed updates", seq)
	}
}

// TestUpdateLargeGroup queues more than one group's worth of bytes, so that
// the leader has to leave some updates for the next one.
func TestUpdateLargeGroup(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()
	big := func() error {
		return db.Update(func(tx *Tx) error {
			v, err := tx.Get([]byte("big"))
			if errors.Is(err, ErrNotFound) {
				v = make([]byte, maxGroupBytes/3)
			} else if err != nil {
				return err
			}
			tx.Put([]byte("big"), append(v, 'x'))
			return nil
		})
	}
	const n = 8
	calls := []func() error{}
	for range n {
		calls = append(calls, big, func() error { return increment(db, "n") })
	}
	for _, err := range queueGroup(t, db, calls...) {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := len(mustGet(t, db, "big")); got != maxGroupBytes/3+n {
		t.Errorf("len(big) = %d, want %d", got, maxGroupBytes/3+n)
	}
	if got := mustGet(t, db, "n"); got != strconv.Itoa(n) {
		t.Errorf("n = %s", got)
	}
}

func TestUpdateWritingNothing(t *testing.T) {
	db := openTest(t, t.TempDir(), &Options{Sync: SyncAlways})
	db.Put([]byte("a"), []byte("1"))
	before := db.Stats()
	if err := db.Update(func(tx *Tx) error { tx.Get([]byte("a")); return nil }); err != nil {
		t.Fatal(err)
	}
	after := db.Stats()
	if after.LastSeq != before.LastSeq || after.WALSyncs != before.WALSyncs || after.WALBytes != before.WALBytes {
		t.Errorf("a read-only update wrote: %+v", after)
	}
	db.Close()
	err := db.Update(func(*Tx) error {
		t.Error("function called on a closed database")
		return nil
	})
	if !errors.Is(err, ErrClosed) {
		t.Errorf("error = %v", err)
	}
}

func TestConcurrentUpdate(t *testing.T) {
	for _, mode := range []SyncMode{SyncAlways, SyncOff} {
		t.Run(mode.String(), func(t *testing.T) {
			dir := t.TempDir()
			// A small memtable, so that reads also go to frozen memtables
			// and tables.
			db := openTest(t, dir, &Options{Sync: mode, MemtableSize: 16 << 10})
			const workers, each, counters = 64, 50, 3
			var wg sync.WaitGroup
			for w := range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range each {
						if err := increment(db, "n"+strconv.Itoa(i%counters)); err != nil {
							t.Error(err)
							return
						}
						if i%5 == 0 {
							db.Put(fmt.Appendf(nil, "other%02d-%02d", w, i), []byte("x"))
						}
					}
				}()
			}
			wg.Wait()
			check := func(db *DB) {
				total := 0
				for c := range counters {
					n, _ := strconv.Atoi(mustGet(t, db, "n"+strconv.Itoa(c)))
					total += n
				}
				if total != workers*each {
					t.Errorf("counted %d, want %d", total, workers*each)
				}
			}
			check(db)
			if st := db.Stats(); mode == SyncAlways {
				t.Logf("%d updates, %d fsyncs", workers*each, st.WALSyncs)
				if st.WALSyncs >= workers*each {
					t.Errorf("no fsync sharing")
				}
			}

			// Copying the files of the open database gives what a crash of
			// the process would leave behind.
			// Holding both keeps the log and the manifest still meanwhile; only
			// files they no longer need can go away.
			db.writeMu.Lock()
			db.manifestMu.Lock()
			copied := copyDir(t, dir)
			db.manifestMu.Unlock()
			db.writeMu.Unlock()
			db.Close()
			for _, d := range []string{dir, copied} {
				db := openTest(t, d, nil)
				check(db)
				db.Close()
			}
		})
	}
}
