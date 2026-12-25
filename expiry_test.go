package taukv

import (
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"
)

// testClock is a settable wall clock in unix milliseconds, safe to read from
// background compactions.
type testClock struct{ ms atomic.Int64 }

func newTestClock() *testClock {
	c := &testClock{}
	c.ms.Store(1_000_000)
	return c
}

func (c *testClock) now() time.Time        { return time.UnixMilli(c.ms.Load()) }
func (c *testClock) advance(ms int64)      { c.ms.Add(ms) }
func (c *testClock) in(ms int64) time.Time { return time.UnixMilli(c.ms.Load() + ms) }
func (c *testClock) options(o *Options) *Options {
	o.testNow = c.now
	return o
}

func putExpiring(t testing.TB, db *DB, key, value string, at time.Time) {
	t.Helper()
	if err := db.PutWithExpiry([]byte(key), []byte(value), at); err != nil {
		t.Fatal(err)
	}
}

func checkExpiry(t testing.TB, db *DB, key, value string, at time.Time) {
	t.Helper()
	v, got, err := db.GetWithExpiry([]byte(key))
	if err != nil || string(v) != value || !got.Equal(at) || got.IsZero() != at.IsZero() {
		t.Fatalf("GetWithExpiry(%q) = %q, %v, %v; want %q, %v", key, v, got, err, value, at)
	}
}

func TestExpiry(t *testing.T) {
	clock := newTestClock()
	db := openTest(t, t.TempDir(), clock.options(&Options{Sync: SyncOff}))
	defer db.Close()

	at := clock.in(100)
	putExpiring(t, db, "k", "v", at)
	checkExpiry(t, db, "k", "v", at)
	clock.advance(100) // a key lives through its expiry millisecond
	checkExpiry(t, db, "k", "v", at)
	clock.advance(1)
	mustNotFound(t, db, "k")
	if _, _, err := db.GetWithExpiry([]byte("k")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetWithExpiry of an expired key: %v", err)
	}

	// A plain Put clears the expiry, as does a zero time.
	putExpiring(t, db, "k", "v", clock.in(100))
	db.Put([]byte("k"), []byte("w"))
	checkExpiry(t, db, "k", "w", time.Time{})
	putExpiring(t, db, "k", "x", clock.in(100))
	putExpiring(t, db, "k", "y", time.Time{})
	checkExpiry(t, db, "k", "y", time.Time{})

	// A time in the past hides the key at once, older versions included.
	for _, past := range []time.Time{clock.in(-1), time.UnixMilli(0), time.Unix(-1000, 0), time.Unix(math.MinInt64/2, 0)} {
		db.Put([]byte("p"), []byte("old"))
		putExpiring(t, db, "p", "new", past)
		mustNotFound(t, db, "p")
	}

	// Times beyond the range of the format saturate.
	putExpiring(t, db, "far", "v", time.Unix(math.MaxInt64/2, 0))
	checkExpiry(t, db, "far", "v", time.UnixMilli(math.MaxInt64))

	// An empty value can expire too.
	putExpiring(t, db, "e", "", clock.in(5))
	checkExpiry(t, db, "e", "", clock.in(5))

	if err := db.PutWithExpiry(make([]byte, MaxKeySize+1), nil, clock.in(1)); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("got %v", err)
	}
	if err := db.PutWithExpiry([]byte("k"), make([]byte, MaxValueSize+1), clock.in(1)); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("got %v", err)
	}
}

func TestExpiryScanAndReopen(t *testing.T) {
	clock := newTestClock()
	dir := t.TempDir()
	opts := clock.options(&Options{Sync: SyncOff, DisableCompaction: true})
	db := openTest(t, dir, opts)
	at := clock.in(1000)
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("old"))
	putExpiring(t, db, "b", "2", clock.in(10))
	putExpiring(t, db, "c", "3", at)

	it := db.Scan(nil, nil) // the time of the snapshot is that of the call
	defer it.Close()
	clock.advance(11)
	var got []string
	for it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	if it.Err() != nil || len(got) != 3 || got[1] != "b=2" {
		t.Fatalf("snapshot scan = %v, %v", got, it.Err())
	}
	it.Close()

	want := [][2]string{{"a", "1"}, {"c", "3"}}
	check := func(stage string) {
		t.Helper()
		if got := scanAll(t, db, nil, nil); len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("%s: scan = %v", stage, got)
		}
		mustNotFound(t, db, "b")
		checkExpiry(t, db, "c", "3", at)
	}
	check("memtable")
	// The first reopen replays the WAL, the second reads only tables.
	for _, stage := range []string{"replayed", "from tables"} {
		db.Close()
		db = openTest(t, dir, opts)
		check(stage)
	}
	db.Close()
}

func TestExpiryInUpdate(t *testing.T) {
	clock := newTestClock()
	db := openTest(t, t.TempDir(), clock.options(&Options{Sync: SyncOff}))
	defer db.Close()
	at := clock.in(10)
	putExpiring(t, db, "k", "v", at)
	err := db.Update(func(tx *Tx) error {
		if !tx.Now().Equal(clock.now()) {
			t.Errorf("Now = %v", tx.Now())
		}
		clock.advance(100) // the time of a Tx stands still
		v, got, err := tx.GetWithExpiry([]byte("k"))
		if err != nil || string(v) != "v" || !got.Equal(at) {
			t.Errorf("committed: %q %v %v", v, got, err)
		}
		tx.PutWithExpiry([]byte("own"), []byte("1"), tx.Now().Add(time.Millisecond))
		tx.PutWithExpiry([]byte("gone"), []byte("1"), tx.Now().Add(-time.Millisecond))
		if v, got, err := tx.GetWithExpiry([]byte("own")); err != nil || string(v) != "1" || !got.Equal(tx.Now().Add(time.Millisecond)) {
			t.Errorf("own write: %q %v %v", v, got, err)
		}
		if _, err := tx.Get([]byte("gone")); !errors.Is(err, ErrNotFound) {
			t.Errorf("own expired write: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	db.Update(func(tx *Tx) error {
		if _, err := tx.Get([]byte("k")); !errors.Is(err, ErrNotFound) {
			t.Errorf("a later Tx sees the expired key: %v", err)
		}
		return nil
	})
}
