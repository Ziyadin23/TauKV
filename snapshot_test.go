package taukv

import (
	"errors"
	"fmt"
	"testing"
)

// churn overwrites key and writes filler until at least n more flushes have
// happened, then waits for background work to settle.
func churn(t *testing.T, db *DB, key, value string, n int64) {
	t.Helper()
	if err := db.Put([]byte(key), []byte(value)); err != nil {
		t.Error(err)
		return
	}
	target := db.Stats().Flushes + n
	for i := 0; db.Stats().Flushes < target; i++ {
		if err := db.Put(fmt.Appendf(nil, "filler-%06d", i), make([]byte, 64)); err != nil {
			t.Error(err)
			return
		}
		if i > 1<<20 {
			t.Error("memtable never rotated")
			return
		}
	}
	waitForCompactions(t, db)
}

// snapshotRaceCases covers the two ways a reader can lose the version it needs
// between choosing its sequence number and capturing the state: a flush
// (D14) and a compaction, both of which keep only the newest version.
var snapshotRaceCases = []struct {
	name    string
	opts    func() *Options
	flushes int64
	// flushFirst moves the old version into a table before the read starts.
	// A flush alone only loses a version that is still in the memtable.
	flushFirst bool
}{
	{"flush", smallOpts, 1, false},
	{"compaction", compactOpts, 3, true},
}

func TestGetSnapshotRace(t *testing.T) {
	for _, tc := range snapshotRaceCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts()
			db := openTest(t, t.TempDir(), opts)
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
			got, err := db.Get([]byte("k"))
			if !fired {
				t.Fatal("hook did not run")
			}
			if errors.Is(err, ErrNotFound) {
				t.Fatal("Get lost a key that always existed")
			}
			if err != nil {
				t.Fatal(err)
			}
			if s := string(got); s != "old" && s != "new" {
				t.Fatalf("got %q", s)
			}
		})
	}
}

func TestScanSnapshotRace(t *testing.T) {
	for _, tc := range snapshotRaceCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts()
			db := openTest(t, t.TempDir(), opts)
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
			it := db.Scan([]byte("k"), []byte("k\x00"))
			defer it.Close()
			if !fired {
				t.Fatal("hook did not run")
			}
			var got []string
			for it.Next() {
				got = append(got, string(it.Value()))
			}
			if err := it.Err(); err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || (got[0] != "old" && got[0] != "new") {
				t.Fatalf("scan lost a key that always existed: %q", got)
			}
		})
	}
}
