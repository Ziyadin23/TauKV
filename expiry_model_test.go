package taukv

import (
	"fmt"
	"math/rand"
	"testing"
	"time"
)

// TestActiveExpiryModel runs random writes, expiries, deletions, clears, clock
// jumps and reopens against a model while active expiry works as often as it
// can. Rewriting tables in place must neither lose a live key nor bring back an
// older version of an expired or deleted one.
func TestActiveExpiryModel(t *testing.T) {
	for _, workers := range []int{1, 3} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			seed := time.Now().UnixNano()
			t.Logf("seed %d", seed)
			r := rand.New(rand.NewSource(seed))
			clk := newTestClock()
			opts := clk.options(&Options{
				Sync:                     SyncOff,
				MemtableSize:             16 << 10,
				BlockSize:                512,
				LevelSizeBase:            32 << 10,
				TargetFileSize:           8 << 10,
				L0CompactionTrigger:      3,
				MaxConcurrentCompactions: workers,
				ExpiryCheckInterval:      time.Millisecond,
			})
			dir := t.TempDir()
			db := openTest(t, dir, opts)
			defer func() { db.Close() }()

			type entry struct {
				value string
				at    time.Time
			}
			const keySpace = 1500
			live := map[string]entry{}
			var expiries int64
			check := func() {
				t.Helper()
				now := clk.now()
				want := map[string]string{}
				for k, e := range live {
					if e.at.IsZero() || !now.After(e.at) {
						want[k] = e.value
					}
				}
				got := scanAll(t, db, nil, nil)
				for _, kv := range got {
					if v, ok := want[kv[0]]; !ok || v != kv[1] {
						t.Fatalf("scan has %s = %q, want %q (present: %v)", kv[0], kv[1], v, ok)
					}
				}
				if len(got) != len(want) {
					t.Fatalf("scan has %d keys, want %d", len(got), len(want))
				}
				for range 200 {
					k := fmt.Sprintf("key-%05d", r.Intn(keySpace))
					if v, ok := want[k]; ok {
						if got := mustGet(t, db, k); got != v {
							t.Fatalf("%s = %q, want %q", k, got, v)
						}
					} else {
						mustNotFound(t, db, k)
					}
				}
			}
			for step := range 60 {
				var b Batch
				for i := range 300 {
					k := fmt.Sprintf("key-%05d", r.Intn(keySpace))
					switch p := r.Intn(10); {
					case p < 2:
						b.Delete([]byte(k))
						delete(live, k)
					default:
						e := entry{value: fmt.Sprintf("%d-%d-%0*d", step, i, r.Intn(100), 0)}
						if p < 7 {
							e.at = clk.in(int64(1 + r.Intn(5000)))
						}
						b.PutWithExpiry([]byte(k), []byte(e.value), e.at)
						live[k] = e
					}
				}
				if err := db.Write(&b); err != nil {
					t.Fatal(err)
				}
				clk.advance(int64(r.Intn(1500)))
				if r.Intn(3) == 0 {
					time.Sleep(3 * time.Millisecond)
				}
				switch r.Intn(15) {
				case 0:
					if err := db.Clear(); err != nil {
						t.Fatal(err)
					}
					clear(live)
				case 1:
					expiries += db.Stats().ExpiryCompactions
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
					db = openTest(t, dir, opts)
				case 2, 3, 4:
					check()
				}
			}
			waitForCompactions(t, db)
			check()
			checkLevels(t, db)
			clk.advance(10_000) // all that can expire does
			time.Sleep(20 * time.Millisecond)
			waitForCompactions(t, db)
			check()
			checkLevels(t, db)
			if expiries+db.Stats().ExpiryCompactions == 0 {
				t.Error("active expiry never ran")
			}
			checkNoLeaks(t, db, dir)
		})
	}
}
