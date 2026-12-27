package server

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

// TestMGetConsistentWithConcurrentMSet verifies that MGET reads from a single
// snapshot and never observes a partial state of concurrent MSET updates that
// toggle a group of keys together.
func TestMGetConsistentWithConcurrentMSet(t *testing.T) {
	ts := startServer(t, Config{})

	const (
		nKeys   = 24
		readers = 6
		writes  = 400
	)

	keys := make([]string, nKeys)
	for i := range nKeys {
		keys[i] = fmt.Sprintf("mget-k-%02d", i)
	}

	// Seed initial consistent state so every key starts at "A".
	seedArgs := make([]string, 0, 1+2*nKeys)
	seedArgs = append(seedArgs, "MSET")
	for _, k := range keys {
		seedArgs = append(seedArgs, k, "A")
	}
	if got := dial(t, ts.addr).do(seedArgs...); got != "OK" {
		t.Fatalf("seed MSET = %s, want OK", got)
	}

	mgetCmd := resp.AppendCommand(nil, append([]string{"MGET"}, keys...)...)

	var done atomic.Bool
	var wg sync.WaitGroup

	// Writer flips all keys together between unique generation values.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer done.Store(true)
		c := dial(t, ts.addr)
		args := make([]string, 1+2*nKeys)
		args[0] = "MSET"
		for round := range writes {
			val := fmt.Sprintf("gen-%d", round)
			for i, k := range keys {
				args[1+2*i] = k
				args[2+2*i] = val
			}
			reps := c.exchange(resp.AppendCommand(nil, args...), 1)
			if len(reps) != 1 || reps[0].Str != "OK" {
				t.Errorf("MSET round %d failed: %v", round, reps)
				return
			}
		}
	}()

	// Readers continuously issue MGET and assert all returned values match.
	var totalReads atomic.Int64
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := dial(t, ts.addr)
			for !done.Load() {
				reps := c.exchange(mgetCmd, 1)
				if len(reps) != 1 {
					return
				}
				arr := reps[0].Array
				if len(arr) != nKeys {
					t.Errorf("MGET returned %d elements, want %d", len(arr), nKeys)
					return
				}
				first := arr[0]
				if first.Null {
					t.Errorf("MGET observed unexpected nil for key 0")
					return
				}
				for i := 1; i < len(arr); i++ {
					if arr[i].Null || arr[i].Str != first.Str {
						t.Errorf("MGET observed torn MSET: key 0=%q, key %d=%q (null=%v)",
							first.Str, i, arr[i].Str, arr[i].Null)
						return
					}
				}
				totalReads.Add(1)
			}
		}()
	}

	wg.Wait()
	if totalReads.Load() == 0 {
		t.Fatal("expected readers to complete at least one MGET")
	}
}

// TestExistsConsistentWithConcurrentMSetAndDel verifies that EXISTS (and MGET)
// read from a single snapshot and never observe a subset of keys while a
// concurrent writer atomically creates all keys via MSET and deletes all keys
// via DEL.
func TestExistsConsistentWithConcurrentMSetAndDel(t *testing.T) {
	ts := startServer(t, Config{})

	const (
		nKeys   = 24
		readers = 6
		rounds  = 300
	)

	keys := make([]string, nKeys)
	for i := range nKeys {
		keys[i] = fmt.Sprintf("exists-k-%02d", i)
	}

	msetArgs := make([]string, 0, 1+2*nKeys)
	msetArgs = append(msetArgs, "MSET")
	for _, k := range keys {
		msetArgs = append(msetArgs, k, "present")
	}
	msetCmd := resp.AppendCommand(nil, msetArgs...)
	delCmd := resp.AppendCommand(nil, append([]string{"DEL"}, keys...)...)
	existsCmd := resp.AppendCommand(nil, append([]string{"EXISTS"}, keys...)...)
	mgetCmd := resp.AppendCommand(nil, append([]string{"MGET"}, keys...)...)

	var done atomic.Bool
	var wg sync.WaitGroup

	// Writer toggles all keys between all-present (MSET) and all-absent (DEL).
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer done.Store(true)
		c := dial(t, ts.addr)
		for range rounds {
			if reps := c.exchange(msetCmd, 1); len(reps) != 1 || reps[0].Str != "OK" {
				t.Errorf("MSET failed: %v", reps)
				return
			}
			if reps := c.exchange(delCmd, 1); len(reps) != 1 || reps[0].Int != nKeys {
				t.Errorf("DEL failed: %v", reps)
				return
			}
		}
	}()

	var totalExists, totalMGet atomic.Int64
	for r := range readers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c := dial(t, ts.addr)
			for !done.Load() {
				if id%2 == 0 {
					reps := c.exchange(existsCmd, 1)
					if len(reps) != 1 {
						return
					}
					if n := reps[0].Int; n != 0 && n != nKeys {
						t.Errorf("EXISTS observed partial state: %d of %d keys exist", n, nKeys)
						return
					}
					totalExists.Add(1)
				} else {
					reps := c.exchange(mgetCmd, 1)
					if len(reps) != 1 {
						return
					}
					arr := reps[0].Array
					if len(arr) != nKeys {
						t.Errorf("MGET len = %d, want %d", len(arr), nKeys)
						return
					}
					present := 0
					for _, el := range arr {
						if !el.Null {
							present++
						}
					}
					if present != 0 && present != nKeys {
						t.Errorf("MGET observed partial presence: %d of %d keys present", present, nKeys)
						return
					}
					totalMGet.Add(1)
				}
			}
		}(r)
	}

	wg.Wait()
	if totalExists.Load() == 0 || totalMGet.Load() == 0 {
		t.Fatalf("expected concurrent reads (exists=%d, mget=%d)", totalExists.Load(), totalMGet.Load())
	}
}

// TestMGetAndExistsOnClosedDB verifies that errors from NewSnapshot are
// surfaced cleanly as Redis errors.
func TestMGetAndExistsOnClosedDB(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	if err := ts.db.Close(); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"MGET", "a", "b"}, {"EXISTS", "a", "b"}} {
		got := c.do(args...)
		if !strings.HasPrefix(got, "ERR(ERR ") || !strings.Contains(got, taukv.ErrClosed.Error()) {
			t.Errorf("%v on closed DB = %s, want ERR containing %q", args, got, taukv.ErrClosed)
		}
	}
}
