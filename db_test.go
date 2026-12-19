package taukv

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func openTest(t testing.TB, dir string, opts *Options) *DB {
	t.Helper()
	if opts == nil {
		opts = &Options{Sync: SyncOff}
	}
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

func mustGet(t testing.TB, db *DB, key string) string {
	t.Helper()
	v, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return string(v)
}

func mustNotFound(t testing.TB, db *DB, key string) {
	t.Helper()
	if v, err := db.Get([]byte(key)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(%q) = %q, %v; want ErrNotFound", key, v, err)
	}
}

func TestPutGetDelete(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()

	mustNotFound(t, db, "a")
	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, db, "a"); got != "1" {
		t.Fatalf("got %q", got)
	}
	if err := db.Put([]byte("a"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, db, "a"); got != "2" {
		t.Fatalf("overwrite: got %q", got)
	}
	if err := db.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	mustNotFound(t, db, "a")
	if err := db.Delete([]byte("never-existed")); err != nil {
		t.Fatal(err)
	}

	// Empty keys and values are allowed.
	if err := db.Put([]byte{}, []byte{}); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get(nil); err != nil || len(v) != 0 {
		t.Fatalf("empty key: %q %v", v, err)
	}
}

func TestGetReturnsCopy(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()
	db.Put([]byte("k"), []byte("value"))
	v, _ := db.Get([]byte("k"))
	v[0] = 'X'
	if got := mustGet(t, db, "k"); got != "value" {
		t.Fatalf("Get must return a copy, got %q", got)
	}
}

func TestSizeLimits(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()
	if err := db.Put(make([]byte, MaxKeySize+1), nil); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("got %v", err)
	}
	if err := db.Delete(make([]byte, MaxKeySize+1)); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("got %v", err)
	}
	if err := db.Put([]byte("k"), make([]byte, MaxValueSize+1)); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("got %v", err)
	}
}

func TestBatch(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()
	db.Put([]byte("gone"), []byte("x"))

	var b Batch
	b.Put([]byte("a"), []byte("1"))
	b.Put([]byte("b"), []byte("2"))
	b.Delete([]byte("gone"))
	b.Put([]byte("a"), []byte("3")) // later op in the same batch wins
	if b.Len() != 4 {
		t.Fatalf("Len = %d", b.Len())
	}
	if err := db.Write(&b); err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, db, "a"); got != "3" {
		t.Fatalf("a = %q", got)
	}
	if got := mustGet(t, db, "b"); got != "2" {
		t.Fatalf("b = %q", got)
	}
	mustNotFound(t, db, "gone")

	b.Reset()
	if b.Len() != 0 {
		t.Fatal("Reset must empty the batch")
	}
	if err := db.Write(&b); err != nil {
		t.Fatal("empty batch must be a no-op")
	}
}

func TestClosed(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal("second Close must succeed")
	}
	if err := db.Put([]byte("a"), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put after Close: %v", err)
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close: %v", err)
	}
}

func TestLockPreventsSecondOpen(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, nil)
	defer db.Close()
	if _, err := Open(dir, nil); err == nil {
		t.Fatal("second Open of the same directory must fail")
	}
}

func TestRecovery(t *testing.T) {
	for _, mode := range []SyncMode{SyncAlways, SyncBatch, SyncOff} {
		t.Run(mode.String(), func(t *testing.T) {
			dir := t.TempDir()
			db := openTest(t, dir, &Options{Sync: mode})
			for i := 0; i < 500; i++ {
				db.Put(fmt.Appendf(nil, "k%03d", i), fmt.Appendf(nil, "v%d", i))
			}
			for i := 0; i < 500; i += 2 {
				db.Delete(fmt.Appendf(nil, "k%03d", i))
			}
			db.Close()

			// Reopen twice to make sure multiple logs replay in order.
			for round := 0; round < 2; round++ {
				db = openTest(t, dir, &Options{Sync: mode})
				for i := 0; i < 500; i++ {
					k := fmt.Sprintf("k%03d", i)
					if i%2 == 0 {
						mustNotFound(t, db, k)
					} else if got := mustGet(t, db, k); got != fmt.Sprintf("v%d", i) {
						t.Fatalf("%s = %q", k, got)
					}
				}
				db.Put([]byte("after"), []byte(fmt.Sprint(round)))
				db.Close()
			}
			db = openTest(t, dir, &Options{Sync: mode})
			defer db.Close()
			if got := mustGet(t, db, "after"); got != "1" {
				t.Fatalf("after = %q", got)
			}
		})
	}
}

func logFiles(t *testing.T, dir string) []string {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	return m
}

// TestRecoveryTornTail cuts the newest log at every byte offset inside its
// last record and checks that Open succeeds and keeps the earlier writes.
func TestRecoveryTornTail(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, nil)
	db.Put([]byte("first"), []byte("1"))
	db.Put([]byte("second"), []byte("2"))
	db.Close()
	logs := logFiles(t, dir)
	path := logs[len(logs)-1]
	full, _ := os.ReadFile(path)
	lastLen := 12 + batchHeaderLen + 1 + 1 + len("second") + 1 + 1

	for cut := len(full) - lastLen; cut < len(full); cut++ {
		work := t.TempDir()
		os.WriteFile(filepath.Join(work, filepath.Base(path)), full[:cut], 0o644)
		db := openTest(t, work, nil)
		if got := mustGet(t, db, "first"); got != "1" {
			t.Fatalf("cut %d: first = %q", cut, got)
		}
		mustNotFound(t, db, "second")
		// The database keeps working, and a second reopen still succeeds.
		db.Put([]byte("third"), []byte("3"))
		db.Close()
		db = openTest(t, work, nil)
		if got := mustGet(t, db, "third"); got != "3" {
			t.Fatalf("cut %d: third = %q", cut, got)
		}
		db.Close()
	}
}

func TestRecoveryCorruptionReported(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, nil)
	for i := 0; i < 10; i++ {
		db.Put(fmt.Appendf(nil, "k%d", i), bytes.Repeat([]byte("v"), 50))
	}
	db.Close()
	path := logFiles(t, dir)[0]
	data, _ := os.ReadFile(path)
	data[20] ^= 0xff // inside the first record's payload
	os.WriteFile(path, data, 0o644)
	if _, err := Open(dir, nil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("want ErrCorruption, got %v", err)
	}
}

func TestConcurrentReadWrite(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	defer db.Close()
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				k := fmt.Appendf(nil, "w%d-%d", w, i)
				if err := db.Put(k, k); err != nil {
					t.Error(err)
					return
				}
				if v, err := db.Get(k); err != nil || !bytes.Equal(v, k) {
					t.Errorf("read own write %s: %q %v", k, v, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// TestCloseReportsBackgroundError checks that Close returns the sticky error
// of a failed background task, and nil otherwise.
func TestCloseReportsBackgroundError(t *testing.T) {
	db := openTest(t, t.TempDir(), nil)
	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("clean Close: %v", err)
	}

	boom := errors.New("injected flush failure")
	db = openTest(t, t.TempDir(), nil)
	db.setBgErr(boom)
	if err := db.Close(); !errors.Is(err, boom) {
		t.Fatalf("Close = %v, want %v", err, boom)
	}

	db = openTest(t, t.TempDir(), nil)
	db.setBgErr(errCompactionAborted)
	if err := db.Close(); err != nil {
		t.Fatalf("shutdown sentinel leaked: %v", err)
	}
}
