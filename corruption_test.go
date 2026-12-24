package taukv

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// copyDir copies the regular files of src into a new temporary directory.
func copyDir(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() == lockFileName {
			continue
		}
		in, err := os.Open(filepath.Join(src, e.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue // an obsolete file, deleted while we copied
		}
		if err != nil {
			t.Fatal(err)
		}
		out, err := os.Create(filepath.Join(dst, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(out, in)
		in.Close()
		out.Close()
	}
	return dst
}

func flipByte(t *testing.T, path string, r *rand.Rand) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	off := r.IntN(len(data))
	data[off] ^= byte(1 + r.IntN(255))
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return off
}

// TestWALCorruption flips random bytes in the WAL. Open must either report
// ErrCorruption, or recover exactly all records or all but the last one
// (damage to the final record looks like a torn write). No other state, and
// in particular no damaged value, may appear.
func TestWALCorruption(t *testing.T) {
	src := t.TempDir()
	db := openTest(t, src, nil)
	var states []model // states[i] = contents after i records
	m := model{}
	states = append(states, maps.Clone(m))
	for i := 0; i < 40; i++ {
		k, v := fmt.Sprintf("k%02d", i%25), fmt.Sprintf("value-%d-%s", i, make([]byte, i))
		if i%7 == 6 {
			db.Delete([]byte(k))
			delete(m, k)
		} else {
			db.Put([]byte(k), []byte(v))
			m[k] = v
		}
		states = append(states, maps.Clone(m))
	}
	db.Close()

	r := rand.New(rand.NewPCG(31, 32))
	var detected, tornTail int
	for trial := 0; trial < 300; trial++ {
		dir := copyDir(t, src)
		off := flipByte(t, logFiles(t, dir)[0], r)
		db, err := Open(dir, nil)
		if err != nil {
			if !errors.Is(err, ErrCorruption) {
				t.Fatalf("trial %d (offset %d): error %v does not wrap ErrCorruption", trial, off, err)
			}
			detected++
			continue
		}
		got := model{}
		for _, kv := range scanAll(t, db, nil, nil) {
			got[kv[0]] = kv[1]
		}
		db.Close()
		switch {
		case maps.Equal(got, states[40]):
			t.Fatalf("trial %d (offset %d): flipped byte had no effect", trial, off)
		case maps.Equal(got, states[39]):
			tornTail++
		default:
			t.Fatalf("trial %d (offset %d): recovered an unexpected state", trial, off)
		}
	}
	t.Logf("WAL flips: %d reported as corruption, %d dropped as torn final record", detected, tornTail)
}

// buildTables creates a database whose data lives in several SSTables.
func buildTables(t *testing.T) (string, model) {
	t.Helper()
	dir := t.TempDir()
	opts := smallOpts()
	db := openTest(t, dir, opts)
	m := model{}
	for i := 0; i < 3000; i++ {
		k, v := fmt.Sprintf("key-%05d", i), fmt.Sprintf("val-%d", i)
		db.Put([]byte(k), []byte(v))
		m[k] = v
	}
	db.Close()
	db = openTest(t, dir, opts) // flushes the remaining memtable
	db.Close()
	if len(logFiles(t, dir)) != 1 || len(tableFiles(t, dir)) < 3 {
		t.Fatal("expected all data in tables")
	}
	return dir, m
}

// TestSSTableCorruption flips random bytes in SSTables. Either Open reports
// ErrCorruption (footer, index or filter damaged), or every read returns the
// correct value or ErrCorruption, and a full scan reports ErrCorruption.
func TestSSTableCorruption(t *testing.T) {
	src, m := buildTables(t)
	r := rand.New(rand.NewPCG(41, 42))
	var atOpen, atRead int
	for trial := 0; trial < 200; trial++ {
		dir := copyDir(t, src)
		tables := tableFiles(t, dir)
		victim := tables[r.IntN(len(tables))]
		off := flipByte(t, victim, r)
		db, err := Open(dir, smallOpts())
		if err != nil {
			if !errors.Is(err, ErrCorruption) {
				t.Fatalf("trial %d: Open error %v does not wrap ErrCorruption", trial, err)
			}
			atOpen++
			continue
		}
		readErrs := 0
		for k, want := range m {
			got, err := db.Get([]byte(k))
			if err != nil {
				if !errors.Is(err, ErrCorruption) {
					t.Fatalf("trial %d: Get(%s) error %v", trial, k, err)
				}
				readErrs++
				continue
			}
			if string(got) != want {
				t.Fatalf("trial %d (%s offset %d): Get(%s) returned %q, want %q",
					trial, filepath.Base(victim), off, k, got, want)
			}
		}
		it := db.Scan(nil, nil)
		for it.Next() {
			if want := m[string(it.Key())]; string(it.Value()) != want {
				t.Fatalf("trial %d: Scan returned %s=%q, want %q", trial, it.Key(), it.Value(), want)
			}
		}
		scanErr := it.Err()
		it.Close()
		db.Close()
		if !errors.Is(scanErr, ErrCorruption) {
			t.Fatalf("trial %d (%s offset %d): full scan did not report corruption (err %v)",
				trial, filepath.Base(victim), off, scanErr)
		}
		if readErrs == 0 {
			// Filters and indexes are verified at Open, so the damage is in
			// a data block, and the lookup of any key in that block reads it.
			t.Fatalf("trial %d (%s offset %d): no Get reported corruption", trial, filepath.Base(victim), off)
		}
		atRead++
	}
	t.Logf("SSTable flips: %d detected at Open, %d detected on read", atOpen, atRead)
}

func TestManifestCorruption(t *testing.T) {
	src, _ := buildTables(t)
	r := rand.New(rand.NewPCG(51, 52))
	for trial := 0; trial < 50; trial++ {
		dir := copyDir(t, src)
		flipByte(t, filepath.Join(dir, "MANIFEST"), r)
		if _, err := Open(dir, nil); !errors.Is(err, ErrCorruption) {
			t.Fatalf("trial %d: want ErrCorruption, got %v", trial, err)
		}
	}
}

func TestMissingTable(t *testing.T) {
	dir, _ := buildTables(t)
	os.Remove(tableFiles(t, dir)[0])
	if _, err := Open(dir, nil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("want ErrCorruption, got %v", err)
	}
}

// TestCompactionStopsOnCorruption damages a table and lets compaction read
// it: the error must become sticky and be returned to writers.
func TestCompactionStopsOnCorruption(t *testing.T) {
	dir, _ := buildTables(t)
	victim := tableFiles(t, dir)[0]
	data, _ := os.ReadFile(victim)
	data[10] ^= 0xff // inside the first data block
	os.WriteFile(victim, data, 0o644)

	opts := smallOpts()
	opts.DisableCompaction = false
	opts.L0CompactionTrigger = 2
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	deadline := time.Now().Add(10 * time.Second)
	for {
		// Writing the first key as well makes each new L0 file overlap the
		// existing tables, so compaction has to read them.
		err := db.Put([]byte("key-00000"), []byte("y"))
		if err == nil {
			err = db.Put([]byte("x"), []byte("y"))
		}
		if err != nil {
			if !errors.Is(err, ErrCorruption) {
				t.Fatalf("want ErrCorruption, got %v", err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("compaction did not report the corruption")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Reads keep working for undamaged data.
	if _, err := db.Get([]byte("key-02999")); err != nil && !errors.Is(err, ErrCorruption) {
		t.Fatal(err)
	}
}

// TestMissingManifest removes the manifest of a database with tables. Open
// must refuse instead of treating the directory as fresh and deleting them.
func TestMissingManifest(t *testing.T) {
	dir, _ := buildTables(t)
	before := tableFiles(t, dir)
	if err := os.Remove(filepath.Join(dir, "MANIFEST")); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, nil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("want ErrCorruption, got %v", err)
	}
	if after := tableFiles(t, dir); len(after) != len(before) {
		t.Fatalf("tables were deleted: %d before, %d after", len(before), len(after))
	}
}
