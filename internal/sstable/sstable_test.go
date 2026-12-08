package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/cache"
)

type kv struct {
	key   []byte // internal key
	value []byte
}

// testEntries returns n keys "key-%06d" (even numbers only, so odd numbers
// are absent), each with two versions: seq 2i+2 set and seq 2i+1 set; every
// tenth key's newest version is a tombstone.
func testEntries(n int) []kv {
	var out []kv
	for i := 0; i < n; i++ {
		uk := fmt.Appendf(nil, "key-%06d", 2*i)
		newKind := base.KindSet
		if i%10 == 0 {
			newKind = base.KindDelete
		}
		var newVal []byte
		if newKind == base.KindSet {
			newVal = fmt.Appendf(nil, "new-%d", i)
		}
		out = append(out,
			kv{base.MakeInternalKey(nil, uk, uint64(2*i+2), newKind), newVal},
			kv{base.MakeInternalKey(nil, uk, uint64(2*i+1), base.KindSet), fmt.Appendf(nil, "old-%d", i)})
	}
	return out
}

func writeTable(t testing.TB, path string, entries []kv, opts WriterOptions) Meta {
	t.Helper()
	w, err := Create(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := w.Add(e.key, e.value); err != nil {
			t.Fatal(err)
		}
	}
	m, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestWriteReadIterate(t *testing.T) {
	for _, bits := range []int{0, 10} {
		t.Run(fmt.Sprintf("bloom=%d", bits), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "000001.sst")
			entries := testEntries(2000)
			meta := writeTable(t, path, entries, WriterOptions{BlockSize: 512, BloomBitsPerKey: bits})
			if meta.Entries != uint64(len(entries)) {
				t.Fatalf("entries %d", meta.Entries)
			}
			if !bytes.Equal(meta.Smallest, entries[0].key) || !bytes.Equal(meta.Largest, entries[len(entries)-1].key) {
				t.Fatal("bad smallest/largest")
			}
			if fi, _ := os.Stat(path); uint64(fi.Size()) != meta.Size {
				t.Fatalf("size %d, meta %d", fi.Size(), meta.Size)
			}
			stats := new(Stats)
			r, err := Open(path, 1, cache.New(1<<20), stats)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if len(r.index) < 10 {
				t.Fatalf("expected many blocks, got %d", len(r.index))
			}

			// Full scan returns every entry in order.
			it := r.NewIterator()
			i := 0
			for it.First(); it.Valid(); it.Next() {
				if !bytes.Equal(it.Key(), entries[i].key) || !bytes.Equal(it.Value(), entries[i].value) {
					t.Fatalf("entry %d mismatch", i)
				}
				i++
			}
			if it.Err() != nil || i != len(entries) {
				t.Fatalf("scanned %d entries, err %v", i, it.Err())
			}

			// Point lookups at different snapshots.
			for i := 0; i < 2000; i += 7 {
				uk := fmt.Appendf(nil, "key-%06d", 2*i)
				v, kind, found, err := r.Get(uk, base.MaxSeq)
				if err != nil || !found {
					t.Fatalf("Get %s: found=%v err=%v", uk, found, err)
				}
				if i%10 == 0 {
					if kind != base.KindDelete {
						t.Fatalf("Get %s: want tombstone", uk)
					}
				} else if string(v) != fmt.Sprintf("new-%d", i) {
					t.Fatalf("Get %s = %q", uk, v)
				}
				v, _, found, _ = r.Get(uk, uint64(2*i+1))
				if !found || string(v) != fmt.Sprintf("old-%d", i) {
					t.Fatalf("Get %s at old snapshot = %q", uk, v)
				}
				if _, _, found, _ = r.Get(uk, uint64(2*i)); found {
					t.Fatalf("Get %s before first version must miss", uk)
				}
				// Absent key between two present ones.
				if _, _, found, _ = r.Get(fmt.Appendf(nil, "key-%06d", 2*i+1), base.MaxSeq); found {
					t.Fatal("absent key found")
				}
			}
			if _, _, found, _ := r.Get([]byte("zzz"), base.MaxSeq); found {
				t.Fatal("key past end found")
			}
			if bits > 0 && stats.BloomNegatives.Load() == 0 {
				t.Fatal("expected Bloom filter to skip absent keys")
			}
			if bits == 0 && stats.BloomNegatives.Load() != 0 {
				t.Fatal("no filter, but Bloom negatives counted")
			}

			// SeekGE to every user key and between keys.
			for i := 0; i < 2000; i += 13 {
				it.SeekGE(base.SearchKey(fmt.Appendf(nil, "key-%06d", 2*i+1), base.MaxSeq))
				want := 2 * (i + 1) // two versions per key
				if i == 1999 {
					if it.Valid() {
						t.Fatal("seek past last key must be invalid")
					}
					continue
				}
				if !it.Valid() || !bytes.Equal(it.Key(), entries[want].key) {
					t.Fatalf("seek between keys %d", i)
				}
			}
		})
	}
}

func TestWriterRejectsBadInput(t *testing.T) {
	dir := t.TempDir()
	w, _ := Create(filepath.Join(dir, "a.sst"), WriterOptions{})
	k1 := base.MakeInternalKey(nil, []byte("b"), 1, base.KindSet)
	k0 := base.MakeInternalKey(nil, []byte("a"), 1, base.KindSet)
	if err := w.Add(k1, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Add(k0, nil); err == nil {
		t.Fatal("out-of-order key accepted")
	}
	if err := w.Add([]byte("x"), nil); err == nil {
		t.Fatal("invalid internal key accepted")
	}
	w.Abort()

	w, _ = Create(filepath.Join(dir, "empty.sst"), WriterOptions{})
	if _, err := w.Finish(); err == nil {
		t.Fatal("empty table accepted")
	}
	if _, err := os.Stat(filepath.Join(dir, "empty.sst")); !os.IsNotExist(err) {
		t.Fatal("failed table must be removed")
	}
}

// readAllEntries opens a table image and reads every entry.
func readAllEntries(data []byte) ([]kv, error) {
	r, err := NewReader(bytes.NewReader(data), int64(len(data)), 1, nil, nil)
	if err != nil {
		return nil, err
	}
	var out []kv
	it := r.NewIterator()
	for it.First(); it.Valid(); it.Next() {
		out = append(out, kv{append([]byte(nil), it.Key()...), append([]byte(nil), it.Value()...)})
	}
	return out, it.Err()
}

// TestCorruptionDetected flips one bit at every offset of a small table. Each
// flip must make either Open or the full scan fail with ErrCorruption.
func TestCorruptionDetected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.sst")
	writeTable(t, path, testEntries(60), WriterOptions{BlockSize: 256, BloomBitsPerKey: 10})
	orig, _ := os.ReadFile(path)
	if _, err := readAllEntries(orig); err != nil {
		t.Fatal(err)
	}
	for i := range orig {
		data := append([]byte(nil), orig...)
		data[i] ^= 1 << (i % 8)
		_, err := readAllEntries(data)
		if !errors.Is(err, base.ErrCorruption) {
			t.Fatalf("flip at offset %d of %d: err = %v, want corruption", i, len(orig), err)
		}
	}
	// Truncation is detected too.
	for _, n := range []int{0, 10, footerLen, len(orig) / 2, len(orig) - 1} {
		if _, err := readAllEntries(orig[:n]); !errors.Is(err, base.ErrCorruption) {
			t.Fatalf("truncated to %d: err = %v", n, err)
		}
	}
}

// FuzzReadTable feeds arbitrary bytes to the table reader. It must never
// panic, and any failure must be a corruption error.
func FuzzReadTable(f *testing.F) {
	path := filepath.Join(f.TempDir(), "seed.sst")
	writeTable(f, path, testEntries(20), WriterOptions{BlockSize: 128, BloomBitsPerKey: 10})
	seed, _ := os.ReadFile(path)
	f.Add(seed)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		entries, err := readAllEntries(data)
		if err != nil {
			if !errors.Is(err, base.ErrCorruption) {
				t.Fatalf("non-corruption error: %v", err)
			}
			return
		}
		for i := 1; i < len(entries); i++ {
			if base.CompareInternal(entries[i-1].key, entries[i].key) >= 0 {
				// Order is not covered by checksums inside a block, but a
				// table written by Writer is always ordered; a valid
				// checksum with unordered keys means a forged block.
				t.Skip("forged block with valid checksums")
			}
		}
	})
}
