package memtable

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
)

func collect(s *SkipList) [][]byte {
	var keys [][]byte
	it := s.NewIterator()
	for it.First(); it.Valid(); it.Next() {
		keys = append(keys, it.Key())
	}
	return keys
}

func TestSkipListEmpty(t *testing.T) {
	s := NewSkipList(bytes.Compare)
	it := s.NewIterator()
	it.First()
	if it.Valid() {
		t.Fatal("empty list iterator must be invalid")
	}
	it.SeekGE([]byte("a"))
	if it.Valid() {
		t.Fatal("seek in empty list must be invalid")
	}
}

func TestSkipListSortedAndSeek(t *testing.T) {
	s := NewSkipList(bytes.Compare)
	r := rand.New(rand.NewPCG(1, 2))
	want := map[string]string{}
	for i := 0; i < 2000; i++ {
		k := fmt.Sprintf("key-%06d", r.IntN(100000))
		if _, ok := want[k]; ok {
			continue
		}
		v := fmt.Sprintf("v%d", i)
		want[k] = v
		s.Insert([]byte(k), []byte(v))
	}
	keys := collect(s)
	if len(keys) != len(want) || s.Len() != int64(len(want)) {
		t.Fatalf("got %d keys, want %d", len(keys), len(want))
	}
	if !slices.IsSortedFunc(keys, bytes.Compare) {
		t.Fatal("keys not sorted")
	}
	sorted := make([]string, 0, len(want))
	for k := range want {
		sorted = append(sorted, k)
	}
	slices.Sort(sorted)
	for i := 0; i < 500; i++ {
		target := fmt.Sprintf("key-%06d", r.IntN(100001))
		it := s.NewIterator()
		it.SeekGE([]byte(target))
		idx, _ := slices.BinarySearch(sorted, target)
		if idx == len(sorted) {
			if it.Valid() {
				t.Fatalf("seek %q: expected end, got %q", target, it.Key())
			}
			continue
		}
		if !it.Valid() || string(it.Key()) != sorted[idx] {
			t.Fatalf("seek %q: want %q", target, sorted[idx])
		}
		if string(it.Value()) != want[sorted[idx]] {
			t.Fatalf("seek %q: wrong value", target)
		}
	}
}

// TestSkipListConcurrentReaders runs one writer and several readers; the race
// detector checks the lock-free publication, and readers check ordering.
func TestSkipListConcurrentReaders(t *testing.T) {
	s := NewSkipList(bytes.Compare)
	const n = 5000
	var wg sync.WaitGroup
	done := make(chan struct{})
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				var prev []byte
				it := s.NewIterator()
				for it.First(); it.Valid(); it.Next() {
					if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
						t.Errorf("out of order: %q then %q", prev, it.Key())
						return
					}
					prev = it.Key()
				}
			}
		}()
	}
	r := rand.New(rand.NewPCG(3, 4))
	for _, i := range r.Perm(n) {
		s.Insert(fmt.Appendf(nil, "%08d", i), nil)
	}
	close(done)
	wg.Wait()
	if got := len(collect(s)); got != n {
		t.Fatalf("got %d keys, want %d", got, n)
	}
}

// FuzzSkipList inserts keys taken from the fuzz input and checks the list
// against a sorted, de-duplicated model.
func FuzzSkipList(f *testing.F) {
	f.Add([]byte("hello world foo bar"), byte(3))
	f.Add([]byte{0, 0, 1, 255, 254, 7}, byte(1))
	f.Fuzz(func(t *testing.T, data []byte, width byte) {
		w := int(width%8) + 1
		s := NewSkipList(bytes.Compare)
		seen := map[string]bool{}
		var model []string
		for i := 0; i+w <= len(data); i += w {
			k := string(data[i : i+w])
			if seen[k] {
				continue
			}
			seen[k] = true
			model = append(model, k)
			s.Insert([]byte(k), []byte(k))
		}
		slices.Sort(model)
		got := collect(s)
		if len(got) != len(model) {
			t.Fatalf("len %d, want %d", len(got), len(model))
		}
		for i := range got {
			if string(got[i]) != model[i] {
				t.Fatalf("index %d: %q, want %q", i, got[i], model[i])
			}
		}
		// Seek to every model key and to a key just past it.
		for _, k := range model {
			it := s.NewIterator()
			it.SeekGE([]byte(k))
			if !it.Valid() || string(it.Key()) != k || string(it.Value()) != k {
				t.Fatalf("seek %q failed", k)
			}
			it.SeekGE([]byte(k + "\x00"))
			idx, _ := slices.BinarySearch(model, k+"\x00")
			if idx == len(model) {
				if it.Valid() {
					t.Fatalf("seek past %q: expected end", k)
				}
			} else if !it.Valid() || string(it.Key()) != model[idx] {
				t.Fatalf("seek past %q: want %q", k, model[idx])
			}
		}
	})
}
