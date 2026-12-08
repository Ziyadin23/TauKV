package cache

import (
	"fmt"
	"sync"
	"testing"
)

func TestLRUEviction(t *testing.T) {
	c := New(30)
	k := func(i int) Key { return Key{FileNum: 1, Offset: uint64(i)} }
	c.Put(k(1), make([]byte, 10))
	c.Put(k(2), make([]byte, 10))
	c.Put(k(3), make([]byte, 10))
	if _, ok := c.Get(k(1)); !ok { // 1 becomes most recently used
		t.Fatal("1 missing")
	}
	c.Put(k(4), make([]byte, 10)) // evicts 2, the least recently used
	if _, ok := c.Get(k(2)); ok {
		t.Fatal("2 should have been evicted")
	}
	for _, i := range []int{1, 3, 4} {
		if _, ok := c.Get(k(i)); !ok {
			t.Fatalf("%d missing", i)
		}
	}
	if c.Size() != 30 {
		t.Fatalf("size %d", c.Size())
	}
	c.Put(k(3), make([]byte, 20)) // replace grows the entry and evicts
	if c.Size() > 30 {
		t.Fatalf("size %d over capacity", c.Size())
	}
	c.Put(k(9), make([]byte, 31)) // larger than the cache: ignored
	if _, ok := c.Get(k(9)); ok {
		t.Fatal("oversized value must not be cached")
	}
	hits, misses := c.Stats()
	if hits == 0 || misses == 0 {
		t.Fatalf("hits=%d misses=%d", hits, misses)
	}
}

func TestNilCache(t *testing.T) {
	var c *Cache
	c.Put(Key{}, []byte("x"))
	if _, ok := c.Get(Key{}); ok {
		t.Fatal("nil cache must miss")
	}
	if h, m := c.Stats(); h != 0 || m != 0 || c.Size() != 0 {
		t.Fatal("nil cache stats must be zero")
	}
}

func TestConcurrentAccess(t *testing.T) {
	c := New(1000)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				k := Key{FileNum: uint64(g), Offset: uint64(i % 50)}
				if v, ok := c.Get(k); ok && string(v) != fmt.Sprint(k) {
					t.Errorf("wrong value for %v", k)
					return
				}
				c.Put(k, []byte(fmt.Sprint(k)))
			}
		}()
	}
	wg.Wait()
	if c.Size() > 1000 {
		t.Fatalf("size %d over capacity", c.Size())
	}
}
