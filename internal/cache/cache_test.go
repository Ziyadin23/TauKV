package cache

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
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

func TestNewAutoShards(t *testing.T) {
	cases := []struct {
		capacity   int64
		wantShards int
	}{
		{30, 1},
		{1000, 1},
		{2*minShardCapacity - 1, 1},
		{2 * minShardCapacity, 2},
		{4 * minShardCapacity, 4},
		{8 * minShardCapacity, 8},
		{1 << 20, 64},  // 1 MiB -> 64 shards of 16 KiB
		{8 << 20, 64},  // 8 MiB -> 64 shards of 128 KiB
		{64 << 20, 64}, // 64 MiB -> 64 shards of 1 MiB
	}
	for _, tc := range cases {
		c := New(tc.capacity)
		if c == nil {
			t.Fatalf("New(%d) returned nil", tc.capacity)
		}
		if len(c.shards) != tc.wantShards {
			t.Errorf("New(%d) shards = %d, want %d", tc.capacity, len(c.shards), tc.wantShards)
		}
		var sum int64
		for i := range c.shards {
			sum += c.shards[i].capacity
		}
		if sum != tc.capacity {
			t.Errorf("New(%d) total shard capacity = %d, want %d", tc.capacity, sum, tc.capacity)
		}
	}
}

func TestNewShardedNormalizationAndCapacity(t *testing.T) {
	cases := []struct {
		requested int
		want      int
	}{
		{-10, 1},
		{0, 1},
		{1, 1},
		{2, 2},
		{3, 4},
		{4, 4},
		{5, 8},
		{63, 64},
		{64, 64},
		{65, 128},
		{200, 256},
		{256, 256},
		{1024, 256},
	}
	for _, tc := range cases {
		const capacity = int64(1000)
		c := NewSharded(capacity, tc.requested)
		if len(c.shards) != tc.want {
			t.Errorf("NewSharded(%d, %d) shards = %d, want %d", capacity, tc.requested, len(c.shards), tc.want)
		}
		if c.shardMask != uint64(tc.want-1) {
			t.Errorf("NewSharded(%d, %d) mask = %d, want %d", capacity, tc.requested, c.shardMask, tc.want-1)
		}
		var sum int64
		base := capacity / int64(tc.want)
		rem := capacity % int64(tc.want)
		for i := range c.shards {
			wantCap := base
			if int64(i) < rem {
				wantCap++
			}
			if c.shards[i].capacity != wantCap {
				t.Errorf("shard %d cap = %d, want %d", i, c.shards[i].capacity, wantCap)
			}
			sum += c.shards[i].capacity
		}
		if sum != capacity {
			t.Errorf("sum of shard capacities = %d, want %d", sum, capacity)
		}
	}

	// Capacity smaller than shard count: first remainder shards get 1 byte, rest get 0.
	tiny := NewSharded(2, 4)
	for i := 0; i < 4; i++ {
		want := int64(0)
		if i < 2 {
			want = 1
		}
		if tiny.shards[i].capacity != want {
			t.Fatalf("tiny shard %d cap = %d, want %d", i, tiny.shards[i].capacity, want)
		}
	}
	// Find a key landing in a zero-capacity shard and verify even empty values are not stored.
	for off := uint64(0); off < 1000; off++ {
		k := Key{FileNum: 1, Offset: off}
		if tiny.shardFor(k).capacity == 0 {
			tiny.Put(k, []byte{})
			if _, ok := tiny.Get(k); ok {
				t.Fatal("zero-capacity shard must not store empty entry")
			}
			break
		}
	}
}

func TestShardedEvictionPerShard(t *testing.T) {
	// 16 shards, each with capacity 30.
	c := NewSharded(16*30, 16)

	// Collect 4 keys that hash to shard 0 and 1 key that hashes to a different shard.
	var sameShard []Key
	var otherShard Key
	foundOther := false
	for off := uint64(0); len(sameShard) < 4 || !foundOther; off += 4096 {
		k := Key{FileNum: 7, Offset: off}
		idx := hashKey(k) & c.shardMask
		if idx == 0 && len(sameShard) < 4 {
			sameShard = append(sameShard, k)
		} else if idx != 0 && !foundOther {
			otherShard = k
			foundOther = true
		}
	}

	c.Put(otherShard, make([]byte, 30))
	c.Put(sameShard[0], []byte("0000000000"))
	c.Put(sameShard[1], []byte("1111111111"))
	c.Put(sameShard[2], []byte("2222222222"))

	// Touch sameShard[0] so sameShard[1] becomes LRU in shard 0.
	if v, ok := c.Get(sameShard[0]); !ok || string(v) != "0000000000" {
		t.Fatalf("expected hit for sameShard[0], got %q, %v", v, ok)
	}

	// Inserting sameShard[3] must evict sameShard[1] from shard 0 only.
	c.Put(sameShard[3], []byte("3333333333"))
	if _, ok := c.Get(sameShard[1]); ok {
		t.Fatal("sameShard[1] should have been evicted")
	}
	for _, k := range []Key{sameShard[0], sameShard[2], sameShard[3], otherShard} {
		if _, ok := c.Get(k); !ok {
			t.Fatalf("key %v unexpectedly evicted", k)
		}
	}
	if c.Size() != 60 {
		t.Fatalf("size = %d, want 60", c.Size())
	}
}

func TestShardedSizeNeverExceedsCapacity(t *testing.T) {
	const capacity = int64(1003) // not divisible by 16
	c := NewSharded(capacity, 16)
	for i := 0; i < 5000; i++ {
		k := Key{FileNum: uint64(i % 5), Offset: uint64(i * 4096)}
		valSize := (i % 70) + 1
		c.Put(k, make([]byte, valSize))
		if sz := c.Size(); sz > capacity {
			t.Fatalf("after put %d: size %d exceeds capacity %d", i, sz, capacity)
		}
	}
	for i := range c.shards {
		if c.shards[i].used > c.shards[i].capacity {
			t.Fatalf("shard %d used %d > capacity %d", i, c.shards[i].used, c.shards[i].capacity)
		}
	}
}

func TestShardedUniformDistribution(t *testing.T) {
	const (
		numShards = 64
		numKeys   = 64000
		expected  = numKeys / numShards  // 1000 per shard
		minCount  = expected * 85 / 100  // 850
		maxCount  = expected * 115 / 100 // 1150
	)
	patterns := []struct {
		name string
		key  func(i int) Key
	}{
		{
			name: "sequential_4KiB_offsets_single_file",
			key:  func(i int) Key { return Key{FileNum: 1, Offset: uint64(i) * 4096} },
		},
		{
			name: "sequential_step1_offsets_single_file",
			key:  func(i int) Key { return Key{FileNum: 42, Offset: uint64(i)} },
		},
		{
			name: "sequential_filenums_offset0",
			key:  func(i int) Key { return Key{FileNum: uint64(i), Offset: 0} },
		},
		{
			name: "equal_filenum_and_offset",
			key:  func(i int) Key { return Key{FileNum: uint64(i), Offset: uint64(i)} },
		},
	}

	mask := uint64(numShards - 1)
	for _, p := range patterns {
		t.Run(p.name, func(t *testing.T) {
			var counts [numShards]int
			for i := 0; i < numKeys; i++ {
				idx := hashKey(p.key(i)) & mask
				counts[idx]++
			}
			for shardIdx, n := range counts {
				if n < minCount || n > maxCount {
					t.Errorf("shard %d got %d keys, outside [%d, %d] (expected ~%d)",
						shardIdx, n, minCount, maxCount, expected)
				}
			}
		})
	}
}

func TestShardedReplaceExistingKey(t *testing.T) {
	c := NewSharded(8*30, 8)
	// Find two keys in the same shard.
	k1 := Key{FileNum: 1, Offset: 0}
	target := hashKey(k1) & c.shardMask
	var k2 Key
	for off := uint64(1); ; off++ {
		cand := Key{FileNum: 1, Offset: off}
		if hashKey(cand)&c.shardMask == target {
			k2 = cand
			break
		}
	}

	c.Put(k1, bytes.Repeat([]byte("a"), 15))
	c.Put(k2, bytes.Repeat([]byte("b"), 15))
	if c.Size() != 30 {
		t.Fatalf("size = %d, want 30", c.Size())
	}

	// Replace k1 with a larger value (20 bytes): k2 (15 bytes) must be evicted.
	vLarge := bytes.Repeat([]byte("c"), 20)
	c.Put(k1, vLarge)
	if v, ok := c.Get(k1); !ok || !bytes.Equal(v, vLarge) {
		t.Fatalf("expected updated value for k1, got %q, %v", v, ok)
	}
	if _, ok := c.Get(k2); ok {
		t.Fatal("k2 should have been evicted after k1 grew")
	}
	if c.Size() != 20 {
		t.Fatalf("size = %d, want 20", c.Size())
	}

	// Replace k1 with a smaller value (5 bytes): size must shrink cleanly.
	vSmall := []byte("small")
	c.Put(k1, vSmall)
	if v, ok := c.Get(k1); !ok || !bytes.Equal(v, vSmall) {
		t.Fatalf("expected smaller value for k1, got %q, %v", v, ok)
	}
	if c.Size() != 5 {
		t.Fatalf("size = %d, want 5", c.Size())
	}
}

func TestShardedOversizedEntry(t *testing.T) {
	// Total capacity 320, 16 shards -> 20 bytes per shard.
	c := NewSharded(320, 16)
	k := Key{FileNum: 1, Offset: 4096}

	// Entry of 25 bytes is < total capacity (320) but > shard capacity (20): must be ignored.
	c.Put(k, make([]byte, 25))
	if _, ok := c.Get(k); ok {
		t.Fatal("entry larger than shard capacity must not be cached")
	}
	if c.Size() != 0 {
		t.Fatalf("size = %d, want 0", c.Size())
	}

	// Insert a valid 10-byte entry, then attempt an oversized replacement: existing entry remains.
	orig := []byte("0123456789")
	c.Put(k, orig)
	c.Put(k, make([]byte, 21))
	if v, ok := c.Get(k); !ok || !bytes.Equal(v, orig) {
		t.Fatalf("oversized put must leave existing entry intact; got %q, %v", v, ok)
	}
	if c.Size() != 10 {
		t.Fatalf("size = %d, want 10", c.Size())
	}
}

func TestZeroAndNegativeCapacity(t *testing.T) {
	caches := []*Cache{
		New(0),
		New(-1),
		New(-1024),
		NewSharded(0, 16),
		NewSharded(-50, 8),
		{}, // zero-value Cache struct
	}
	for i, c := range caches {
		k := Key{FileNum: 1, Offset: 0}
		c.Put(k, []byte("hello"))
		c.Put(k, []byte{})
		if _, ok := c.Get(k); ok {
			t.Errorf("case %d: disabled cache must miss", i)
		}
		if sz := c.Size(); sz != 0 {
			t.Errorf("case %d: Size() = %d, want 0", i, sz)
		}
		if h, m := c.Stats(); h != 0 || m != 0 {
			t.Errorf("case %d: Stats() = (%d, %d), want (0, 0)", i, h, m)
		}
	}
}

func TestShardedConcurrentAccess(t *testing.T) {
	const capacity = int64(64 << 10) // 64 KiB across 64 shards (1 KiB/shard)
	c := NewSharded(capacity, 64)

	var wg sync.WaitGroup
	const goroutines = 16
	const ops = 4000
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				k := Key{FileNum: uint64(id % 4), Offset: uint64((i % 256) * 4096)}
				want := fmt.Sprintf("f%d:o%d", k.FileNum, k.Offset)
				if v, ok := c.Get(k); ok && string(v) != want {
					t.Errorf("wrong value for %v: got %q, want %q", k, v, want)
					return
				}
				c.Put(k, []byte(want))
				if i%200 == 0 {
					if sz := c.Size(); sz > capacity {
						t.Errorf("size %d exceeds capacity %d", sz, capacity)
						return
					}
					c.Stats()
				}
			}
		}(g)
	}
	wg.Wait()

	if sz := c.Size(); sz > capacity {
		t.Fatalf("final size %d exceeds capacity %d", sz, capacity)
	}
	hits, misses := c.Stats()
	if hits == 0 || misses == 0 {
		t.Fatalf("expected non-zero hits and misses, got hits=%d misses=%d", hits, misses)
	}
}

func BenchmarkCacheParallel(b *testing.B) {
	const (
		numKeys   = 4096
		blockSize = 4096
		capacity  = int64(numKeys * blockSize * 2) // 32 MiB: ample per-shard headroom so all keys stay resident
	)
	keys := make([]Key, numKeys)
	val := make([]byte, blockSize)
	for i := range keys {
		keys[i] = Key{FileNum: uint64(i%8 + 1), Offset: uint64(i) * blockSize}
	}

	for _, numShards := range []int{1, 64} {
		b.Run(fmt.Sprintf("shards=%d/read_only", numShards), func(b *testing.B) {
			c := NewSharded(capacity, numShards)
			for _, k := range keys {
				c.Put(k, val)
			}
			var counter atomic.Uint64
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				// Per-worker independent index avoids atomic contention in the benchmark harness.
				idx := counter.Add(1) * 997
				for pb.Next() {
					idx++
					if _, ok := c.Get(keys[idx&(numKeys-1)]); !ok {
						b.Fatal("unexpected cache miss")
					}
				}
			})
		})

		b.Run(fmt.Sprintf("shards=%d/mixed_90r_10w", numShards), func(b *testing.B) {
			c := NewSharded(capacity, numShards)
			for _, k := range keys {
				c.Put(k, val)
			}
			var counter atomic.Uint64
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				idx := counter.Add(1) * 997
				for pb.Next() {
					idx++
					k := keys[idx&(numKeys-1)]
					if idx%10 == 0 {
						c.Put(k, val)
					} else {
						c.Get(k)
					}
				}
			})
		})
	}
}
