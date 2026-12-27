// Package cache implements a sharded LRU cache of SSTable blocks bounded by
// total size in bytes.
package cache

import "sync"

const (
	defaultMaxShards = 64
	maxShards        = 256
	minShardCapacity = 16 << 10 // 16 KiB
	cacheLineSize    = 64
)

// Key identifies a block: the file it belongs to and its offset in the file.
type Key struct {
	FileNum uint64
	Offset  uint64
}

type entry struct {
	key        Key
	value      []byte
	prev, next *entry
}

type shard struct {
	mu       sync.Mutex
	capacity int64
	used     int64
	head     *entry // most recently used
	tail     *entry // least recently used
	items    map[Key]*entry
	hits     int64
	misses   int64
	_        [cacheLineSize]byte // prevent false sharing between adjacent shards
}

func (s *shard) pushFront(e *entry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	} else {
		s.tail = e
	}
	s.head = e
}

func (s *shard) remove(e *entry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (s *shard) moveToFront(e *entry) {
	if s.head == e {
		return
	}
	s.remove(e)
	s.pushFront(e)
}

// Cache is a thread-safe sharded LRU cache. A nil *Cache is a valid, disabled
// cache.
type Cache struct {
	shards    []shard
	shardMask uint64
}

// New returns a cache holding at most capacity bytes of values. It chooses a
// power-of-2 shard count up to 64 such that each shard gets at least 16 KiB,
// falling back to a single shard for smaller capacities. A non-positive
// capacity returns a nil (disabled) cache.
func New(capacity int64) *Cache {
	if capacity <= 0 {
		return nil
	}
	numShards := 1
	for numShards < defaultMaxShards && capacity/int64(numShards*2) >= minShardCapacity {
		numShards *= 2
	}
	return NewSharded(capacity, numShards)
}

// NewSharded returns a sharded cache holding at most capacity bytes of values
// across numShards shards. numShards is normalized to a power of 2 in
// [1, 256]. A non-positive capacity returns a nil (disabled) cache.
func NewSharded(capacity int64, numShards int) *Cache {
	if capacity <= 0 {
		return nil
	}
	n := normalizeShards(numShards)
	shards := make([]shard, n)
	baseCap := capacity / int64(n)
	rem := capacity % int64(n)
	for i := range shards {
		capI := baseCap
		if int64(i) < rem {
			capI++
		}
		shards[i].capacity = capI
		shards[i].items = make(map[Key]*entry)
	}
	return &Cache{
		shards:    shards,
		shardMask: uint64(n - 1),
	}
}

func normalizeShards(n int) int {
	if n <= 1 {
		return 1
	}
	if n >= maxShards {
		return maxShards
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// hashKey mixes FileNum and Offset with a splitmix64-style finalizer so
// sequential or page-aligned offsets within one file spread evenly across low
// bits.
func hashKey(k Key) uint64 {
	h := k.FileNum*0x9e3779b97f4a7c15 ^ k.Offset*0x517cc1b727220a95
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func (c *Cache) shardFor(k Key) *shard {
	if c.shardMask == 0 {
		return &c.shards[0]
	}
	return &c.shards[hashKey(k)&c.shardMask]
}

// Get returns the cached value for k. The value must not be modified.
func (c *Cache) Get(k Key) ([]byte, bool) {
	if c == nil || len(c.shards) == 0 {
		return nil, false
	}
	s := c.shardFor(k)
	s.mu.Lock()
	if e, ok := s.items[k]; ok {
		s.moveToFront(e)
		s.hits++
		v := e.value
		s.mu.Unlock()
		return v, true
	}
	s.misses++
	s.mu.Unlock()
	return nil, false
}

// Put inserts or replaces the value for k, evicting least recently used
// entries in the target shard as needed. Values larger than the target shard's
// capacity are not stored.
func (c *Cache) Put(k Key, v []byte) {
	if c == nil || len(c.shards) == 0 {
		return
	}
	s := c.shardFor(k)
	vLen := int64(len(v))
	if s.capacity <= 0 || vLen > s.capacity {
		return
	}
	s.mu.Lock()
	if e, ok := s.items[k]; ok {
		s.used += vLen - int64(len(e.value))
		e.value = v
		s.moveToFront(e)
	} else {
		e = &entry{key: k, value: v}
		s.pushFront(e)
		s.items[k] = e
		s.used += vLen
	}
	for s.used > s.capacity {
		victim := s.tail
		s.remove(victim)
		delete(s.items, victim.key)
		s.used -= int64(len(victim.value))
	}
	s.mu.Unlock()
}

// Stats returns the number of hits and misses so far.
func (c *Cache) Stats() (hits, misses int64) {
	if c == nil {
		return 0, 0
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		hits += s.hits
		misses += s.misses
		s.mu.Unlock()
	}
	return hits, misses
}

// Size returns the bytes currently cached.
func (c *Cache) Size() int64 {
	if c == nil {
		return 0
	}
	var total int64
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		total += s.used
		s.mu.Unlock()
	}
	return total
}
