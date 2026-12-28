// Package cache implements a sharded LRU cache of SSTable blocks bounded by
// total size in bytes.
package cache

import (
	"sync"
	"sync/atomic"
)

const (
	defaultMaxShards = 64
	maxShards        = 256
	minShardCapacity = 128 << 10 // 128 KiB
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
	mu     sync.Mutex
	head   *entry // most recently used
	tail   *entry // least recently used
	items  map[Key]*entry
	hits   int64
	misses int64
	_      [cacheLineSize]byte // prevent false sharing between adjacent shards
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

// Cache is a thread-safe sharded LRU cache. The shards divide the keys, to
// spread lock contention, but share the capacity, so that a value may be as
// large as the whole cache. A nil *Cache is a valid, disabled cache.
type Cache struct {
	shards    []shard
	shardMask uint64
	capacity  int64
	_         [cacheLineSize]byte // Get reads the fields above, Put writes used
	// used is the size of all values, including those that are about to be
	// inserted. It exceeds capacity only while Put makes room.
	used atomic.Int64
}

// New returns a cache holding at most capacity bytes of values. It chooses a
// power-of-2 shard count up to 64 such that there are at least 128 KiB for each
// shard, or a single shard for smaller capacities. A non-positive capacity
// returns a nil (disabled) cache.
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
// in numShards shards. numShards is normalized to a power of 2 in [1, 256]. A
// non-positive capacity returns a nil (disabled) cache.
func NewSharded(capacity int64, numShards int) *Cache {
	if capacity <= 0 {
		return nil
	}
	n := normalizeShards(numShards)
	shards := make([]shard, n)
	for i := range shards {
		shards[i].items = make(map[Key]*entry)
	}
	return &Cache{
		shards:    shards,
		shardMask: uint64(n - 1),
		capacity:  capacity,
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

func (c *Cache) shardIndex(k Key) uint64 {
	if c.shardMask == 0 {
		return 0
	}
	return hashKey(k) & c.shardMask
}

// Get returns the cached value for k. The value must not be modified.
func (c *Cache) Get(k Key) ([]byte, bool) {
	if c == nil || len(c.shards) == 0 {
		return nil, false
	}
	s := &c.shards[c.shardIndex(k)]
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

// Put inserts or replaces the value for k. To make room it evicts the least
// recently used values of the shard of k, then those of the other shards.
// Values larger than the whole cache are not stored.
func (c *Cache) Put(k Key, v []byte) {
	if c == nil || len(c.shards) == 0 {
		return
	}
	size := int64(len(v))
	if size > c.capacity {
		return
	}
	i := c.shardIndex(k)
	s := &c.shards[i]

	s.mu.Lock()
	if e, ok := s.items[k]; ok {
		if len(e.value) == len(v) { // most likely the same block, read twice
			e.value = v
			s.moveToFront(e)
			s.mu.Unlock()
			return
		}
		c.drop(s, e)
	}
	s.mu.Unlock()

	// Reserve the space first, so that the values held never exceed capacity.
	if c.used.Add(size) > c.capacity && !c.makeRoom(i) {
		c.used.Add(-size)
		return
	}
	s.mu.Lock()
	if e, ok := s.items[k]; ok { // inserted by another goroutine meanwhile
		c.drop(s, e)
	}
	e := &entry{key: k, value: v}
	s.pushFront(e)
	s.items[k] = e
	s.mu.Unlock()
}

// drop removes e from s and releases its space. Requires s.mu.
func (c *Cache) drop(s *shard, e *entry) {
	s.remove(e)
	delete(s.items, e.key)
	c.used.Add(-int64(len(e.value)))
}

// makeRoom evicts values, from shard first onwards, until used is within
// capacity. It returns false if all shards are empty and it still is not,
// because other calls of Put have reserved the space.
func (c *Cache) makeRoom(first uint64) bool {
	for n := range uint64(len(c.shards)) {
		s := &c.shards[(first+n)&c.shardMask]
		s.mu.Lock()
		for s.tail != nil && c.used.Load() > c.capacity {
			c.drop(s, s.tail)
		}
		s.mu.Unlock()
		if c.used.Load() <= c.capacity {
			return true
		}
	}
	return false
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
	return c.used.Load()
}
