// Package cache implements an LRU cache of SSTable blocks bounded by total
// size in bytes.
package cache

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// Key identifies a block: the file it belongs to and its offset in the file.
type Key struct {
	FileNum uint64
	Offset  uint64
}

type entry struct {
	key   Key
	value []byte
}

// Cache is a thread-safe LRU cache. A nil *Cache is a valid, disabled cache.
type Cache struct {
	mu       sync.Mutex
	capacity int64
	used     int64
	ll       *list.List // front = most recently used
	items    map[Key]*list.Element

	hits   atomic.Int64
	misses atomic.Int64
}

// New returns a cache holding at most capacity bytes of values.
func New(capacity int64) *Cache {
	return &Cache{capacity: capacity, ll: list.New(), items: make(map[Key]*list.Element)}
}

// Get returns the cached value for k. The value must not be modified.
func (c *Cache) Get(k Key) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[k]; ok {
		c.ll.MoveToFront(e)
		c.hits.Add(1)
		return e.Value.(*entry).value, true
	}
	c.misses.Add(1)
	return nil, false
}

// Put inserts or replaces the value for k, evicting least recently used
// entries as needed. Values larger than the whole cache are not stored.
func (c *Cache) Put(k Key, v []byte) {
	if c == nil || int64(len(v)) > c.capacity {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[k]; ok {
		c.used += int64(len(v)) - int64(len(e.Value.(*entry).value))
		e.Value.(*entry).value = v
		c.ll.MoveToFront(e)
	} else {
		c.items[k] = c.ll.PushFront(&entry{key: k, value: v})
		c.used += int64(len(v))
	}
	for c.used > c.capacity {
		e := c.ll.Back()
		ent := e.Value.(*entry)
		c.ll.Remove(e)
		delete(c.items, ent.key)
		c.used -= int64(len(ent.value))
	}
}

// Stats returns the number of hits and misses so far.
func (c *Cache) Stats() (hits, misses int64) {
	if c == nil {
		return 0, 0
	}
	return c.hits.Load(), c.misses.Load()
}

// Size returns the bytes currently cached.
func (c *Cache) Size() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}
