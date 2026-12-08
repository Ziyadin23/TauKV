// Package memtable implements the in-memory write buffer of TauKV: a skip
// list ordered by internal key.
package memtable

import (
	"math/rand/v2"
	"sync/atomic"
)

const (
	maxHeight = 12
	// branching is the inverse probability of growing a node by one level.
	branching = 4
)

type node struct {
	key   []byte
	value []byte
	next  []atomic.Pointer[node]
}

// SkipList is a sorted map from keys to values.
//
// It allows one writer and any number of concurrent readers without locks:
// nodes are never removed or changed after insertion, and links are published
// with atomic stores, so a reader always sees fully initialised nodes. Callers
// must serialise calls to Insert.
type SkipList struct {
	cmp    func(a, b []byte) int
	head   *node
	height atomic.Int32
	rnd    *rand.Rand // used only by the writer
	bytes  atomic.Int64
	count  atomic.Int64
}

// NewSkipList returns an empty skip list ordered by cmp.
func NewSkipList(cmp func(a, b []byte) int) *SkipList {
	s := &SkipList{
		cmp:  cmp,
		head: &node{next: make([]atomic.Pointer[node], maxHeight)},
		rnd:  rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
	}
	s.height.Store(1)
	return s
}

func (s *SkipList) randomHeight() int {
	h := 1
	for h < maxHeight && s.rnd.IntN(branching) == 0 {
		h++
	}
	return h
}

// findGreaterOrEqual returns the first node whose key is >= key. If prev is
// not nil, it is filled with the last node before key at every level.
func (s *SkipList) findGreaterOrEqual(key []byte, prev *[maxHeight]*node) *node {
	x := s.head
	level := int(s.height.Load()) - 1
	for {
		next := x.next[level].Load()
		if next != nil && s.cmp(next.key, key) < 0 {
			x = next
			continue
		}
		if prev != nil {
			prev[level] = x
		}
		if level == 0 {
			return next
		}
		level--
	}
}

// Insert adds key with value. The skip list keeps the slices; the caller must
// not modify them afterwards. Keys should be unique; inserting an equal key
// places the new entry before the existing one.
func (s *SkipList) Insert(key, value []byte) {
	var prev [maxHeight]*node
	s.findGreaterOrEqual(key, &prev)

	h := s.randomHeight()
	if cur := int(s.height.Load()); h > cur {
		for i := cur; i < h; i++ {
			prev[i] = s.head
		}
		// Readers that see the new height before the links exist simply
		// find nil at the new levels and move down.
		s.height.Store(int32(h))
	}

	n := &node{key: key, value: value, next: make([]atomic.Pointer[node], h)}
	for i := 0; i < h; i++ {
		n.next[i].Store(prev[i].next[i].Load())
		prev[i].next[i].Store(n)
	}
	s.bytes.Add(int64(len(key) + len(value)))
	s.count.Add(1)
}

// Bytes returns the total size of keys and values inserted.
func (s *SkipList) Bytes() int64 { return s.bytes.Load() }

// Len returns the number of entries.
func (s *SkipList) Len() int64 { return s.count.Load() }

// Iterator walks a skip list in key order. It is safe to use while the list
// is being written to; entries inserted after the iterator is positioned may
// or may not be seen.
type Iterator struct {
	list *SkipList
	n    *node
}

// NewIterator returns an unpositioned iterator.
func (s *SkipList) NewIterator() *Iterator { return &Iterator{list: s} }

// Valid reports whether the iterator is positioned at an entry.
func (it *Iterator) Valid() bool { return it.n != nil }

// Key returns the current key. Only valid when Valid() is true.
func (it *Iterator) Key() []byte { return it.n.key }

// Value returns the current value. Only valid when Valid() is true.
func (it *Iterator) Value() []byte { return it.n.value }

// First moves to the first entry.
func (it *Iterator) First() { it.n = it.list.head.next[0].Load() }

// SeekGE moves to the first entry whose key is >= key.
func (it *Iterator) SeekGE(key []byte) { it.n = it.list.findGreaterOrEqual(key, nil) }

// Next moves to the next entry.
func (it *Iterator) Next() { it.n = it.n.next[0].Load() }

// Err always returns nil; it lets Iterator satisfy TauKV's internal iterator
// interface.
func (it *Iterator) Err() error { return nil }
