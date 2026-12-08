// Package iterator defines TauKV's internal iterator interface and the k-way
// merging iterator used by range scans and compaction.
package iterator

import (
	"container/heap"

	"github.com/Ziyadin23/TauKV/internal/base"
)

// Iterator walks entries in internal key order. When Valid returns false the
// iterator is exhausted or has failed; Err distinguishes the two.
type Iterator interface {
	First()
	SeekGE(ikey []byte)
	Next()
	Valid() bool
	Key() []byte
	Value() []byte
	Err() error
}

// Merging merges several iterators into one ordered stream. Entries with
// equal internal keys (which do not occur in TauKV, as sequence numbers are
// unique) are returned in input order.
type Merging struct {
	iters []Iterator
	h     mergeHeap
	err   error
}

// NewMerging returns an unpositioned merging iterator over iters.
func NewMerging(iters ...Iterator) *Merging {
	m := &Merging{iters: iters}
	m.h.iters = iters
	return m
}

// rebuild collects positioned children into the heap, recording the first
// child error.
func (m *Merging) rebuild() {
	m.h.idx = m.h.idx[:0]
	for i, it := range m.iters {
		if it.Valid() {
			m.h.idx = append(m.h.idx, i)
		} else if err := it.Err(); err != nil && m.err == nil {
			m.err = err
		}
	}
	heap.Init(&m.h)
}

// First moves every child to its first entry.
func (m *Merging) First() {
	for _, it := range m.iters {
		it.First()
	}
	m.rebuild()
}

// SeekGE moves every child to its first entry >= ikey.
func (m *Merging) SeekGE(ikey []byte) {
	for _, it := range m.iters {
		it.SeekGE(ikey)
	}
	m.rebuild()
}

// Next advances past the current entry.
func (m *Merging) Next() {
	if !m.Valid() {
		return
	}
	top := m.iters[m.h.idx[0]]
	top.Next()
	if top.Valid() {
		heap.Fix(&m.h, 0)
		return
	}
	if err := top.Err(); err != nil {
		m.err = err
	}
	heap.Pop(&m.h)
}

// Valid reports whether the iterator is at an entry. It is false after any
// child fails, so an error is never mistaken for the end of the data.
func (m *Merging) Valid() bool { return m.err == nil && len(m.h.idx) > 0 }

// Key returns the current internal key.
func (m *Merging) Key() []byte { return m.iters[m.h.idx[0]].Key() }

// Value returns the current value.
func (m *Merging) Value() []byte { return m.iters[m.h.idx[0]].Value() }

// Err returns the first error from any child.
func (m *Merging) Err() error { return m.err }

// mergeHeap is a min-heap of child indices ordered by their current key.
type mergeHeap struct {
	iters []Iterator
	idx   []int
}

func (h *mergeHeap) Len() int { return len(h.idx) }

func (h *mergeHeap) Less(i, j int) bool {
	a, b := h.idx[i], h.idx[j]
	if c := base.CompareInternal(h.iters[a].Key(), h.iters[b].Key()); c != 0 {
		return c < 0
	}
	return a < b
}

func (h *mergeHeap) Swap(i, j int) { h.idx[i], h.idx[j] = h.idx[j], h.idx[i] }

func (h *mergeHeap) Push(x any) { h.idx = append(h.idx, x.(int)) }

func (h *mergeHeap) Pop() any {
	n := len(h.idx)
	x := h.idx[n-1]
	h.idx = h.idx[:n-1]
	return x
}

// Slice is an iterator over an in-memory sorted list of entries. It is used
// in tests.
type Slice struct {
	Keys, Values [][]byte
	pos          int
	FailAt       int   // if > 0, the iterator fails when reaching this index
	Error        error // the error reported on failure
	err          error
}

func (s *Slice) check() {
	if s.FailAt > 0 && s.pos >= s.FailAt {
		s.err = s.Error
	}
}

// First implements Iterator.
func (s *Slice) First() { s.pos, s.err = 0, nil; s.check() }

// SeekGE implements Iterator.
func (s *Slice) SeekGE(ikey []byte) {
	s.pos, s.err = 0, nil
	for s.pos < len(s.Keys) && base.CompareInternal(s.Keys[s.pos], ikey) < 0 {
		s.pos++
	}
	s.check()
}

// Next implements Iterator.
func (s *Slice) Next() { s.pos++; s.check() }

// Valid implements Iterator.
func (s *Slice) Valid() bool { return s.err == nil && s.pos < len(s.Keys) }

// Key implements Iterator.
func (s *Slice) Key() []byte { return s.Keys[s.pos] }

// Value implements Iterator.
func (s *Slice) Value() []byte { return s.Values[s.pos] }

// Err implements Iterator.
func (s *Slice) Err() error { return s.err }
