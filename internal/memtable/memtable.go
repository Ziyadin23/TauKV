package memtable

import (
	"bytes"

	"github.com/Ziyadin23/TauKV/internal/base"
)

// Memtable is a skip list keyed by internal key. It keeps every version of a
// key; readers pick the newest version visible at their snapshot.
type Memtable struct {
	list *SkipList
}

// New returns an empty memtable.
func New() *Memtable {
	return &Memtable{list: NewSkipList(base.CompareInternal)}
}

// Add inserts an entry. key and value are copied. Calls must be serialised.
func (m *Memtable) Add(seq uint64, kind base.Kind, key, value []byte) {
	// One allocation holds both the internal key and the value.
	buf := make([]byte, 0, len(key)+base.TrailerLen+len(value))
	buf = base.MakeInternalKey(buf, key, seq, kind)
	ikey := buf[:len(buf):len(buf)]
	buf = append(buf, value...)
	m.list.Insert(ikey, buf[len(ikey):])
}

// Get returns the newest entry for key with sequence number <= seq.
// found is false when the memtable holds no such entry.
func (m *Memtable) Get(key []byte, seq uint64) (value []byte, kind base.Kind, found bool) {
	it := m.list.NewIterator()
	it.SeekGE(base.SearchKey(key, seq))
	if !it.Valid() || !bytes.Equal(base.UserKey(it.Key()), key) {
		return nil, 0, false
	}
	_, kind = base.DecodeTrailer(it.Key())
	return it.Value(), kind, true
}

// ApproximateSize returns the memory used by keys and values, plus a fixed
// estimate of per-entry overhead.
func (m *Memtable) ApproximateSize() int64 {
	const perEntryOverhead = 64
	return m.list.Bytes() + m.list.Len()*perEntryOverhead
}

// Len returns the number of entries (all versions).
func (m *Memtable) Len() int64 { return m.list.Len() }

// Empty reports whether the memtable holds no entries.
func (m *Memtable) Empty() bool { return m.list.Len() == 0 }

// NewIterator returns an iterator over all entries in internal key order.
func (m *Memtable) NewIterator() *Iterator { return m.list.NewIterator() }
