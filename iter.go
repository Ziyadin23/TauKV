package taukv

import (
	"bytes"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/iterator"
	"github.com/Ziyadin23/TauKV/internal/sstable"
)

// Iterator is a range scan over a consistent snapshot of the database.
//
//	it := db.Scan(start, end)
//	defer it.Close()
//	for it.Next() {
//		use(it.Key(), it.Value())
//	}
//	if err := it.Err(); err != nil { ... }
//
// An Iterator is not safe for concurrent use.
type Iterator struct {
	merged  *iterator.Merging
	v       *version
	seq     uint64
	now     clock // fixed when the iterator is made
	start   []byte
	end     []byte
	started bool
	key     []byte
	value   []byte
	err     error
	closed  bool
}

// Scan returns an iterator over keys in [start, end) in ascending order. A
// nil start begins at the first key; a nil end runs to the last key. The
// iterator sees the database as of the call to Scan: later writes are not
// visible, and it skips the keys that had expired by then, not those that
// expire afterwards. It must be closed.
func (db *DB) Scan(start, end []byte) *Iterator {
	st, err := db.captureReadState()
	if err != nil {
		return &Iterator{err: err, closed: true}
	}
	now := clock{db: db}
	now.millis()
	return newIterator(st, now, start, end)
}

// newIterator builds an Iterator over st as of now. It takes ownership of the
// caller's reference on st.v.
func newIterator(st readState, now clock, start, end []byte) *Iterator {
	var lastIncl []byte // tables are filtered by an inclusive upper bound
	if end != nil {
		lastIncl = end
	}
	iters := []iterator.Iterator{st.mem.NewIterator()}
	for i := len(st.frozen) - 1; i >= 0; i-- {
		iters = append(iters, st.frozen[i].mem.NewIterator())
	}
	for i := len(st.v.levels[0]) - 1; i >= 0; i-- {
		if f := st.v.levels[0][i]; f.overlaps(start, lastIncl) {
			iters = append(iters, f.reader.NewIterator())
		}
	}
	for level := 1; level < numLevels; level++ {
		var files []*fileMeta
		for _, f := range st.v.levels[level] {
			if f.overlaps(start, lastIncl) {
				files = append(files, f)
			}
		}
		if len(files) > 0 {
			iters = append(iters, &levelIter{files: files})
		}
	}
	return &Iterator{
		now:    now,
		merged: iterator.NewMerging(iters...),
		v:      st.v,
		seq:    st.seq,
		start:  bytes.Clone(start),
		end:    bytes.Clone(end),
	}
}

// Next advances to the next key and reports whether there is one. When it
// returns false, check Err.
func (it *Iterator) Next() bool {
	if it.err != nil || it.closed {
		return false
	}
	m := it.merged
	if !it.started {
		it.started = true
		if it.start != nil {
			m.SeekGE(base.SearchKey(it.start, base.MaxSeq))
		} else {
			m.First()
		}
	} else {
		it.skipVersions(it.key)
	}
	for m.Valid() {
		ikey := m.Key()
		seq, kind := base.DecodeTrailer(ikey)
		if seq > it.seq { // written after the snapshot
			m.Next()
			continue
		}
		ukey := base.UserKey(ikey)
		if it.end != nil && bytes.Compare(ukey, it.end) >= 0 {
			break
		}
		// This is the newest visible version of ukey.
		it.key = append(it.key[:0], ukey...)
		value, _, err := resolve(kind, m.Value(), &it.now)
		if err == ErrNotFound { // deleted or expired
			it.skipVersions(it.key)
			continue
		}
		if err != nil {
			it.err = err
			return false
		}
		it.value = value
		return true
	}
	if err := m.Err(); err != nil {
		it.err = err
	}
	return false
}

// skipVersions moves past all remaining entries for ukey.
func (it *Iterator) skipVersions(ukey []byte) {
	m := it.merged
	for m.Next(); m.Valid() && bytes.Equal(base.UserKey(m.Key()), ukey); m.Next() {
	}
}

// Key returns the current key. It is valid until the next call to Next.
func (it *Iterator) Key() []byte { return it.key }

// Value returns the current value. It is valid until the next call to Next
// and must not be modified.
func (it *Iterator) Value() []byte { return it.value }

// Err returns the error, if any, that stopped the iteration.
func (it *Iterator) Err() error { return it.err }

// Close releases the iterator's snapshot. It is safe to call more than once.
func (it *Iterator) Close() error {
	if !it.closed {
		it.closed = true
		it.v.unref()
	}
	return nil
}

// levelIter concatenates the tables of a sorted, non-overlapping level,
// opening table iterators lazily.
type levelIter struct {
	files []*fileMeta
	idx   int
	cur   *sstable.Iterator
	err   error
}

func (l *levelIter) open(i int) {
	l.idx, l.cur = i, nil
	if i < len(l.files) {
		l.cur = l.files[i].reader.NewIterator()
	}
}

// skipExhausted moves to following files while the current one is exhausted.
func (l *levelIter) skipExhausted() {
	for l.cur != nil && !l.cur.Valid() {
		if err := l.cur.Err(); err != nil {
			l.err = err
			return
		}
		l.open(l.idx + 1)
		if l.cur != nil {
			l.cur.First()
		}
	}
}

func (l *levelIter) First() {
	l.err = nil
	l.open(0)
	if l.cur != nil {
		l.cur.First()
	}
	l.skipExhausted()
}

func (l *levelIter) SeekGE(ikey []byte) {
	l.err = nil
	i := 0
	for i < len(l.files) && base.CompareInternal(l.files[i].largest, ikey) < 0 {
		i++
	}
	l.open(i)
	if l.cur != nil {
		l.cur.SeekGE(ikey)
	}
	l.skipExhausted()
}

func (l *levelIter) Next() {
	if l.Valid() {
		l.cur.Next()
		l.skipExhausted()
	}
}

func (l *levelIter) Valid() bool   { return l.err == nil && l.cur != nil && l.cur.Valid() }
func (l *levelIter) Key() []byte   { return l.cur.Key() }
func (l *levelIter) Value() []byte { return l.cur.Value() }
func (l *levelIter) Err() error    { return l.err }
