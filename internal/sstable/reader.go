package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"sort"
	"sync/atomic"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/bloom"
	"github.com/Ziyadin23/TauKV/internal/cache"
)

// Stats counts table reads. One Stats value may be shared by many readers.
type Stats struct {
	// BlockReads counts data blocks read from disk (block cache misses).
	BlockReads atomic.Int64
	// BloomNegatives counts point lookups skipped because the Bloom filter
	// said the key is definitely absent.
	BloomNegatives atomic.Int64
	// BloomPositives counts point lookups where the filter said "maybe".
	BloomPositives atomic.Int64
}

// Reader reads an SSTable. It is safe for concurrent use.
type Reader struct {
	ra      io.ReaderAt
	closer  io.Closer
	fileNum uint64
	index   []indexEntry
	filter  []byte
	entries uint64
	cache   *cache.Cache
	stats   *Stats
}

// Open opens the table at path and loads its index and filter, verifying
// their checksums. fileNum identifies the file in the block cache. cache and
// stats may be nil.
func Open(path string, fileNum uint64, c *cache.Cache, stats *Stats) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	r, err := NewReader(f, fi.Size(), fileNum, c, stats)
	if err != nil {
		f.Close()
		return nil, err
	}
	r.closer = f
	return r, nil
}

// NewReader reads a table of the given size from ra. Close does nothing for
// readers created this way.
func NewReader(ra io.ReaderAt, fileSize int64, fileNum uint64, c *cache.Cache, stats *Stats) (*Reader, error) {
	if stats == nil {
		stats = new(Stats)
	}
	size := uint64(fileSize)
	if fileSize < footerLen {
		return nil, base.Corruptf("sstable: file too short (%d bytes)", size)
	}
	fb := make([]byte, footerLen)
	if _, err := ra.ReadAt(fb, int64(size-footerLen)); err != nil {
		return nil, err
	}
	ft, err := decodeFooter(fb, size)
	if err != nil {
		return nil, err
	}
	r := &Reader{ra: ra, fileNum: fileNum, entries: ft.entries, cache: c, stats: stats}
	if r.filter, err = r.readRaw(ft.filter); err != nil {
		return nil, err
	}
	if len(r.filter) == 0 {
		r.filter = nil
	}
	ib, err := r.readRaw(ft.index)
	if err != nil {
		return nil, err
	}
	if r.index, err = decodeIndex(ib, ft.filter.offset); err != nil {
		return nil, err
	}
	if len(r.index) == 0 {
		return nil, base.Corruptf("sstable: table has no data blocks")
	}
	return r, nil
}

// readRaw reads a block and its checksum from disk and verifies it.
func (r *Reader) readRaw(h handle) ([]byte, error) {
	buf := make([]byte, h.size+blockTrailerLen)
	if _, err := r.ra.ReadAt(buf, int64(h.offset)); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, base.Corruptf("sstable %06d: block at %d truncated", r.fileNum, h.offset)
		}
		return nil, err
	}
	contents := buf[:h.size]
	if checksum(contents) != binary.LittleEndian.Uint32(buf[h.size:]) {
		return nil, base.Corruptf("sstable %06d: block checksum mismatch at offset %d", r.fileNum, h.offset)
	}
	return contents, nil
}

// readBlock returns a data block, from the cache if possible.
func (r *Reader) readBlock(i int) ([]byte, error) {
	h := r.index[i].block
	key := cache.Key{FileNum: r.fileNum, Offset: h.offset}
	if b, ok := r.cache.Get(key); ok {
		return b, nil
	}
	b, err := r.readRaw(h)
	if err != nil {
		return nil, err
	}
	r.stats.BlockReads.Add(1)
	r.cache.Put(key, b)
	return b, nil
}

// findBlock returns the index of the first block whose last key is >= ikey,
// or len(r.index) if there is none.
func (r *Reader) findBlock(ikey []byte) int {
	return sort.Search(len(r.index), func(i int) bool {
		return base.CompareInternal(r.index[i].lastKey, ikey) >= 0
	})
}

// MayContain reports whether the Bloom filter allows ukey to be present.
func (r *Reader) MayContain(ukey []byte) bool {
	return r.filter == nil || bloom.MayContain(r.filter, ukey)
}

// Get returns the newest entry for ukey with sequence number <= seq. The
// returned value aliases cached data and must not be modified.
func (r *Reader) Get(ukey []byte, seq uint64) (value []byte, kind base.Kind, found bool, err error) {
	if r.filter != nil {
		if !bloom.MayContain(r.filter, ukey) {
			r.stats.BloomNegatives.Add(1)
			return nil, 0, false, nil
		}
		r.stats.BloomPositives.Add(1)
	}
	target := base.SearchKey(ukey, seq)
	it := r.NewIterator()
	it.SeekGE(target)
	if err := it.Err(); err != nil {
		return nil, 0, false, err
	}
	if !it.Valid() || !bytes.Equal(base.UserKey(it.Key()), ukey) {
		return nil, 0, false, nil
	}
	_, kind = base.DecodeTrailer(it.Key())
	return it.Value(), kind, true, nil
}

// Entries returns the number of entries in the table.
func (r *Reader) Entries() uint64 { return r.entries }

// Close closes the underlying file.
func (r *Reader) Close() error {
	if r.closer == nil {
		return nil
	}
	return r.closer.Close()
}

// Iterator iterates over the entries of a table in internal key order. It is
// not safe for concurrent use, but many iterators may share a Reader.
type Iterator struct {
	r        *Reader
	blockIdx int
	block    []byte
	pos      int // offset of the next entry in block
	key      []byte
	value    []byte
	valid    bool
	err      error
}

// NewIterator returns an unpositioned iterator.
func (r *Reader) NewIterator() *Iterator { return &Iterator{r: r} }

// loadBlock positions the iterator before the first entry of block i.
func (it *Iterator) loadBlock(i int) bool {
	it.valid = false
	if i >= len(it.r.index) {
		it.blockIdx = len(it.r.index)
		return false
	}
	b, err := it.r.readBlock(i)
	if err != nil {
		it.err = err
		return false
	}
	it.blockIdx, it.block, it.pos = i, b, 0
	return true
}

// advance decodes the next entry, moving to following blocks as needed.
func (it *Iterator) advance() {
	for it.err == nil {
		if it.pos < len(it.block) {
			k, v, n, err := decodeEntry(it.block[it.pos:])
			if err != nil {
				it.err = err
				it.valid = false
				return
			}
			it.key, it.value, it.pos, it.valid = k, v, it.pos+n, true
			return
		}
		if !it.loadBlock(it.blockIdx + 1) {
			return
		}
	}
	it.valid = false
}

// First moves to the first entry.
func (it *Iterator) First() {
	if it.err != nil || !it.loadBlock(0) {
		return
	}
	it.advance()
}

// SeekGE moves to the first entry whose internal key is >= ikey.
func (it *Iterator) SeekGE(ikey []byte) {
	if it.err != nil || !it.loadBlock(it.r.findBlock(ikey)) {
		return
	}
	for it.advance(); it.valid && base.CompareInternal(it.key, ikey) < 0; it.advance() {
	}
}

// Next moves to the next entry.
func (it *Iterator) Next() {
	if it.valid {
		it.advance()
	}
}

// Valid reports whether the iterator is at an entry. After it becomes false,
// check Err.
func (it *Iterator) Valid() bool { return it.valid }

// Key returns the current internal key.
func (it *Iterator) Key() []byte { return it.key }

// Value returns the current value. It aliases cached data.
func (it *Iterator) Value() []byte { return it.value }

// Err returns the first error encountered, typically a corruption error.
func (it *Iterator) Err() error { return it.err }
