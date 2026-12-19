package sstable

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"os"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/bloom"
	"github.com/Ziyadin23/TauKV/internal/fsutil"
)

// WriterOptions configures table construction.
type WriterOptions struct {
	// BlockSize is the target size of a data block in bytes.
	BlockSize int
	// BloomBitsPerKey is the Bloom filter size; <= 0 disables the filter.
	BloomBitsPerKey int
}

// writebackChunk is how many bytes are written between requests to start
// writeback.
const writebackChunk = 1 << 20

// Writer builds an SSTable. Keys must be added in strictly increasing
// internal key order.
type Writer struct {
	f    *os.File
	path string
	bw   *bufio.Writer
	opts WriterOptions

	offset   uint64
	started  uint64 // bytes before this offset have been handed to the kernel for writeback
	block    []byte
	lastKey  []byte
	index    []byte
	filter   *bloom.Builder
	lastUser []byte
	entries  uint64
	smallest []byte
	err      error
}

// Create starts a new table at path. The file must not exist.
func Create(path string, opts WriterOptions) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	w := &Writer{f: f, path: path, bw: bufio.NewWriterSize(f, 64<<10), opts: opts}
	if w.opts.BlockSize <= 0 {
		w.opts.BlockSize = 4 << 10
	}
	if opts.BloomBitsPerKey > 0 {
		w.filter = bloom.NewBuilder(opts.BloomBitsPerKey)
	}
	return w, nil
}

// Add appends an entry.
func (w *Writer) Add(ikey, value []byte) error {
	if w.err != nil {
		return w.err
	}
	if !base.ValidInternalKey(ikey) {
		return fmt.Errorf("sstable: invalid internal key %q", ikey)
	}
	if w.entries > 0 && base.CompareInternal(w.lastKey, ikey) >= 0 {
		return fmt.Errorf("sstable: keys added out of order")
	}
	if w.entries == 0 {
		w.smallest = append([]byte(nil), ikey...)
	}
	if ukey := base.UserKey(ikey); w.filter != nil && (w.entries == 0 || !bytes.Equal(ukey, w.lastUser)) {
		w.filter.Add(ukey)
		w.lastUser = append(w.lastUser[:0], ukey...)
	}
	w.block = appendEntry(w.block, ikey, value)
	w.lastKey = append(w.lastKey[:0], ikey...)
	w.entries++
	if len(w.block) >= w.opts.BlockSize {
		w.flushBlock()
	}
	return w.err
}

// writeBlock writes contents followed by its checksum and returns its handle.
func (w *Writer) writeBlock(contents []byte) handle {
	h := handle{offset: w.offset, size: uint64(len(contents))}
	if w.err != nil {
		return h
	}
	var trailer [blockTrailerLen]byte
	binary.LittleEndian.PutUint32(trailer[:], checksum(contents))
	if _, err := w.bw.Write(contents); err != nil {
		w.err = err
	} else if _, err := w.bw.Write(trailer[:]); err != nil {
		w.err = err
	}
	w.offset += uint64(len(contents)) + blockTrailerLen
	if w.offset-w.started >= writebackChunk && w.err == nil {
		// Spread the writeback over the life of the table instead of
		// leaving it all to the final fsync (D29).
		if w.err = w.bw.Flush(); w.err == nil {
			fsutil.StartWriteback(w.f, int64(w.started), int64(w.offset-w.started))
			w.started = w.offset
		}
	}
	return h
}

func (w *Writer) flushBlock() {
	if len(w.block) == 0 {
		return
	}
	h := w.writeBlock(w.block)
	w.index = appendIndexEntry(w.index, indexEntry{lastKey: w.lastKey, block: h})
	w.block = w.block[:0]
}

// EstimatedSize returns the number of bytes written so far plus the pending
// block.
func (w *Writer) EstimatedSize() uint64 { return w.offset + uint64(len(w.block)) }

// Entries returns the number of entries added.
func (w *Writer) Entries() uint64 { return w.entries }

// Meta describes a finished table.
type Meta struct {
	Size     uint64
	Entries  uint64
	Smallest []byte // smallest internal key
	Largest  []byte // largest internal key
}

// Finish writes the filter, index and footer, fsyncs and closes the file.
// The table must contain at least one entry.
func (w *Writer) Finish() (Meta, error) {
	if w.err == nil && w.entries == 0 {
		w.err = fmt.Errorf("sstable: empty table")
	}
	w.flushBlock()
	var filter []byte
	if w.filter != nil {
		filter = w.filter.Finish()
	}
	fh := w.writeBlock(filter)
	ih := w.writeBlock(w.index)
	if w.err == nil {
		_, w.err = w.bw.Write(footer{index: ih, filter: fh, entries: w.entries}.encode())
	}
	if w.err == nil {
		w.err = w.bw.Flush()
	}
	if w.err == nil {
		w.err = w.f.Sync()
	}
	if cerr := w.f.Close(); w.err == nil {
		w.err = cerr
	}
	if w.err != nil {
		os.Remove(w.path)
		return Meta{}, w.err
	}
	return Meta{
		Size:     w.offset + footerLen,
		Entries:  w.entries,
		Smallest: w.smallest,
		Largest:  append([]byte(nil), w.lastKey...),
	}, nil
}

// Abort closes and removes the unfinished table.
func (w *Writer) Abort() {
	w.f.Close()
	os.Remove(w.path)
}
