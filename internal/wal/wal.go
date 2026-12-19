// Package wal implements TauKV's write-ahead log.
//
// A log is a sequence of records:
//
//	length uint32 | CRC32-C(length bytes) uint32 | CRC32-C(payload) uint32 | payload
//
// All integers are little-endian. The header has its own checksum so that a
// damaged length is reported as corruption rather than mistaken for the end
// of the log.
package wal

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/fsutil"
)

// syncDir is replaced by tests.
var syncDir = fsutil.SyncDir

// HeaderLen is the size of a record header in bytes.
const HeaderLen = 12

// MaxPayload is the largest payload a record may carry.
const MaxPayload = 1<<31 - 1

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func checksum(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

// AppendRecord appends the encoded record for payload to dst.
func AppendRecord(dst, payload []byte) []byte {
	var hdr [HeaderLen]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], checksum(hdr[0:4]))
	binary.LittleEndian.PutUint32(hdr[8:12], checksum(payload))
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

// Writer appends records to a log file. Append and Close must be serialised
// by the caller; Sync may be called concurrently with them.
type Writer struct {
	f    *os.File
	buf  []byte
	size int64

	mu     sync.RWMutex // held for reading by Sync, for writing by Close
	closed bool

	dirMu     sync.Mutex
	dirSynced bool // the directory entry of the file is durable
	pred      func() error
}

// SetPredecessor registers wait, which must block until every older log is
// durable (or failed) and return its error. The first Sync or Close of w calls
// it before making anything in w durable, so a log's data never becomes
// durable ahead of an older log's. A failure is returned by every Sync until
// wait succeeds. Call it before w is shared.
func (w *Writer) SetPredecessor(wait func() error) { w.pred = wait }

// Create creates a new, empty log file. It fails if the file exists. The
// directory is not synced: the first Sync (or Close) does it, so the entry is
// durable before anything written to the file is reported durable.
func Create(path string) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f}, nil
}

// Append writes one record with a single write call, so that once Append
// returns the record survives a crash of the process (but not necessarily a
// power failure; see Sync).
func (w *Writer) Append(payload []byte) error {
	if len(payload) > MaxPayload {
		return os.ErrInvalid
	}
	w.buf = AppendRecord(w.buf[:0], payload)
	n, err := w.f.Write(w.buf)
	w.size += int64(n)
	if cap(w.buf) > 1<<20 {
		w.buf = nil // do not pin large buffers
	}
	return err
}

// syncEntry waits for the predecessor log, then makes the directory entry of
// the file durable, once.
func (w *Writer) syncEntry() error {
	w.dirMu.Lock()
	defer w.dirMu.Unlock()
	if w.pred != nil {
		if err := w.pred(); err != nil {
			return err
		}
		w.pred = nil
	}
	if w.dirSynced {
		return nil
	}
	if err := syncDir(filepath.Dir(w.f.Name())); err != nil {
		return err
	}
	w.dirSynced = true
	return nil
}

// Sync flushes the file, and on the first call its directory entry, to stable
// storage. It is a no-op on a closed writer.
func (w *Writer) Sync() error {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return nil
	}
	if err := w.syncEntry(); err != nil {
		return err
	}
	return w.f.Sync()
}

// Size returns the number of bytes written.
func (w *Writer) Size() int64 { return w.size }

// Close syncs and closes the file.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	err := w.syncEntry()
	if err == nil {
		err = w.f.Sync()
	}
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	return err
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// Decode calls fn for every record payload in data, in order, and returns the
// number of bytes occupied by complete, valid records.
//
// If tail is true, data is the newest log, which may end in a record torn by
// a crash. Such a record is silently dropped: a short header, an all-zero
// header, a payload extending past the end of data, or a payload checksum
// mismatch in the final record. Every other inconsistency, and any
// inconsistency at all when tail is false, is returned as an error wrapping
// base.ErrCorruption.
//
// The payload passed to fn aliases data.
func Decode(data []byte, tail bool, fn func(payload []byte) error) (int, error) {
	off := 0
	for off < len(data) {
		rest := data[off:]
		if len(rest) < HeaderLen {
			if tail {
				return off, nil
			}
			return off, base.Corruptf("wal: truncated record header at offset %d", off)
		}
		if checksum(rest[0:4]) != binary.LittleEndian.Uint32(rest[4:8]) {
			if tail && allZero(rest) {
				return off, nil
			}
			return off, base.Corruptf("wal: bad record header checksum at offset %d", off)
		}
		length := int64(binary.LittleEndian.Uint32(rest[0:4]))
		end := HeaderLen + length
		if end > int64(len(rest)) {
			if tail {
				return off, nil
			}
			return off, base.Corruptf("wal: truncated record at offset %d", off)
		}
		payload := rest[HeaderLen:end]
		if checksum(payload) != binary.LittleEndian.Uint32(rest[8:12]) {
			if tail && end == int64(len(rest)) {
				return off, nil
			}
			return off, base.Corruptf("wal: bad record checksum at offset %d", off)
		}
		if err := fn(payload); err != nil {
			return off, err
		}
		off += int(end)
	}
	return off, nil
}

// ReadFile decodes the log at path; see Decode.
func ReadFile(path string, tail bool, fn func(payload []byte) error) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return Decode(data, tail, fn)
}
