// Package manifest stores the set of live SSTables and recovery metadata.
//
// The manifest is a complete snapshot rewritten on every change (write a
// temporary file, fsync, rename, fsync the directory). Layout:
//
//	magic "TKVMANI1" | nextFileNum u64 | logNumber u64 | lastSeq u64 | fileCount u32 |
//	file* | CRC32-C of everything before u32
//	file = level u8 | fileNum u64 | size u64 | uvarint len | smallest | uvarint len | largest
package manifest

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/fsutil"
)

// FileName is the manifest's name inside the database directory.
const FileName = "MANIFEST"

const magic = "TKVMANI1"

// NumLevels is the number of LSM levels.
const NumLevels = 7

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// File describes one live SSTable.
type File struct {
	Level    int
	Num      uint64
	Size     uint64
	Smallest []byte // smallest internal key
	Largest  []byte // largest internal key
}

// Manifest is the persistent database state.
type Manifest struct {
	// NextFileNum is the next number to use for a new log or table file.
	NextFileNum uint64
	// LogNumber is the oldest WAL that may hold unflushed data.
	LogNumber uint64
	// LastSeq is at least the highest sequence number stored in the tables.
	LastSeq uint64
	Files   []File
}

// Encode serialises m.
func Encode(m *Manifest) []byte {
	b := []byte(magic)
	b = binary.LittleEndian.AppendUint64(b, m.NextFileNum)
	b = binary.LittleEndian.AppendUint64(b, m.LogNumber)
	b = binary.LittleEndian.AppendUint64(b, m.LastSeq)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(m.Files)))
	for _, f := range m.Files {
		b = append(b, byte(f.Level))
		b = binary.LittleEndian.AppendUint64(b, f.Num)
		b = binary.LittleEndian.AppendUint64(b, f.Size)
		b = binary.AppendUvarint(b, uint64(len(f.Smallest)))
		b = append(b, f.Smallest...)
		b = binary.AppendUvarint(b, uint64(len(f.Largest)))
		b = append(b, f.Largest...)
	}
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

// Decode parses an encoded manifest, verifying its checksum and structure.
func Decode(b []byte) (*Manifest, error) {
	const fixed = len(magic) + 8 + 8 + 8 + 4
	if len(b) < fixed+4 {
		return nil, base.Corruptf("manifest: too short")
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return nil, base.Corruptf("manifest: checksum mismatch")
	}
	if string(body[:len(magic)]) != magic {
		return nil, base.Corruptf("manifest: bad magic")
	}
	p := body[len(magic):]
	m := &Manifest{
		NextFileNum: binary.LittleEndian.Uint64(p[0:]),
		LogNumber:   binary.LittleEndian.Uint64(p[8:]),
		LastSeq:     binary.LittleEndian.Uint64(p[16:]),
	}
	count := binary.LittleEndian.Uint32(p[24:])
	p = p[28:]
	readKey := func() ([]byte, bool) {
		n, w := binary.Uvarint(p)
		if w <= 0 || n > uint64(len(p)-w) {
			return nil, false
		}
		k := append([]byte(nil), p[w:w+int(n)]...)
		p = p[w+int(n):]
		return k, base.ValidInternalKey(k)
	}
	for i := uint32(0); i < count; i++ {
		if len(p) < 17 {
			return nil, base.Corruptf("manifest: truncated file entry %d", i)
		}
		f := File{
			Level: int(p[0]),
			Num:   binary.LittleEndian.Uint64(p[1:]),
			Size:  binary.LittleEndian.Uint64(p[9:]),
		}
		p = p[17:]
		var ok1, ok2 bool
		f.Smallest, ok1 = readKey()
		f.Largest, ok2 = readKey()
		if !ok1 || !ok2 || f.Level >= NumLevels || f.Num >= m.NextFileNum {
			return nil, base.Corruptf("manifest: bad file entry %d", i)
		}
		m.Files = append(m.Files, f)
	}
	if len(p) != 0 {
		return nil, base.Corruptf("manifest: %d trailing bytes", len(p))
	}
	return m, nil
}

// Write atomically replaces the manifest in dir with m.
func Write(dir string, m *Manifest) error {
	return fsutil.WriteFileAtomic(filepath.Join(dir, FileName), Encode(m))
}

// Read loads the manifest from dir. It returns (nil, nil) if there is none.
func Read(dir string) (*Manifest, error) {
	b, err := os.ReadFile(filepath.Join(dir, FileName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return Decode(b)
}
