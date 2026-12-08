// Package sstable implements TauKV's immutable sorted table files.
//
// File layout:
//
//	data block 0 | ... | data block n | filter block | index block | footer
//
// Every block is followed by a 4-byte CRC32-C of its contents. A block handle
// (offset, size) does not include the checksum.
//
//	data block entry  = uvarint keyLen | uvarint valueLen | internal key | value
//	index block entry = uvarint keyLen | last internal key of block | uvarint offset | uvarint size
//	filter block      = Bloom filter over the user keys (see package bloom); empty if disabled
//	footer (48 bytes) = index offset u64 | index size u64 | filter offset u64 | filter size u64 |
//	                    entry count u64 | CRC32-C of the previous 40 bytes u32 | magic u32
package sstable

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/Ziyadin23/TauKV/internal/base"
)

const (
	footerLen       = 48
	blockTrailerLen = 4
	magic           = 0x31564b54 // "TKV1" in little-endian byte order
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func checksum(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

type handle struct {
	offset, size uint64
}

type footer struct {
	index, filter handle
	entries       uint64
}

func (f footer) encode() []byte {
	b := make([]byte, footerLen)
	binary.LittleEndian.PutUint64(b[0:], f.index.offset)
	binary.LittleEndian.PutUint64(b[8:], f.index.size)
	binary.LittleEndian.PutUint64(b[16:], f.filter.offset)
	binary.LittleEndian.PutUint64(b[24:], f.filter.size)
	binary.LittleEndian.PutUint64(b[32:], f.entries)
	binary.LittleEndian.PutUint32(b[40:], checksum(b[:40]))
	binary.LittleEndian.PutUint32(b[44:], magic)
	return b
}

func decodeFooter(b []byte, fileSize uint64) (footer, error) {
	if len(b) != footerLen {
		return footer{}, base.Corruptf("sstable: short footer")
	}
	if binary.LittleEndian.Uint32(b[44:]) != magic {
		return footer{}, base.Corruptf("sstable: bad magic number")
	}
	if checksum(b[:40]) != binary.LittleEndian.Uint32(b[40:]) {
		return footer{}, base.Corruptf("sstable: footer checksum mismatch")
	}
	f := footer{
		index:   handle{binary.LittleEndian.Uint64(b[0:]), binary.LittleEndian.Uint64(b[8:])},
		filter:  handle{binary.LittleEndian.Uint64(b[16:]), binary.LittleEndian.Uint64(b[24:])},
		entries: binary.LittleEndian.Uint64(b[32:]),
	}
	// Layout check: filter block, then index block, then footer.
	dataEnd := fileSize - footerLen
	if f.filter.offset > dataEnd || f.filter.size > dataEnd-f.filter.offset ||
		f.index.offset != f.filter.offset+f.filter.size+blockTrailerLen ||
		f.index.offset > dataEnd || f.index.size > dataEnd-f.index.offset ||
		f.index.offset+f.index.size+blockTrailerLen != dataEnd {
		return footer{}, base.Corruptf("sstable: footer block handles out of range")
	}
	return f, nil
}

// appendEntry appends a data block entry.
func appendEntry(dst, key, value []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(key)))
	dst = binary.AppendUvarint(dst, uint64(len(value)))
	dst = append(dst, key...)
	return append(dst, value...)
}

// decodeEntry decodes the data block entry at the start of b and returns the
// key, value and total entry length.
func decodeEntry(b []byte) (key, value []byte, n int, err error) {
	klen, w1 := binary.Uvarint(b)
	if w1 <= 0 {
		return nil, nil, 0, base.Corruptf("sstable: bad entry key length")
	}
	vlen, w2 := binary.Uvarint(b[w1:])
	if w2 <= 0 {
		return nil, nil, 0, base.Corruptf("sstable: bad entry value length")
	}
	p := uint64(w1 + w2)
	rest := uint64(len(b)) - p
	if klen > rest || vlen > rest-klen {
		return nil, nil, 0, base.Corruptf("sstable: entry overruns block")
	}
	key = b[p : p+klen]
	if !base.ValidInternalKey(key) {
		return nil, nil, 0, base.Corruptf("sstable: invalid internal key")
	}
	value = b[p+klen : p+klen+vlen]
	return key, value, int(p + klen + vlen), nil
}

type indexEntry struct {
	lastKey []byte
	block   handle
}

func appendIndexEntry(dst []byte, e indexEntry) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(e.lastKey)))
	dst = append(dst, e.lastKey...)
	dst = binary.AppendUvarint(dst, e.block.offset)
	return binary.AppendUvarint(dst, e.block.size)
}

// decodeIndex parses an index block and checks that the block handles tile
// the data region [0, dataEnd) exactly, in order, and that keys increase.
func decodeIndex(b []byte, dataEnd uint64) ([]indexEntry, error) {
	var entries []indexEntry
	var next uint64
	for len(b) > 0 {
		klen, w := binary.Uvarint(b)
		if w <= 0 || klen > uint64(len(b)-w) {
			return nil, base.Corruptf("sstable: bad index entry")
		}
		key := b[w : w+int(klen)]
		b = b[w+int(klen):]
		off, w1 := binary.Uvarint(b)
		if w1 <= 0 {
			return nil, base.Corruptf("sstable: bad index entry")
		}
		size, w2 := binary.Uvarint(b[w1:])
		if w2 <= 0 {
			return nil, base.Corruptf("sstable: bad index entry")
		}
		b = b[w1+w2:]
		if !base.ValidInternalKey(key) {
			return nil, base.Corruptf("sstable: invalid index key")
		}
		if off != next || size+blockTrailerLen > dataEnd || off > dataEnd-size-blockTrailerLen {
			return nil, base.Corruptf("sstable: index block handle out of range")
		}
		if n := len(entries); n > 0 && base.CompareInternal(entries[n-1].lastKey, key) >= 0 {
			return nil, base.Corruptf("sstable: index keys out of order")
		}
		next = off + size + blockTrailerLen
		entries = append(entries, indexEntry{lastKey: key, block: handle{off, size}})
	}
	if next != dataEnd {
		return nil, base.Corruptf("sstable: index does not cover data region")
	}
	return entries, nil
}
