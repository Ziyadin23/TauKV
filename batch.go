package taukv

import (
	"encoding/binary"

	"github.com/Ziyadin23/TauKV/internal/base"
)

// batchHeaderLen is the size of the batch header: seq uint64 | count uint32.
const batchHeaderLen = 12

// Batch is a group of writes applied atomically by DB.Write. The encoded
// batch is exactly the payload of one WAL record:
//
//	seq uint64 | count uint32 | op*
//	op = kind uint8 | uvarint keyLen | key | [uvarint valueLen | value]
//
// The value is present only for KindSet. The zero Batch is ready to use.
type Batch struct {
	data  []byte
	count uint32
	err   error
}

func (b *Batch) grow() {
	if len(b.data) == 0 {
		b.data = make([]byte, batchHeaderLen, 128)
	}
}

// Put adds a write of value under key.
func (b *Batch) Put(key, value []byte) {
	if b.err == nil {
		b.err = checkKey(key)
	}
	if b.err == nil && len(value) > MaxValueSize {
		b.err = ErrValueTooLarge
	}
	b.grow()
	b.data = append(b.data, byte(base.KindSet))
	b.data = binary.AppendUvarint(b.data, uint64(len(key)))
	b.data = append(b.data, key...)
	b.data = binary.AppendUvarint(b.data, uint64(len(value)))
	b.data = append(b.data, value...)
	b.count++
}

// Delete adds a deletion of key.
func (b *Batch) Delete(key []byte) {
	if b.err == nil {
		b.err = checkKey(key)
	}
	b.grow()
	b.data = append(b.data, byte(base.KindDelete))
	b.data = binary.AppendUvarint(b.data, uint64(len(key)))
	b.data = append(b.data, key...)
	b.count++
}

// Len returns the number of operations in the batch.
func (b *Batch) Len() int { return int(b.count) }

// Reset empties the batch so it can be reused.
func (b *Batch) Reset() {
	b.data = b.data[:0]
	b.count = 0
	b.err = nil
}

func (b *Batch) size() int { return len(b.data) }

// encode stamps the batch with its first sequence number and returns the
// encoded bytes.
func (b *Batch) encode(seq uint64) []byte {
	b.grow()
	binary.LittleEndian.PutUint64(b.data[0:8], seq)
	binary.LittleEndian.PutUint32(b.data[8:12], b.count)
	return b.data
}

func checkKey(key []byte) error {
	if len(key) > MaxKeySize {
		return ErrKeyTooLarge
	}
	return nil
}

// decodeBatch validates an encoded batch and calls fn for each operation with
// its sequence number. The slices passed to fn alias data.
func decodeBatch(data []byte, fn func(seq uint64, kind base.Kind, key, value []byte)) (first uint64, count uint32, err error) {
	if len(data) < batchHeaderLen {
		return 0, 0, base.Corruptf("batch: too short (%d bytes)", len(data))
	}
	first = binary.LittleEndian.Uint64(data[0:8])
	count = binary.LittleEndian.Uint32(data[8:12])
	if first == 0 || first > base.MaxSeq || uint64(count) > base.MaxSeq-first+1 {
		return 0, 0, base.Corruptf("batch: bad sequence number %d (count %d)", first, count)
	}
	p := data[batchHeaderLen:]
	readBytes := func() ([]byte, bool) {
		n, w := binary.Uvarint(p)
		if w <= 0 || n > uint64(len(p)-w) {
			return nil, false
		}
		b := p[w : w+int(n)]
		p = p[w+int(n):]
		return b, true
	}
	for i := uint32(0); i < count; i++ {
		if len(p) == 0 {
			return 0, 0, base.Corruptf("batch: %d of %d operations present", i, count)
		}
		kind := base.Kind(p[0])
		p = p[1:]
		key, ok := readBytes()
		if !ok {
			return 0, 0, base.Corruptf("batch: bad key in operation %d", i)
		}
		var value []byte
		switch kind {
		case base.KindSet:
			if value, ok = readBytes(); !ok {
				return 0, 0, base.Corruptf("batch: bad value in operation %d", i)
			}
		case base.KindDelete:
		default:
			return 0, 0, base.Corruptf("batch: unknown kind %d in operation %d", kind, i)
		}
		if fn != nil {
			fn(first+uint64(i), kind, key, value)
		}
	}
	if len(p) != 0 {
		return 0, 0, base.Corruptf("batch: %d trailing bytes", len(p))
	}
	return first, count, nil
}
