package taukv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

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
// The value is absent for KindDelete. For KindSetWithExpiry it starts with
// the expiry time (base.AppendExpiry). The zero Batch is ready to use.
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

// Put adds a write of value under key. The key does not expire.
func (b *Batch) Put(key, value []byte) { b.put(key, value, 0) }

// PutWithExpiry adds a write of value under key that expires at expireAt,
// which is kept to the millisecond. The key is absent once the clock has
// passed that millisecond, so a time in the past makes it absent at once. The
// zero time means no expiry, as Put.
func (b *Batch) PutWithExpiry(key, value []byte, expireAt time.Time) {
	b.put(key, value, expiryMillis(expireAt))
}

// put adds a write; expireAt is zero for none.
func (b *Batch) put(key, value []byte, expireAt int64) {
	if b.err == nil {
		b.err = checkKey(key)
	}
	if b.err == nil && len(value) > MaxValueSize {
		b.err = ErrValueTooLarge
	}
	b.grow()
	kind, n := base.KindSet, len(value)
	if expireAt != 0 {
		kind, n = base.KindSetWithExpiry, n+base.ExpiryLen
	}
	b.data = append(b.data, byte(kind))
	b.data = binary.AppendUvarint(b.data, uint64(len(key)))
	b.data = append(b.data, key...)
	b.data = binary.AppendUvarint(b.data, uint64(n))
	if expireAt != 0 {
		b.data = base.AppendExpiry(b.data, expireAt)
	}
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
	for i := uint32(0); i < count; i++ {
		if len(p) == 0 {
			return 0, 0, base.Corruptf("batch: %d of %d operations present", i, count)
		}
		kind, key, value, rest, err := decodeOp(p)
		if err != nil {
			return 0, 0, base.Corruptf("batch: %v in operation %d", err, i)
		}
		p = rest
		if fn != nil {
			fn(first+uint64(i), kind, key, value)
		}
	}
	if len(p) != 0 {
		return 0, 0, base.Corruptf("batch: %d trailing bytes", len(p))
	}
	return first, count, nil
}

// decodeOp decodes the operation at the start of p, which must not be empty,
// and returns the bytes after it. The returned slices alias p.
func decodeOp(p []byte) (kind base.Kind, key, value, rest []byte, err error) {
	kind, p = base.Kind(p[0]), p[1:]
	readBytes := func() ([]byte, bool) {
		n, w := binary.Uvarint(p)
		if w <= 0 || n > uint64(len(p)-w) {
			return nil, false
		}
		b := p[w : w+int(n)]
		p = p[w+int(n):]
		return b, true
	}
	key, ok := readBytes()
	if !ok {
		return 0, nil, nil, nil, errors.New("bad key")
	}
	switch kind {
	case base.KindSet:
		if value, ok = readBytes(); !ok {
			return 0, nil, nil, nil, errors.New("bad value")
		}
	case base.KindSetWithExpiry:
		if value, ok = readBytes(); !ok || len(value) < base.ExpiryLen {
			return 0, nil, nil, nil, errors.New("bad expiring value")
		}
	case base.KindDelete:
	default:
		return 0, nil, nil, nil, fmt.Errorf("unknown kind %d", kind)
	}
	return kind, key, value, p, nil
}

// ops returns the encoded operations, without the header.
func (b *Batch) ops() []byte {
	if len(b.data) == 0 {
		return nil
	}
	return b.data[batchHeaderLen:]
}
