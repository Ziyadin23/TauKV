// Package base holds definitions shared by all TauKV packages: internal key
// encoding, the internal key comparator and error values.
package base

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

// Kind is the type of an entry: a value, with or without an expiry time, or
// a deletion tombstone.
type Kind uint8

const (
	// KindDelete marks a tombstone. It sorts after KindSet for the same
	// sequence number, which never happens in practice because sequence
	// numbers are unique.
	KindDelete Kind = 0
	// KindSet marks a regular value.
	KindSet Kind = 1
	// KindSetWithExpiry marks a value that expires. The stored value is the
	// expiry time, see AppendExpiry, followed by the value itself.
	KindSetWithExpiry Kind = 2

	maxKind = KindSetWithExpiry
)

// ExpiryLen is the length of the expiry time that starts the stored value of
// a KindSetWithExpiry entry: unix milliseconds, big-endian.
const ExpiryLen = 8

// AppendExpiry appends the expiry time to dst.
func AppendExpiry(dst []byte, expireAt int64) []byte {
	return binary.BigEndian.AppendUint64(dst, uint64(expireAt))
}

// SplitExpiry splits the stored value of a KindSetWithExpiry entry into its
// expiry time and the value. ok is false if stored is too short.
func SplitExpiry(stored []byte) (expireAt int64, value []byte, ok bool) {
	if len(stored) < ExpiryLen {
		return 0, nil, false
	}
	return int64(binary.BigEndian.Uint64(stored)), stored[ExpiryLen:], true
}

// TrailerLen is the number of bytes appended to a user key to form an
// internal key.
const TrailerLen = 8

// MaxSeq is the largest sequence number (56 bits).
const MaxSeq = uint64(1)<<56 - 1

// ErrCorruption is returned (wrapped) whenever a checksum mismatch or a
// malformed on-disk structure is detected.
var ErrCorruption = errors.New("taukv: corruption")

// Corruptf returns an error wrapping ErrCorruption.
func Corruptf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorruption, fmt.Sprintf(format, args...))
}

// MakeInternalKey appends the internal key for (ukey, seq, kind) to dst.
func MakeInternalKey(dst, ukey []byte, seq uint64, kind Kind) []byte {
	dst = append(dst, ukey...)
	return binary.LittleEndian.AppendUint64(dst, seq<<8|uint64(kind))
}

// UserKey returns the user key part of an internal key.
func UserKey(ikey []byte) []byte {
	return ikey[:len(ikey)-TrailerLen]
}

// DecodeTrailer returns the sequence number and kind of an internal key.
func DecodeTrailer(ikey []byte) (seq uint64, kind Kind) {
	t := binary.LittleEndian.Uint64(ikey[len(ikey)-TrailerLen:])
	return t >> 8, Kind(t & 0xff)
}

// ValidInternalKey reports whether ikey is long enough to be an internal key
// and has a known kind.
func ValidInternalKey(ikey []byte) bool {
	if len(ikey) < TrailerLen {
		return false
	}
	_, k := DecodeTrailer(ikey)
	return k <= maxKind
}

// CompareInternal orders internal keys by user key ascending and then by
// trailer (sequence number, kind) descending, so newer entries come first.
func CompareInternal(a, b []byte) int {
	if c := bytes.Compare(UserKey(a), UserKey(b)); c != 0 {
		return c
	}
	ta := binary.LittleEndian.Uint64(a[len(a)-TrailerLen:])
	tb := binary.LittleEndian.Uint64(b[len(b)-TrailerLen:])
	switch {
	case ta > tb:
		return -1
	case ta < tb:
		return 1
	}
	return 0
}

// SearchKey returns the internal key that sorts before every entry of ukey
// visible at snapshot seq. Seeking to it finds the newest visible version. It
// carries the highest kind, so that it does not sort after an entry written
// at seq itself.
func SearchKey(ukey []byte, seq uint64) []byte {
	return MakeInternalKey(make([]byte, 0, len(ukey)+TrailerLen), ukey, seq, maxKind)
}
