package server

import (
	"hash/maphash"
	"math/bits"
	"sync"
)

// Keys are hashed onto a fixed table of read-write locks that make commands
// which read a key before writing it atomic (D33).
//
// Commands that write without reading (SET, MSET) take the lock shared, so
// they still run in parallel with each other, even on one key, and share
// group commits. Commands that read and then write take it exclusively. Every
// server command that writes takes one of the two until its write has
// committed.

// lockStripes is the size of the table; it must be a multiple of 64.
const lockStripes = 1024

type lockStripe struct {
	sync.RWMutex
	_ [40]byte // keep neighbouring stripes on separate cache lines
}

type keyLocks struct {
	seed    maphash.Seed
	stripes [lockStripes]lockStripe
}

func newKeyLocks() *keyLocks { return &keyLocks{seed: maphash.MakeSeed()} }

func (l *keyLocks) index(key []byte) uint {
	return uint(maphash.Bytes(l.seed, key) % lockStripes)
}

// of returns the lock that guards key.
func (l *keyLocks) of(key []byte) *sync.RWMutex { return &l.stripes[l.index(key)].RWMutex }

// stripeSet is the set of stripes guarding several keys. Being a bitmap, it
// holds no duplicates and is always locked in ascending order, so two
// commands can never wait for each other in a cycle.
type stripeSet [lockStripes / 64]uint64

func (l *keyLocks) add(set *stripeSet, key []byte) {
	i := l.index(key)
	set[i/64] |= 1 << (i % 64)
}

func (l *keyLocks) each(set *stripeSet, f func(*lockStripe)) {
	for word, b := range set {
		for ; b != 0; b &= b - 1 {
			f(&l.stripes[word*64+bits.TrailingZeros64(b)])
		}
	}
}

func (l *keyLocks) lock(set *stripeSet)    { l.each(set, (*lockStripe).Lock) }
func (l *keyLocks) unlock(set *stripeSet)  { l.each(set, (*lockStripe).Unlock) }
func (l *keyLocks) rlock(set *stripeSet)   { l.each(set, (*lockStripe).RLock) }
func (l *keyLocks) runlock(set *stripeSet) { l.each(set, (*lockStripe).RUnlock) }
