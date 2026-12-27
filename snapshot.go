package taukv

import (
	"sync"
	"time"
)

// Snapshot is a consistent point-in-time view of the database.
//
// Reads and scans on a Snapshot see the database as of the call to
// DB.NewSnapshot: later writes are not visible, and keys that expire after
// NewSnapshot remain visible until the snapshot is closed.
//
// A Snapshot pins the memtables and SSTables in its view until Close is
// called. It must be closed before DB.Close.
//
// A Snapshot is safe for concurrent use by multiple goroutines.
type Snapshot struct {
	mu     sync.RWMutex
	state  readState
	now    clock
	closed bool
}

// NewSnapshot returns a consistent point-in-time snapshot of the database.
// The snapshot must be closed when no longer needed.
func (db *DB) NewSnapshot() (*Snapshot, error) {
	st, err := db.captureReadState()
	if err != nil {
		return nil, err
	}
	now := clock{db: db}
	now.millis()
	return &Snapshot{
		state: st,
		now:   now,
	}, nil
}

// Get returns the value for key as of the snapshot, or ErrNotFound. The
// returned slice is a copy owned by the caller.
func (s *Snapshot) Get(key []byte) ([]byte, error) {
	value, _, err := s.get(key)
	return value, err
}

// GetWithExpiry is Get, and also returns the time at which key expires, or
// the zero time if it does not.
func (s *Snapshot) GetWithExpiry(key []byte) (value []byte, expireAt time.Time, err error) {
	value, ms, err := s.get(key)
	return value, expiryTime(ms), err
}

func (s *Snapshot) get(key []byte) ([]byte, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, 0, ErrClosed
	}
	now := s.now
	return s.state.get(key, &now)
}

// Scan returns an iterator over keys in [start, end) in ascending order as of
// the snapshot. A nil start begins at the first key; a nil end runs to the
// last key.
//
// The returned iterator holds its own reference to the snapshot's state and
// remains valid even if the snapshot is closed before the iterator. It must be
// closed.
func (s *Snapshot) Scan(start, end []byte) *Iterator {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return &Iterator{err: ErrClosed, closed: true}
	}
	st := s.state
	st.v.ref()
	now := s.now
	s.mu.RUnlock()
	return newIterator(st, now, start, end)
}

// Close releases the snapshot's pinned state. Calling Close more than once is
// safe. After Close, Get and GetWithExpiry return ErrClosed and Scan returns
// an iterator whose Err is ErrClosed.
func (s *Snapshot) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	v := s.state.v
	s.state = readState{}
	s.mu.Unlock()
	v.unref()
	return nil
}
