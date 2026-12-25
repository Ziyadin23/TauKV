package taukv

import (
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
)

// Tx is the view of the database that Update gives its function. It is valid
// only until that function returns.
type Tx struct {
	db *DB
	// now is the time the Tx reads at, fixed when it is first needed.
	now clock
	b   Batch   // the writes of this Tx
	w   overlay // index of b, built when the Tx reads
	// The writes ahead of this Tx in its group: they are not in the memtable
	// yet. pending indexes them and is shared by the group's updates.
	earlier []byte
	pending *overlay
}

// Update reads and writes the database atomically: it calls fn and commits
// the writes fn makes through tx, all or none of them. No other write comes
// between what fn reads and what it writes. Writes and updates take effect in
// the order in which they are queued.
//
// If fn returns an error, nothing it wrote is committed and Update returns
// that error. A panic in fn is likewise passed on to the caller of Update.
// Otherwise Update returns when the writes are as durable as those of Write.
// It fails without calling fn if the database cannot be written to.
//
// Updates share group commits with other writers, so fn runs once, possibly
// on another goroutine, while every write is held up: it must be quick. It
// must not call methods of DB (a write from fn would deadlock, and a read
// would miss the writes ahead of it) or runtime.Goexit.
func (db *DB) Update(fn func(tx *Tx) error) error {
	w := &pendingWrite{update: fn}
	err := db.commit(w)
	if w.panicked != nil {
		panic(w.panicked)
	}
	return err
}

// Get returns the value for key, or ErrNotFound, as DB.Get does. It sees the
// writes of the Tx itself and every write ahead of it.
func (tx *Tx) Get(key []byte) ([]byte, error) {
	v, _, err := tx.get(key)
	return v, err
}

// GetWithExpiry is Get, and also returns the time at which key expires, or
// the zero time if it does not.
func (tx *Tx) GetWithExpiry(key []byte) (value []byte, expireAt time.Time, err error) {
	value, ms, err := tx.get(key)
	return value, expiryTime(ms), err
}

func (tx *Tx) get(key []byte) ([]byte, int64, error) {
	e, ok := tx.w.get(tx.b.ops(), key)
	if !ok && tx.pending != nil {
		e, ok = tx.pending.get(tx.earlier, key)
	}
	if !ok {
		return tx.db.get(key, &tx.now)
	}
	value, expireAt, err := resolve(e.kind, e.value, &tx.now)
	if err != nil {
		return nil, 0, err
	}
	return slices.Clone(value), expireAt, nil
}

// Now returns the time at which the Tx sees the database: keys that expired
// before it are absent. It does not change while the function runs.
func (tx *Tx) Now() time.Time { return time.UnixMilli(tx.now.millis()) }

// Put sets the value for key. A key or value over the size limits fails the
// whole Update.
func (tx *Tx) Put(key, value []byte) { tx.b.Put(key, value) }

// PutWithExpiry is Put with a time at which the key expires, as
// Batch.PutWithExpiry.
func (tx *Tx) PutWithExpiry(key, value []byte, expireAt time.Time) {
	tx.b.PutWithExpiry(key, value, expireAt)
}

// Delete removes key. Deleting a missing key is not an error.
func (tx *Tx) Delete(key []byte) { tx.b.Delete(key) }

// overlayEntry is the newest write to a key among encoded operations.
type overlayEntry struct {
	value []byte // as stored, see base.Kind
	kind  base.Kind
}

// overlay indexes encoded batch operations by key. It is filled on demand, so
// that writes which nobody reads back cost nothing.
type overlay struct {
	m    map[string]overlayEntry
	done int // bytes of the operations indexed so far
}

// get returns the last write to key in ops. Between calls ops may only grow.
func (o *overlay) get(ops, key []byte) (overlayEntry, bool) {
	for o.done < len(ops) {
		kind, k, value, rest, err := decodeOp(ops[o.done:])
		if err != nil {
			panic(err) // we encoded ops ourselves
		}
		if o.m == nil {
			o.m = make(map[string]overlayEntry)
		}
		o.m[string(k)] = overlayEntry{value, kind}
		o.done = len(ops) - len(rest)
	}
	e, ok := o.m[string(key)]
	return e, ok
}

// updatePanic carries a panic from the goroutine that ran an update function
// to the one that called Update.
type updatePanic struct {
	value any
	stack []byte
}

func (p *updatePanic) Error() string {
	return fmt.Sprintf("taukv: panic in Update function: %v\n\n%s", p.value, p.stack)
}

func (p *updatePanic) Unwrap() error {
	err, _ := p.value.(error)
	return err
}

// runUpdate calls the function of w and returns the writes to commit, or nil
// if there are none because it failed. earlier holds the operations ahead of
// it in the group. Requires writeMu.
func (db *DB) runUpdate(w *pendingWrite, pending *overlay, earlier []byte) (b *Batch) {
	tx := &Tx{db: db, now: clock{db: db}, pending: pending, earlier: earlier}
	defer func() {
		// A panic must not leave the queue without a leader.
		if p := recover(); p != nil {
			w.panicked = &updatePanic{p, debug.Stack()}
			w.err = errors.New("taukv: panic in Update function")
			b = nil
		}
	}()
	err := w.update(tx)
	switch {
	case err != nil:
	case tx.b.err != nil:
		err = tx.b.err
	case tx.b.size() > MaxBatchSize:
		err = ErrBatchTooLarge
	default:
		return &tx.b
	}
	w.err = err
	return nil
}
