package taukv

import (
	"math"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
)

// PutWithExpiry sets the value for key and makes it expire at expireAt, as
// Batch.PutWithExpiry does.
func (db *DB) PutWithExpiry(key, value []byte, expireAt time.Time) error {
	var b Batch
	b.PutWithExpiry(key, value, expireAt)
	return db.Write(&b)
}

// GetWithExpiry is Get, and also returns the time at which key expires, or the
// zero time if it does not.
func (db *DB) GetWithExpiry(key []byte) (value []byte, expireAt time.Time, err error) {
	now := clock{db: db}
	value, ms, err := db.get(key, &now)
	return value, expiryTime(ms), err
}

// Expiry times are kept as unix milliseconds, with zero for none.

// expiryMillis converts t, limiting it to the range that can be stored. Times
// up to the epoch become its first millisecond, which has long passed.
func expiryMillis(t time.Time) int64 {
	const maxSec, maxRest = math.MaxInt64 / 1000, math.MaxInt64 % 1000
	if t.IsZero() {
		return 0
	}
	switch sec := t.Unix(); {
	case sec > maxSec || sec == maxSec && int64(t.Nanosecond()/1e6) > maxRest:
		return math.MaxInt64
	case sec < 0:
		return 1
	}
	return max(t.UnixMilli(), 1)
}

func expiryTime(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

// clock reads the time once, when it is first needed, so that reads which
// meet no expiring key never pay for it and those which meet several agree.
type clock struct {
	db   *DB
	ms   int64
	read bool
}

func (c *clock) millis() int64 {
	if !c.read {
		now := time.Now
		if c.db.opts.testNow != nil {
			now = c.db.opts.testNow
		}
		c.ms, c.read = now().UnixMilli(), true
	}
	return c.ms
}

// expired reports whether an entry that expires at expireAt is gone at now.
// As in Redis, it lasts through its expiry millisecond.
func expired(expireAt, now int64) bool { return now > expireAt }

// resolve interprets the newest visible entry of a key. It returns the value,
// which aliases stored, and the expiry time, or ErrNotFound if the key has
// been deleted or has expired.
func resolve(kind base.Kind, stored []byte, now *clock) (value []byte, expireAt int64, err error) {
	switch kind {
	case base.KindDelete:
		return nil, 0, ErrNotFound
	case base.KindSet:
		return stored, 0, nil
	}
	expireAt, value, ok := base.SplitExpiry(stored)
	if !ok {
		return nil, 0, base.Corruptf("expiring value of %d bytes", len(stored))
	}
	if expired(expireAt, now.millis()) {
		return nil, 0, ErrNotFound
	}
	return value, expireAt, nil
}
