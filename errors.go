package taukv

import (
	"errors"

	"github.com/Ziyadin23/TauKV/internal/base"
)

var (
	// ErrNotFound is returned by Get when the key does not exist.
	ErrNotFound = errors.New("taukv: not found")
	// ErrClosed is returned when the database has been closed.
	ErrClosed = errors.New("taukv: database closed")
	// ErrCorruption is wrapped by every error caused by damaged on-disk data.
	// Test with errors.Is(err, taukv.ErrCorruption).
	ErrCorruption = base.ErrCorruption
	// ErrKeyTooLarge is returned for keys longer than MaxKeySize.
	ErrKeyTooLarge = errors.New("taukv: key too large")
	// ErrValueTooLarge is returned for values longer than MaxValueSize.
	ErrValueTooLarge = errors.New("taukv: value too large")
	// ErrBatchTooLarge is returned for batches larger than MaxBatchSize.
	ErrBatchTooLarge = errors.New("taukv: batch too large")
)

// Size limits.
const (
	MaxKeySize   = 64 << 10
	MaxValueSize = 64 << 20
	MaxBatchSize = 1 << 30
)
