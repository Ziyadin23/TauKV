package taukv

import "time"

// SyncMode controls when the write-ahead log is fsynced.
type SyncMode int

const (
	// SyncAlways fsyncs the log before a write is acknowledged. Acknowledged
	// writes survive power loss. Concurrent writers share fsyncs.
	SyncAlways SyncMode = iota
	// SyncBatch fsyncs the log in the background every SyncInterval. A power
	// loss may lose up to one interval of acknowledged writes.
	SyncBatch
	// SyncOff never fsyncs the log; the operating system decides when data
	// reaches the disk.
	SyncOff
)

func (m SyncMode) String() string {
	switch m {
	case SyncAlways:
		return "always"
	case SyncBatch:
		return "batch"
	case SyncOff:
		return "off"
	}
	return "unknown"
}

// Options configures a database. The zero value is valid: every zero field
// takes its default.
type Options struct {
	// Sync is the WAL fsync policy. Default SyncAlways.
	Sync SyncMode
	// SyncInterval is the fsync period for SyncBatch. Default 100ms.
	SyncInterval time.Duration
	// MemtableSize is the size in bytes at which the memtable is frozen and
	// flushed to an SSTable. Default 4 MiB.
	MemtableSize int64
	// BlockSize is the target size of SSTable data blocks. Default 4 KiB.
	BlockSize int
	// BloomBitsPerKey sets the Bloom filter size. Default 10 (about 1%
	// false positives). A negative value disables Bloom filters.
	BloomBitsPerKey int
	// BlockCacheSize is the capacity of the LRU block cache in bytes.
	// Default 8 MiB. A negative value disables the cache.
	BlockCacheSize int64
	// MaxFrozenMemtables is the number of full memtables that may wait for
	// a flush while writes continue into a new active memtable; writers stall
	// when the queue is full. Memory use is bounded by
	// (MaxFrozenMemtables+1) × MemtableSize. Default 2.
	MaxFrozenMemtables int
	// L0CompactionTrigger is the number of L0 files that triggers a
	// compaction into L1. Default 4.
	L0CompactionTrigger int
	// L0StopTrigger is the number of L0 files at which writes stall until
	// compaction catches up. Default 12.
	L0StopTrigger int
	// LevelSizeBase is the size budget of L1 in bytes; each deeper level is
	// 10 times larger. Default 10 MiB.
	LevelSizeBase int64
	// TargetFileSize is the size at which compaction output files are split.
	// Default 2 MiB.
	TargetFileSize int64
	// MaxConcurrentCompactions is the number of background compaction workers.
	// Compactions run together only when their key ranges do not conflict
	// (D30); 1 runs them one at a time. Default 1.
	MaxConcurrentCompactions int
	// DisableCompaction stops background compactions (used by tests and
	// benchmarks). Flushes still happen.
	DisableCompaction bool
	// ExpiryCheckInterval is how often active expiry looks for SSTables, and for
	// an idle memtable, of which so much has expired that rewriting them is
	// worth the I/O. Default 1s. With a negative value, or if DisableCompaction
	// is set, only ordinary compactions free the space of expired keys. Reads
	// never return expired keys either way.
	ExpiryCheckInterval time.Duration

	// testNow, if set, replaces the clock that expiry times are compared
	// with.
	testNow func() time.Time
	// testCompactionHook, if set, is called by a compaction worker for every
	// entry it merges, with the compaction it works on. Tests use it to hold
	// a compaction in progress.
	testCompactionHook func(c *compaction)
	// testBeforeInstall, if set, is called by a compaction right before it
	// installs its result. Tests use it to make installs coincide.
	testBeforeInstall func(c *compaction)
	// testFlushHook, if set, is called by the flusher before it writes a
	// frozen memtable. Tests use it to hold flushes back.
	testFlushHook func()
	// testBeforeReadState, if set, is called by Get and Scan just before they
	// capture the state they read from. Tests use it to change the database
	// at the worst possible moment.
	testBeforeReadState func()
	// testManifestWriteHook, if set, is called with the edit after every
	// successful manifest write; a non-nil result is treated as a failed write. It
	// simulates a rename that reached the disk followed by a failed fsync of
	// the directory.
	testManifestWriteHook func(edit *versionEdit) error
}

func (o *Options) withDefaults() Options {
	var r Options
	if o != nil {
		r = *o
	}
	if r.SyncInterval <= 0 {
		r.SyncInterval = 100 * time.Millisecond
	}
	if r.MemtableSize <= 0 {
		r.MemtableSize = 4 << 20
	}
	if r.BlockSize <= 0 {
		r.BlockSize = 4 << 10
	}
	if r.BloomBitsPerKey == 0 {
		r.BloomBitsPerKey = 10
	}
	if r.BlockCacheSize == 0 {
		r.BlockCacheSize = 8 << 20
	}
	if r.MaxFrozenMemtables <= 0 {
		r.MaxFrozenMemtables = 2
	}
	if r.L0CompactionTrigger <= 0 {
		r.L0CompactionTrigger = 4
	}
	if r.L0StopTrigger <= r.L0CompactionTrigger {
		r.L0StopTrigger = max(12, r.L0CompactionTrigger*3)
	}
	if r.MaxConcurrentCompactions <= 0 {
		r.MaxConcurrentCompactions = 1
	}
	if r.LevelSizeBase <= 0 {
		r.LevelSizeBase = 10 << 20
	}
	if r.TargetFileSize <= 0 {
		r.TargetFileSize = 2 << 20
	}
	if r.ExpiryCheckInterval == 0 {
		r.ExpiryCheckInterval = time.Second
	}
	return r
}
