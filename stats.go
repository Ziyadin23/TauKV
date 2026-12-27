package taukv

import (
	"sync/atomic"
	"time"
)

// counters are cumulative statistics updated by the engine.
type counters struct {
	userBytes         atomic.Int64
	walBytes          atomic.Int64
	walSyncs          atomic.Int64
	flushes           atomic.Int64
	flushBytes        atomic.Int64
	compactions       atomic.Int64
	compactionBytes   atomic.Int64
	expiryCompactions atomic.Int64
	expiredReclaimed  atomic.Int64
	writeStalls       atomic.Int64
	stallNanos        atomic.Int64
}

// LevelStats describes one LSM level.
type LevelStats struct {
	Files int
	Bytes int64
}

// Stats is a snapshot of engine statistics.
type Stats struct {
	// MemtableBytes is the approximate size of the active memtable.
	MemtableBytes int64
	// FlushPending reports whether a frozen memtable is waiting to be flushed.
	FlushPending bool
	// FrozenMemtables is the number of frozen memtables waiting to be
	// flushed.
	FrozenMemtables int
	// Levels describes each LSM level, L0 first.
	Levels [numLevels]LevelStats
	// LastSeq is the newest sequence number.
	LastSeq uint64

	Flushes     int64
	Compactions int64
	// ExpiryCompactions counts compactions triggered specifically to reclaim
	// expired keys.
	ExpiryCompactions int64
	// ExpiredKeysReclaimed counts expired entries stripped during compactions.
	ExpiredKeysReclaimed int64
	WriteStalls          int64
	// WriteStallTime is the total time writers spent waiting in
	// makeRoomForWrite for a flush or compaction to catch up.
	WriteStallTime time.Duration

	// UserBytes is the size of keys and values written by the user.
	UserBytes int64
	// WALBytes, FlushBytes and CompactionBytes are bytes written to disk by
	// the WAL, by memtable flushes and by compactions.
	WALBytes        int64
	FlushBytes      int64
	CompactionBytes int64
	// WALSyncs counts fsyncs of the WAL issued by writers (SyncAlways).
	WALSyncs int64

	// BlockReads counts data blocks read from disk.
	BlockReads int64
	// BloomNegatives counts table lookups skipped thanks to Bloom filters.
	BloomNegatives int64
	// BloomPositives counts table lookups the Bloom filter let through.
	BloomPositives int64
	CacheHits      int64
	CacheMisses    int64
}

// WriteAmplification returns bytes written to disk (WAL, flushes and
// compactions) divided by bytes written by the user.
func (s Stats) WriteAmplification() float64 {
	if s.UserBytes == 0 {
		return 0
	}
	return float64(s.WALBytes+s.FlushBytes+s.CompactionBytes) / float64(s.UserBytes)
}

// Stats returns current engine statistics.
func (db *DB) Stats() Stats {
	var s Stats
	db.mu.RLock()
	s.MemtableBytes = db.mem.ApproximateSize()
	s.FrozenMemtables = len(db.frozen)
	s.FlushPending = len(db.frozen) > 0
	for level, files := range db.current.levels {
		s.Levels[level].Files = len(files)
		s.Levels[level].Bytes = int64(db.current.levelBytes(level))
	}
	db.mu.RUnlock()
	s.LastSeq = db.lastSeq.Load()
	s.Flushes = db.counters.flushes.Load()
	s.Compactions = db.counters.compactions.Load()
	s.ExpiryCompactions = db.counters.expiryCompactions.Load()
	s.ExpiredKeysReclaimed = db.counters.expiredReclaimed.Load()
	s.WriteStalls = db.counters.writeStalls.Load()
	s.WriteStallTime = time.Duration(db.counters.stallNanos.Load())
	s.UserBytes = db.counters.userBytes.Load()
	s.WALBytes = db.counters.walBytes.Load()
	s.WALSyncs = db.counters.walSyncs.Load()
	s.FlushBytes = db.counters.flushBytes.Load()
	s.CompactionBytes = db.counters.compactionBytes.Load()
	s.BlockReads = db.tableStats.BlockReads.Load()
	s.BloomNegatives = db.tableStats.BloomNegatives.Load()
	s.BloomPositives = db.tableStats.BloomPositives.Load()
	s.CacheHits, s.CacheMisses = db.cache.Stats()
	return s
}
