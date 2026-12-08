# Progress

## Done
- Phase 0: design plan (`docs/PLAN.md`), decisions log, repository setup.
- Phase 1: internal key encoding; lock-free skip-list memtable; write-ahead log
  with checksummed records and torn-tail recovery; `Open`/`Put`/`Get`/`Delete`/
  `Write(Batch)`/`Close`; fsync policies (always / batch / off); directory lock;
  unit and fuzz tests (skip list, WAL decoder, batch decoder); CI.

- Phase 2: SSTable format (data blocks, sparse index, Bloom filter, footer,
  CRC32-C on every block); hand-written Bloom filter; LRU block cache;
  background flush of a frozen memtable while a new one takes writes; read
  path active → frozen → L0 newest-first with Bloom skips; tombstones;
  manifest with atomic rewrite (moved forward from Phase 3, see D13);
  reference-counted versions; engine statistics.

- Phase 3: k-way merging iterator (`container/heap`); `Scan(start, end)` over a
  consistent snapshot (memtables + all levels); leveled compaction in a
  background goroutine (L0 → L1 → … → L6) with shadowed-version and tombstone
  dropping, trivial moves and an L0 write stall; model tests comparing the
  engine against a map under random operations, flushes, compactions and
  reopens.

- Phase 4: group commit (1600 concurrent SyncAlways writes → 175 fsyncs);
  documented locking model; test proving reads/writes proceed while a
  compaction is held; SIGKILL crash harness — **1000 kill cycles, 498,195
  acknowledged operations verified, 0 lost or corrupted** (run with `-race`,
  also in CI); corruption tests: random byte flips in WAL (295/300 reported,
  5/300 dropped as torn final record), SSTables (200/200 detected: 30 at
  Open, 170 on read, no wrong value returned), manifest, missing table, and
  corruption found by compaction (sticky error returned to writers).

- Phase 5: hand-written RESP2 parser/writer (fuzzed); `taukv-server` with
  PING, ECHO, GET, SET, DEL, EXISTS, MGET, MSET, DBSIZE, INFO, SCAN (sorted,
  MATCH/COUNT plus START/END ranges, numeric cursors), SELECT 0, COMMAND,
  CONFIG GET, QUIT; inline commands; pipelining; connection limit; graceful
  shutdown on SIGINT/SIGTERM. Integration tests over real TCP. Verified with
  redis-cli 7.4 (including `--scan`) and redis-benchmark 7.4 (SET, GET, PING,
  MSET, pipelined `-P 16`).

## Next
- Phase 6: benchmarks.

## Known issues
- None known.
