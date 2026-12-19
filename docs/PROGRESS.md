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

- Phase 6: Go benchmarks (sequential/random/parallel writes, hit/miss reads,
  scans), Bloom filter on/off (99.1% of block reads avoided for missing keys,
  8× faster lookups), write amplification (3.3 sequential, 7.4 random, 4.7
  overwrites, WAL included), redis-benchmark comparison with Redis 7.4 for
  SET/GET with and without pipelining under two durability settings;
  `docs/BENCHMARKS.md`. The server now commits pipelined runs of SET as one
  batch (8× faster pipelined SET with `-sync always`).

- Phase 7: Dockerfile (static binary, Alpine, non-root, 11.6 MB image,
  verified with podman incl. volume persistence and SIGTERM shutdown);
  release workflow building Linux/macOS/Windows binaries on version tags;
  final README; `v0.1.0` tagged.

- Post-release audit and fixes (towards v0.2.0), each with a regression test:
  - Engine: `Get`/`Scan` loaded their snapshot sequence before capturing the
    state, so a flush or compaction landing in between could drop the version
    the snapshot needed (D24); a compaction whose manifest write failed after
    the rename deleted tables the manifest listed; a missing MANIFEST made
    `Open` delete every table (now a corruption error); `Close` hid a sticky
    background error; failed recovery leaked a table reader.
  - Server: transient accept errors (EMFILE, ECONNABORTED) stopped the
    server (now retried with backoff); declared bulk and array sizes were
    allocated before any data arrived (512 MiB from 16 bytes of input); one
    invalid SET failed every SET pipelined with it; replies stalled while
    the buffer held only a blank line or a partial command (D25).

## Next
- Root-cause the sequential-insert slowdown during compaction.
- Lower-priority or fewer fsyncs for flushes/compactions under `-sync always`.
- More than one frozen memtable and concurrent compactions to cut tail latency.

## Known issues
- Sequential inserts are slower than random inserts while compaction runs
  (WAL `write(2)` calls take twice as long); root cause not found yet. See
  `docs/BENCHMARKS.md`.
- With `-sync always`, flush and compaction fsyncs compete with WAL fsyncs,
  making TauKV about 1.4× slower than Redis for durable SETs.
- Tail latency spikes (tens to hundreds of ms) during flushes, compactions and
  write stalls.
