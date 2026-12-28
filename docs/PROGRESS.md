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

- Performance work (towards v0.2.0), see `docs/BENCHMARKS.md` section 3:
  L0→L1 trivial moves (sequential write amplification 3.33 → 2.27); a queue
  of frozen memtables (D26); old WALs synced and closed in the background,
  with each WAL made durable only after its predecessor (D27); the directory
  entry of a new WAL synced on its first sync (D28); SSTable writeback
  started every 1 MiB (D29); `BenchmarkPutLatency` and
  `Stats.WriteStallTime`. The sequential-insert slowdown could not be
  reproduced.
- Concurrent compactions (D30): `Options.MaxConcurrentCompactions` runs
  compactions that touch no common file or key range at the same time. The
  default stays 1: with random writes an L0→L1 compaction includes every L1
  file, so it rarely runs beside another job, and extra workers raised write
  amplification by 4–15% without a measurable latency gain.

- Towards v0.3.0:
  - Server: `SET NX/XX/GET`, `SETNX`, `GETSET`, `GETDEL`, `INCR`, `DECR`,
    `INCRBY`, `DECRBY`, `INCRBYFLOAT`, `APPEND`, `STRLEN`, `MSETNX`,
    `GETRANGE`, `SETRANGE`, with replies checked against Redis 7.4
    (`compat_test.go`, run with `TAUKV_REDIS_ADDR`).
  - Engine: `DB.Update` runs a read-modify-write inside the group commit
    (D34), so concurrent updates share one WAL record and fsync; the server
    uses it for every read-modify-write command (INCR on one hot key with
    `-sync always`: 782 → 4,241 requests/s).
  - Compaction: L0 now competes with the other levels by score (D31). Always
    compacting L0 first let L1 grow to 23× its budget, so every L0→L1 job
    rewrote hundreds of MB. Runs of 3M random puts with a stall over 3 s fell
    from 7 of 8 to 1 of 8, and throughput rose about 1.6×.
  - Key expiry (D35): `SET EX/PX/EXAT/PXAT/KEEPTTL`, `SETEX`, `PSETEX`,
    `GETEX`, `EXPIRE`/`PEXPIRE`/`EXPIREAT`/`PEXPIREAT` with `NX/XX/GT/LT`,
    `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST`. Expired keys are
    hidden at read time and turned into tombstones by compaction. Databases
    that use expiry cannot be read by v0.2.

- Roadmap and hardening:
  - Sharded LRU block cache (D36): `internal/cache` divides its keys over up to
    64 shards with an intrusive doubly-linked list and cache-line padding to
    cut read-path lock contention. The shards share one capacity, so blocks of
    any size up to all of it are cached.
  - Explicit snapshots (D37): `DB.NewSnapshot()` returns a concurrent-safe
    `*Snapshot` (`Get`, `GetWithExpiry`, `Scan`, `Close`) pinning the read
    state, sequence number and frozen expiry clock. Server `MGET` and `EXISTS`
    now read atomically from a snapshot.
  - Active key expiry (D38): background `expiryLoop` controlled by
    `Options.ExpiryCheckInterval` (default `1s`; negative disables) rewrites
    tables in place once a quarter of their bytes has expired and flushes idle
    memtables that are mostly expired, with zero on-disk format changes.
    Failures of this optional work are retried and do not stop the database.
    Adds `Stats.ExpiryCompactions` and `Stats.ExpiredKeysReclaimed` (also
    exposed in `INFO`).
  - Pipelined expiring writes: the server now batches pipelined runs of
    unconditional `SET` (`EX`/`PX`/`EXAT`/`PXAT`), `SETEX` and `PSETEX`
    alongside plain `SET` into a single atomic `Batch`.
  - Additional Redis commands: `UNLINK`, `RENAME`, `RENAMENX`, `KEYS`, `TYPE`,
    `FLUSHDB` and `FLUSHALL`, the last two on top of `DB.Clear` (D40).
  - Server hardening (D39): optional `AUTH` password protection (`-password` /
    `TAUKV_PASSWORD`, constant-time comparison, small command limits before
    authentication), stdlib TLS 1.2+ listener
    (`-tls-cert`, `-tls-key`), and per-client `-idle-timeout`, `-read-timeout`
    and `-write-timeout` that yield cleanly to graceful shutdown.
  - Server CLI tuning flags: exposed `-block-size`, `-max-frozen-memtables`,
    `-l0-compaction-trigger`, `-l0-stop-trigger`, `-level-size-base`,
    `-target-file-size`, `-max-concurrent-compactions` and
    `-expiry-check-interval`.

## Next
- Remaining write stalls: an L0→L1 compaction of up to ~70 MB still blocks
  writers for 1–2.5 s at the stop trigger.
- Close the 1.4× gap to Redis for durable SETs (`-sync always`); background
  fsyncs were not shown to be the cause.

## Known issues
- Writers stall for up to seconds when L0 reaches the stop trigger under
  sustained random writes.
- With `-sync always`, TauKV is about 1.4× slower than Redis for durable SETs.
