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

## Next
- Phase 3: leveled compaction, range iterator (`Scan`), model tests.

## Known issues
- No compaction yet: L0 grows without bound and point reads slow down as it
  grows (fixed in Phase 3).
