# Progress

## Done
- Phase 0: design plan (`docs/PLAN.md`), decisions log, repository setup.
- Phase 1: internal key encoding; lock-free skip-list memtable; write-ahead log
  with checksummed records and torn-tail recovery; `Open`/`Put`/`Get`/`Delete`/
  `Write(Batch)`/`Close`; fsync policies (always / batch / off); directory lock;
  unit and fuzz tests (skip list, WAL decoder, batch decoder); CI.

## Next
- Phase 2: SSTables, Bloom filters, background flush, block cache.

## Known issues
- The memtable is never flushed yet, so all data must fit in memory (fixed in Phase 2).
