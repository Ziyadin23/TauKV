# TauKV — Design Plan

TauKV is a log-structured merge-tree (LSM) key-value storage engine written in Go
using only the standard library, plus a server (`taukv-server`) that speaks the
Redis protocol (RESP2).

Keys and values are arbitrary byte strings. Keys are kept in sorted (bytewise)
order, so range scans are supported.

## 1. Package layout

```
github.com/Ziyadin23/TauKV
├── db.go, options.go, ...      package taukv — public API: Open, Put, Get, Delete,
│                               Write(Batch), Scan, Close, Stats
├── internal/
│   ├── base/                   internal key encoding, comparator, errors
│   ├── memtable/               hand-written skip list + memtable wrapper
│   ├── wal/                    write-ahead log writer and reader
│   ├── bloom/                  Bloom filter
│   ├── sstable/                SSTable writer, reader, block format, iterators
│   ├── cache/                  LRU block cache
│   ├── manifest/               manifest encoding / atomic write
│   ├── iterator/               k-way merging iterator (container/heap)
│   ├── resp/                   RESP2 parser and writer
│   └── server/                 Redis-compatible command server
├── cmd/taukv-server/           server binary
└── docs/                       PLAN, DECISIONS, PROGRESS, BENCHMARKS
```

The public package is the module root so users write
`import "github.com/Ziyadin23/TauKV"` and call `taukv.Open(dir, opts)`.

## 2. Public API (sketch)

```go
db, err := taukv.Open("/path/to/dir", &taukv.Options{Sync: taukv.SyncAlways})
err = db.Put(key, value)
val, err := db.Get(key)          // taukv.ErrNotFound if absent
err = db.Delete(key)
b := new(taukv.Batch); b.Put(k1, v1); b.Delete(k2)
err = db.Write(b)                // atomic batch
it := db.Scan(start, end)        // [start, end), nil = unbounded
for it.Next() { it.Key(); it.Value() }
err = it.Err(); it.Close()
err = db.Close()
```

## 3. Internal keys and sequence numbers

Every write gets a monotonically increasing 56-bit sequence number. Internally,
entries are stored under an *internal key*:

```
internal key = user key || trailer
trailer      = uint64 little-endian (seq << 8 | kind)   kind: 0 = delete (tombstone), 1 = set,
                                                             2 = set with expiry
```

Internal keys sort by user key ascending, then by sequence number **descending**,
so the newest version of a key comes first. Sequence numbers give readers a
consistent snapshot (a read only sees entries with `seq <= snapshot`) and make
merging unambiguous (the highest sequence number wins).

## 4. Write path

```mermaid
flowchart TD
    C[Put / Delete / Write batch] --> WM[acquire write lock]
    WM --> R{memtable full?}
    R -- no --> W
    R -- yes --> F{frozen memtable<br/>still flushing?}
    F -- yes --> S[stall until flush finishes] --> F
    F -- no --> ROT[freeze memtable, sync + close its WAL,<br/>open new WAL + new memtable,<br/>wake flusher]
    ROT --> W
    W[assign seq numbers,<br/>append batch record to WAL] --> SY{fsync policy}
    SY -- always --> FS[fsync WAL] --> M
    SY -- batched / off --> M
    M[insert entries into<br/>active skip list] --> P[publish lastSeq] --> A[ack to caller]

    ROT -.-> FL[flusher goroutine:<br/>write frozen memtable to L0 SSTable,<br/>fsync, update manifest,<br/>delete old WAL]
    FL -.-> CP[compactor goroutine:<br/>L0→L1→L2... leveled compaction]
```

## 5. Read path

```mermaid
flowchart TD
    G[Get key] --> SN[grab refs to active memtable,<br/>frozen memtable, current version;<br/>snapshot = lastSeq under the same lock]
    SN --> AM{active memtable}
    AM -- found --> RES
    AM -- miss --> FM{frozen memtable}
    FM -- found --> RES
    FM -- miss --> L0[L0 SSTables newest → oldest]
    L0 --> BF{Bloom filter:<br/>maybe present?}
    BF -- definitely not --> NEXT[next file / next level]
    BF -- maybe --> IDX[binary search sparse index] --> BC{block in LRU cache?}
    BC -- yes --> SCAN[search block]
    BC -- no --> DISK[pread block, verify CRC32,<br/>insert into cache] --> SCAN
    SCAN -- found --> RES
    SCAN -- miss --> NEXT
    NEXT --> LN[L1..Ln: binary search for the one<br/>file whose range covers key] --> BF
    RES{entry kind} -- set --> V[return value]
    RES -- tombstone --> NF[ErrNotFound]
    NEXT -- nothing left --> NF
```

The first entry found (newest source first) decides the answer; a tombstone means
"not found" and stops the search.

## 6. WAL record format

Each memtable has its own WAL file `NNNNNN.log`. A WAL is a sequence of records:

```
+----------------+------------------+------------------+-------------------+
| length uint32  | CRC32-C(length)  | CRC32-C(payload) | payload (length B) |
+----------------+------------------+------------------+-------------------+
  4 bytes LE        4 bytes LE         4 bytes LE
```

The header has its own checksum so a corrupted length field is detected instead
of being mistaken for a torn tail. One record holds one atomic batch:

```
payload = seq uint64 | count uint32 | op * count
op      = kind uint8 | uvarint keyLen | key | [uvarint valueLen | value]   (no value for delete)
```

For set with expiry (D35), here and in SSTables, the value starts with the
expiry time: unix milliseconds, `uint64` big-endian.

Recovery reads records in order and stops cleanly at a **torn tail** of the newest
WAL file:

* fewer than 12 bytes left, or a header that is all zero bytes → end of log;
* a valid header whose payload runs past end of file → torn write, discard;
* a payload checksum mismatch on the **last** record of the file (damage to its
  payload or to its payload-checksum field) → torn write, discard;
* any other checksum mismatch (bad header CRC with non-zero bytes, or a bad
  payload followed by more data), or any damage in an older WAL file →
  `ErrCorruption`, `Open` fails.

### fsync policy (`Options.Sync`)

| mode | behaviour | survives process crash | survives power loss |
|------|-----------|------------------------|---------------------|
| `SyncAlways` | fsync before every write is acknowledged (concurrent writers share one fsync) | yes | yes |
| `SyncBatch`  | background fsync every `SyncInterval` (default 100 ms) | yes | loses up to one interval |
| `SyncOff`    | never fsync the WAL (OS decides) | yes | may lose recent writes |

All modes `write(2)` the record before acknowledging, so a `SIGKILL` never loses
an acknowledged write; only power loss / kernel crash distinguishes the modes.

## 7. SSTable file format

SSTables (`NNNNNN.sst`) are immutable, sorted by internal key.

```
+--------------+--------------+-----+--------------+---------------+--------------+---------+
| data block 0 | data block 1 | ... | data block n | filter block  | index block  | footer  |
+--------------+--------------+-----+--------------+---------------+--------------+---------+
```

Every block is followed by a 4-byte CRC32-C of its contents. A block handle
`(offset, size)` excludes the trailing checksum.

**Data block** (target `BlockSize`, default 4 KiB; a block may exceed the target
by one entry):

```
entry = uvarint keyLen | uvarint valueLen | internal key | value
```

Entries are stored without prefix compression and searched linearly — blocks are
small, so this keeps the format simple.

**Filter block**: a Bloom filter over all user keys in the file.

```
filter = bit array (m bits, m/8 bytes) | k uint8 (number of hash probes)
```

**Index block** — one entry per data block (the sparse index):

```
entry = uvarint keyLen | last internal key of block | uvarint offset | uvarint size
```

**Footer** — fixed 48 bytes at end of file:

```
index offset  uint64 | index size  uint64 |
filter offset uint64 | filter size uint64 |
entry count   uint64 | CRC32-C of the previous 40 bytes uint32 | magic uint32 "TKV1"
```

On open, the footer, index and filter are read and verified and kept in memory.
Data blocks are read on demand through the LRU block cache, and their checksum is
verified on every read from disk. Every byte of the file is covered by a checksum.

## 8. Manifest format

The manifest (`MANIFEST`) is a full snapshot of the live database state, rewritten
on every change: write `MANIFEST.tmp`, fsync it, rename it over `MANIFEST`, fsync
the directory.

```
magic "TKVMANI1" (8 bytes)
nextFileNumber uint64   — next number for any .log/.sst file
logNumber      uint64   — WALs with number >= logNumber hold unflushed data
lastSeq        uint64   — highest sequence number persisted in SSTables
fileCount      uint32
file * fileCount:
    level uint8 | fileNumber uint64 | fileSize uint64 |
    uvarint len | smallest internal key | uvarint len | largest internal key
CRC32-C of everything above (uint32)
```

On `Open`: read manifest (or start empty), open the listed SSTables, replay WAL
files with number ≥ `logNumber` into a memtable, flush that memtable to L0, write
a new manifest, and delete obsolete files (old WALs, unreferenced `.sst`,
leftover `MANIFEST.tmp`).

## 9. Compaction strategy — leveled

* **L0** holds freshly flushed files; their key ranges may overlap.
* **L1…L6** each hold non-overlapping files sorted by key; level *n* has a size
  budget of `LevelSizeBase × 10^(n-1)` (default base 10 MiB).
* Compaction triggers:
  * L0 has ≥ `L0CompactionTrigger` (default 4) files → merge **all** L0 files
    plus the overlapping L1 files into new L1 files;
  * otherwise the level with the highest `size / budget ≥ 1` → pick one file
    (round-robin by key) plus the overlapping files of the next level.
* Inputs are merged with a k-way merge (`container/heap`). For each user key only
  the newest version is kept (old versions are never needed by live readers,
  because readers hold references to the files they read). A tombstone is dropped
  when no deeper level contains the key's range; otherwise it is kept so it
  continues to hide older data.
* Outputs are split at `TargetFileSize` (default 2 MiB).
* A file from L1+ with no overlapping file in the next level is moved down
  without being rewritten (trivial move).
* Writes stall while L0 has ≥ `L0StopTrigger` (default 12) files.

## 10. Concurrency model

* **Writers** queue up; the writer at the head of the queue (the leader)
  combines the batches queued behind it (up to 1 MiB) into one WAL record,
  appends it, fsyncs once if `SyncAlways`, applies it to the memtable,
  publishes the new `lastSeq`, then wakes the others and hands leadership to
  the next queued writer (group commit). A queued write may also be a
  function (`DB.Update`), which the leader calls in queue order to read and
  produce writes (D34).
* **Skip list**: single writer, many lock-free readers. Nodes are never removed or
  modified after insertion; links are `atomic.Pointer`s. Readers never lock.
* **DB state** (`active memtable`, `frozen memtable`, `current version`) is
  guarded by a `sync.RWMutex` held only to swap or copy pointers, never during I/O.
* **Versions**: the set of live SSTables is an immutable `version`. Readers and
  iterators take a reference; flush and compaction build a new version and swap
  it in. Each SSTable is reference-counted by the versions that contain it and is
  closed and deleted only when the last version containing it is released.
  Therefore **readers never block on compaction**, and compaction never deletes a
  file a reader is using.
* **Background goroutines**: one flusher (frozen memtable → L0), one compactor
  (one compaction at a time), and for `SyncBatch` a periodic WAL syncer.
* A background error (e.g. disk full, corruption found during compaction) is
  sticky: later writes return it; reads continue to work.

### Locks

| lock | protects | held during I/O? |
|------|----------|------------------|
| `queueMu` | the queue of pending writes | no (never held while taking another lock) |
| `writeMu` | WAL append, memtable insert, memtable rotation | yes — WAL write/fsync, creating a new WAL |
| `manifestMu` | building and installing a new version | yes — manifest write |
| `mu` (RWMutex) + `bgCond` | `mem`, `imm`, `current`, `nextFileNum`, `bgErr`, `closing` | no |
| block cache mutex | LRU list and map | no |

Lock order: `writeMu → mu` and `manifestMu → mu`. The flusher, compactor and
syncer never take `writeMu`, so a writer may wait on `bgCond` (memtable full
while the previous one is still flushing, or L0 full) while holding `writeMu`
without deadlock.

### Snapshot reads

A read copies `mem`, `imm` and `current` (taking a version reference) under a
read lock and loads `lastSeq` (atomic) before releasing it. Every entry with
`seq <= lastSeq` was inserted before `lastSeq` was published, and because
rotation, flush installs and compaction installs all take the lock
exclusively, none of them can run between the copy and the load: the entries
live in one of the three captured places. Loading `lastSeq` first would be
wrong, since a flush or compaction in between drops the shadowed versions
(D14) that the older snapshot still needs. The read then runs without any
lock and ignores entries with a higher sequence number, so `Get` and
`Scan` see a consistent point-in-time view and a batch is visible all at once.

## 11. Corruption handling

Every on-disk structure carries a CRC32-C checksum (WAL record headers and
payloads, SSTable blocks, filter, index, footer, manifest). A mismatch is
returned as an error wrapping `taukv.ErrCorruption`; corrupted bytes are never
returned as data. The only tolerated damage is a torn final WAL record (see §6),
which is an expected outcome of a crash during a write.

## 12. Server

`taukv-server` speaks RESP2 over TCP: `PING`, `GET`, `SET`, `DEL`, `EXISTS`,
`MGET`, `MSET`, `DBSIZE`, `INFO`, `SCAN` (sorted, with `MATCH`/`COUNT` and TauKV
`START`/`END` range options), the other string commands and the expiry commands
(see the README for the full list), plus the small set of commands `redis-cli` and
`redis-benchmark` issue at startup (`COMMAND`, `CONFIG GET`, `SELECT 0`, `QUIT`).
Pipelined commands are executed in order and replies are flushed when the input
buffer is drained. A run of consecutive pipelined `SET`s without options is committed as one
batch (one WAL record, one fsync), like Redis's single fsync per event-loop
iteration. The server has a connection limit and shuts down gracefully on
SIGINT/SIGTERM (stop accepting, finish in-flight commands, close the DB).

## 13. Testing strategy

* Unit tests per package, fuzz tests (skip list, WAL decoder, SSTable block
  decoder, RESP parser).
* Model tests: random operations against TauKV and a `map` model, with small
  memtable/file sizes to force many flushes and compactions.
* Crash harness (`crash_test.go`): the test binary re-executes itself as a
  child that applies a seeded, deterministic stream of operations and prints
  `ack N` after each one returns. The parent SIGKILLs it after a random delay
  (80% during writes, 20% possibly during recovery), replays the same stream
  up to the last ack into a model, reopens the database and requires its
  contents to equal the model — allowing only the single in-flight operation
  to be present or absent. Sync mode rotates through always/batch/off.
* Corruption tests: random byte flips in WAL and SSTable files must be detected.
* Everything runs with `-race`; `go vet` and `staticcheck` in CI.
