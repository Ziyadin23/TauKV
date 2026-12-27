# TauKV

[![CI](https://github.com/Ziyadin23/TauKV/actions/workflows/ci.yml/badge.svg)](https://github.com/Ziyadin23/TauKV/actions/workflows/ci.yml)

TauKV is an LSM-tree key-value storage engine written in Go, plus a server
that speaks the Redis protocol (RESP2) so `redis-cli`, `redis-benchmark` and
Redis client libraries can talk to it.

- **Embeddable engine** (`import "github.com/Ziyadin23/TauKV"`): byte-string
  keys and values, kept in sorted order, with point reads, atomic batches,
  range scans over consistent snapshots and optional expiry times.
- **Standard library only.** The skip list, write-ahead log, SSTable format,
  Bloom filter, LRU block cache, manifest, k-way merge and leveled compaction
  are all implemented here.
- **Crash-safe.** Every on-disk structure carries a CRC32-C checksum. A
  crash-test harness SIGKILLs a writing process 1,000 times and checks that
  every acknowledged write survives and nothing corrupted is ever returned.
- **Redis-compatible server** (`taukv-server`): string commands including
  atomic counters and conditional writes, key expiry, `SCAN` (in sorted order, with key
  ranges), pipelining and graceful shutdown. See [commands](#commands).

## Quick start

### Docker

```sh
docker build -t taukv .
docker run --rm -p 6380:6380 -v taukv-data:/data taukv
```

### go install

```sh
go install github.com/Ziyadin23/TauKV/cmd/taukv-server@latest
taukv-server -dir ./data            # listens on 127.0.0.1:6380
```

Prebuilt binaries for Linux, macOS and Windows are attached to each
[release](https://github.com/Ziyadin23/TauKV/releases).

Server flags:

| flag | default | meaning |
|------|---------|---------|
| `-addr` | `127.0.0.1:6380` | listen address (binds to localhost by default; see `-password` and `-tls-cert`/`-tls-key`) |
| `-dir` | `taukv-data` | database directory |
| `-sync` | `batch` | WAL fsync policy: `always`, `batch` or `off` (see [crash safety](#crash-safety)) |
| `-sync-interval` | `100ms` | fsync period for `-sync=batch` |
| `-maxclients` | `10000` | connection limit |
| `-memtable-size` | `4194304` | bytes buffered in memory before a flush |
| `-cache-size` | `67108864` | block cache size in bytes |
| `-bloom-bits` | `10` | Bloom filter bits per key (negative disables) |
| `-block-size` | `4096` | target SSTable data block size in bytes |
| `-max-frozen-memtables` | `2` | maximum full memtables queued for flush |
| `-l0-compaction-trigger` | `4` | L0 file count that triggers compaction into L1 |
| `-l0-stop-trigger` | `12` | L0 file count at which writes stall |
| `-level-size-base` | `10485760` | target size budget of L1 in bytes |
| `-target-file-size` | `2097152` | target SSTable size in bytes during compaction |
| `-max-concurrent-compactions` | `1` | number of background compaction workers |
| `-expiry-check-interval` | `1s` | active expiry scan interval (negative disables) |
| `-password` | `""` | require `AUTH` password (falls back to `TAUKV_PASSWORD` env var) |
| `-tls-cert` | `""` | path to PEM-encoded TLS certificate file (requires `-tls-key`) |
| `-tls-key` | `""` | path to PEM-encoded TLS private key file (requires `-tls-cert`) |
| `-idle-timeout` | `0` | close idle client connections after this duration (`0` disables) |
| `-read-timeout` | `0` | maximum duration to read a client command (`0` disables) |
| `-write-timeout` | `0` | maximum duration to flush replies to a client (`0` disables) |

### redis-cli

```console
$ redis-cli -p 6380
127.0.0.1:6380> SET user:1 alice
OK
127.0.0.1:6380> MSET user:2 bob user:3 carol item:1 lamp
OK
127.0.0.1:6380> MGET user:1 user:9
1) "alice"
2) (nil)
127.0.0.1:6380> SCAN 0 MATCH user:* COUNT 100
1) "0"
2) 1) "user:1"
   2) "user:2"
   3) "user:3"
127.0.0.1:6380> SCAN 0 START user:2 END user:3
1) "0"
2) 1) "user:2"
```

`SCAN` returns keys in sorted order. Besides `MATCH` and `COUNT` it accepts
two TauKV extensions, `START key` and `END key`, that limit the scan to the
range `[START, END)`. Cursors are numbers, so `redis-cli --scan` works too.

## Commands

| group | commands |
|-------|----------|
| read | `GET`, `MGET`, `EXISTS`, `STRLEN`, `GETRANGE`, `TYPE` |
| write | `SET key value [NX \| XX] [GET] [EX s \| PX ms \| EXAT time \| PXAT ms-time \| KEEPTTL]`, `SETEX`, `PSETEX`, `SETNX`, `GETSET`, `GETDEL`, `MSET`, `MSETNX`, `DEL`, `UNLINK`, `RENAME`, `RENAMENX`, `APPEND`, `SETRANGE` |
| expiry | `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` (each with `NX \| XX \| GT \| LT`), `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST`, `GETEX` |
| counters | `INCR`, `DECR`, `INCRBY`, `DECRBY`, `INCRBYFLOAT` |
| keyspace and server | `SCAN`, `KEYS`, `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `SELECT`, `AUTH`, `INFO`, `CONFIG GET`, `COMMAND`, `PING`, `ECHO`, `QUIT` |

Replies and error messages follow Redis 7. Commands that read a value before
writing it are atomic: concurrent `INCR`s or `APPEND`s on one key never lose
an update, and with `-sync=always` they share fsyncs like other writes. `INCRBYFLOAT` computes with the 64-bit mantissa that Redis uses on
x86-64, so it prints the same digits. To compare the replies with a real Redis
(its database is flushed):

```sh
TAUKV_REDIS_ADDR=127.0.0.1:6379 go test -run RedisCompat ./internal/server
```

## Expiry

A key can be given a time to live, with the same commands, replies and errors
as in Redis. `INCR`, `APPEND`, `SETRANGE` and the other commands that change
a value keep its expiry; `SET` (without `KEEPTTL`), `GETSET` and `MSET` clear
it. In a Go program:

```go
err = db.PutWithExpiry(key, value, time.Now().Add(time.Hour))
value, expireAt, err := db.GetWithExpiry(key) // zero expireAt: never expires
```

`Batch` and `Tx` have `PutWithExpiry` too. Where TauKV differs from Redis:

- **Active expiry.** An expired key is invisible to every read at once. In the
  background, a periodic check controlled by `Options.ExpiryCheckInterval` /
  `-expiry-check-interval` (default `1s`; negative disables it) rotates an
  active memtable holding expired entries when the flush queue is idle and
  triggers expiry-driven compaction for SSTables whose earliest expiry time has
  passed (including in-place compaction at L6). Reopened SSTables have their
  expiry metadata discovered lazily in the background without changing the
  on-disk format. `DBSIZE` counts only live keys, whereas Redis also counts
  expired keys it has not deleted yet.
- **The clock is the machine's.** Expiry times are absolute wall-clock times
  in unix milliseconds, as Redis persists them. If the clock is set forward,
  keys expire early, and compaction may remove them for good. If it is set
  back, an expired key that has not been compacted yet reappears.
- **Changing only the expiry rewrites the value.** `EXPIRE`, `PERSIST` and
  `GETEX` cost a write of the whole value.

**Upgrading is one-way.** v0.3.0 opens databases written by v0.2.0, and writes
the same data as long as no key is given an expiry. Once one is, v0.2.0 cannot
read the database: it reports corruption, on opening it or on reading the
affected keys.

## Embedding

```go
package main

import (
	"errors"
	"fmt"
	"log"

	taukv "github.com/Ziyadin23/TauKV"
)

func main() {
	db, err := taukv.Open("data", &taukv.Options{Sync: taukv.SyncAlways})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.Put([]byte("fruit:apple"), []byte("red")); err != nil {
		log.Fatal(err)
	}

	// Batches are atomic: readers and crash recovery see all or nothing.
	var b taukv.Batch
	b.Put([]byte("fruit:banana"), []byte("yellow"))
	b.Put([]byte("fruit:cherry"), []byte("dark red"))
	b.Delete([]byte("fruit:apple"))
	if err := db.Write(&b); err != nil {
		log.Fatal(err)
	}

	// Update reads and writes atomically; no other write comes in between.
	if err := db.Update(func(tx *taukv.Tx) error {
		colour, err := tx.Get([]byte("fruit:banana"))
		if err != nil {
			return err
		}
		tx.Put([]byte("fruit:banana"), append(colour, ", ripe"...))
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	if _, err := db.Get([]byte("fruit:apple")); errors.Is(err, taukv.ErrNotFound) {
		fmt.Println("apple is gone")
	}

	// Range scan over [start, end) on a consistent snapshot.
	it := db.Scan([]byte("fruit:"), []byte("fruit;"))
	defer it.Close()
	for it.Next() {
		fmt.Printf("%s = %s\n", it.Key(), it.Value())
	}
	if err := it.Err(); err != nil {
		log.Fatal(err)
	}
}
```

For consistent multi-key reads and scans at a single point in time (with a
frozen expiry clock), use `db.NewSnapshot()` and close the snapshot when done.
The zero value of `Options` is valid. The fields you are most likely to
change are `Sync`, `MemtableSize`, `BloomBitsPerKey` and `BlockCacheSize`; see
[options.go](options.go). `db.Stats()` reports level sizes, flush and
compaction counts, expiry reclamation counts, cache hits, Bloom filter savings
and write amplification.

## Architecture

```mermaid
flowchart LR
    subgraph clients
        RC[redis-cli / clients] -- RESP2 over TCP --> SRV[taukv-server]
        APP[Go program]
    end
    SRV --> API
    APP --> API
    API[taukv API<br/>Put · Get · Delete · Write · Scan]
    API -- 1 append --> WAL[(WAL<br/>NNNNNN.log)]
    API -- 2 insert --> MEM[active memtable<br/>skip list]
    MEM -- full: freeze --> IMM[frozen memtables<br/>queue, default 2]
    IMM -- background flush --> L0
    subgraph SSTables
        L0[L0 · overlapping files] -- compaction --> L1[L1 · sorted, 10 MiB]
        L1 -- compaction --> L2[L2 · 100 MiB] -- … --> L6[L6]
    end
    MAN[(MANIFEST<br/>live files, log number)] -.-> SSTables
    CACHE[LRU block cache] -.-> SSTables
```

**Write path:** a write is appended to the write-ahead log (one `write(2)`;
concurrent writers are combined into one record and share one fsync), then
inserted into the active memtable, a lock-free skip list. When the memtable
reaches its size limit it is frozen, a new memtable and WAL take over, and a
background goroutine writes frozen memtables to L0 SSTables, oldest first.
Writers wait only when the queue of frozen memtables is full.

**Read path:** active memtable → frozen memtables newest to oldest → L0 files newest to oldest →
one file per deeper level. A table whose Bloom filter rules the key out is
skipped without reading any block. Data blocks go through a sharded LRU cache.

**Compaction:** leveled. When L0 has 4 files they are merged with the
overlapping L1 files; when a deeper level exceeds its size budget (10× the
level above) one of its files is merged into the next level. Merging is a
k-way merge with `container/heap`; overwritten values are dropped, and
tombstones are dropped once no deeper level can hold the key.

**Concurrency:** readers never take a lock during I/O and never wait for
compaction: they pin an immutable *version* (the set of live files) with a
reference count, and files are deleted only when the last version using them
is released. Every write gets a sequence number, so `Get` and `Scan` read a
consistent snapshot. The locking model is documented in
[docs/PLAN.md](docs/PLAN.md#10-concurrency-model).

## File formats

All integers are little-endian; all checksums are CRC32-C.

| file | layout |
|------|--------|
| `NNNNNN.log` (WAL) | records of `length u32 · CRC(length) u32 · CRC(payload) u32 · payload`; a payload is an atomic batch `seq u64 · count u32 · ops` |
| `NNNNNN.sst` (SSTable) | `data blocks · Bloom filter block · index block · 48-byte footer`; every block is followed by its CRC; the index has one entry per data block (its last key and location) |
| `MANIFEST` | the live files of each level with their key ranges, the next file number, the oldest WAL still needed and the last sequence number, followed by a CRC; rewritten atomically (write temp file, fsync, rename, fsync directory) |

Keys inside the engine are *internal keys*: the user key followed by 8 bytes
holding `sequence << 8 | kind`, where kind is delete, set or set with expiry
(the stored value then starts with the expiry time). The full byte-level
specification is in [docs/PLAN.md](docs/PLAN.md).

## Crash safety

Every acknowledged write has been handed to the operating system with
`write(2)` before `Put` returns, so **a process crash never loses an
acknowledged write in any mode**. The fsync policy decides what survives a
power failure or kernel crash:

| `Options.Sync` / `-sync` | fsync | survives power loss |
|--------------------------|-------|---------------------|
| `SyncAlways` / `always` | before every write is acknowledged (shared by concurrent writers) | every acknowledged write |
| `SyncBatch` / `batch` | every `SyncInterval` (100 ms) in the background | all but the last interval |
| `SyncOff` / `off` | never for the WAL; the OS decides | not guaranteed |

SSTables and the manifest are always fsynced before the WAL they replace is
deleted, whatever the mode.

On recovery a torn final WAL record — the expected result of a crash during a
write — is discarded. Any other checksum mismatch, in any file, is reported as
an error wrapping `taukv.ErrCorruption`; damaged bytes are never returned as
data. A corruption found by a background compaction stops further writes
(they return the error) while reads continue.

### How this is tested

- **Crash test** ([crash_test.go](crash_test.go)): a child process applies a
  seeded stream of writes and reports each acknowledged one; the parent kills
  it with SIGKILL at a random moment (during writes, flushes, compactions or
  recovery), reopens the database and requires its contents to equal the
  model exactly, allowing only the one in-flight write to be present or not.
  **1,000 kill cycles, 498,195 acknowledged operations verified, 0 lost, 0
  corrupted.** The test runs on every push in CI.
- **Corruption tests** ([corruption_test.go](corruption_test.go)): random byte
  flips in WAL files (every flip is reported or, in the final record, dropped
  as a torn write), SSTables (200/200 detected, at Open or on read, never a
  wrong value), the manifest, a missing table, and corruption met during
  compaction.
- **Model tests**: random puts, deletes and batches checked against a Go map
  while flushes, compactions and reopens happen.
- **Fuzz tests** for the skip list, WAL decoder, batch decoder, SSTable reader,
  RESP parser and glob matcher. Everything runs with `-race`.

## Benchmarks

Measured on a laptop (Ryzen 7 5800H, QLC NVMe, btrfs) with `redis-benchmark`
against TauKV and Redis 7.4 on the same machine (50 connections, 100-byte
values, median of 3 runs):

| test | TauKV `-sync batch` | Redis AOF `everysec` | TauKV `-sync always` | Redis AOF `always` |
|------|--------------------:|---------------------:|---------------------:|-------------------:|
| SET | 102k req/s | 77k | 7.6k | 10.6k |
| GET | 182k | 87k | 138k | 71k |
| SET, pipeline 16 | 666k | 456k | 90k | 127k |
| GET, pipeline 16 | 1.45M | 727k | 941k | 533k |

TauKV wins on throughput because it executes commands on all cores while
Redis uses one thread. Redis wins when every write is fsynced, because
TauKV's flushes and compactions add fsyncs of their own, and Redis has much
steadier tail latency. Engine numbers: Bloom filters avoid 99% of disk reads
for missing keys (8× faster lookups); write amplification is 2.3 for
sequential and 7.4 for random inserts (WAL included).

Full numbers, commands and analysis: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Design decisions

Each important decision is recorded with its alternatives in
[docs/DECISIONS.md](docs/DECISIONS.md). The main ones:

- **Sequence numbers in every key** give snapshot reads and let the skip list
  be append-only and lock-free for readers.
- **A full-snapshot manifest** rewritten atomically, instead of an append-only
  edit log: simpler recovery for a small cost per flush.
- **A WAL header with its own checksum**, so a damaged length is reported as
  corruption instead of being mistaken for the end of the log.
- **Group commit**: concurrent writers share one WAL record and one fsync;
  the server also commits a pipelined run of unconditional `SET`, `SETEX` and
  `PSETEX` commands as one batch.
- **Reference-counted versions** so compaction never blocks or breaks readers.
- **Numeric `SCAN` cursors backed by a server-side table**, so `SCAN` is
  sorted and O(log n) per page while `redis-cli --scan` still works.

## Known limitations

- Single node, no replication; one database (`SELECT 0` only).
- No data types other than strings.
- `DB.Update`, which read-modify-write commands use, runs its function while
  writes are held up, so one that reads from disk delays every writer.
- `DBSIZE`, `KEYS` and `FLUSHDB`/`FLUSHALL` scan every key (O(n));
  `DEL`/`UNLINK`/`EXISTS` counts are computed with a lookup per key.
- `SCAN` cursors are kept in a server-side table of the 10,000 most recent; an
  older cursor returns an error.
- Data blocks are neither compressed nor prefix-encoded.
- Sustained heavy random writes can stall writers while L0 is full: an
  L0→L1 compaction rewrites all of L1. Compactions run one at a time by
  default (`MaxConcurrentCompactions` allows more).
- Keys are at most 64 KiB and values at most 64 MiB (Redis allows 512 MiB).
- File locking (preventing two processes from opening one directory) is
  implemented on Unix only.

## Project layout

```
.                      package taukv: DB, Batch, Iterator, Options, compaction, recovery
cmd/taukv-server/      server binary
internal/base          internal key encoding and comparator
internal/memtable      skip list and memtable
internal/wal           write-ahead log
internal/sstable       SSTable writer and reader
internal/bloom         Bloom filter
internal/cache         LRU block cache
internal/manifest      manifest encoding and atomic writes
internal/iterator      k-way merging iterator
internal/resp          RESP2 protocol
internal/server        command handling
docs/                  PLAN, DECISIONS, PROGRESS, BENCHMARKS
```

Development: `go vet ./... && staticcheck ./... && go test -race ./...`
(the crash test runs unless `-short` is given; `scripts/fuzz.sh` runs every
fuzz target).

## License

MIT — see [LICENSE](LICENSE).
