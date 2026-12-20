# Benchmarks

All numbers were measured on one laptop, on 2026-12-08, at commit `fb9e732`
(the engine code is unchanged since). They are useful for comparing
configurations on this machine, not as absolute figures: the laptop runs a
power-saving CPU governor, has a QLC SSD, and repeated runs vary by up to 2×
between sessions. Every table reports the **median** of several runs; ranges
are given where the spread matters.

## Machine

| | |
|---|---|
| CPU | AMD Ryzen 7 5800H, 8 cores / 16 threads, `powersave` governor, platform profile `quiet` |
| Memory | 15 GiB |
| Disk | Intel SSDPEKNU512GZ NVMe (QLC), btrfs |
| OS | Fedora, Linux 7.3.4 |
| Go | 1.26.11 |
| Redis | 7.4.12 (official image), run with rootless podman 5.8.9, host networking |
| Client | redis-benchmark 7.4.12 from the same image, host networking |

`/tmp` is a tmpfs on this machine, where `fsync` costs nothing. All
benchmarks below keep their data on the NVMe drive (`TMPDIR` / `DATA_DIR`
point to `~/.cache/taukv-bench`).

## 1. Engine benchmarks (Go)

16-byte keys, 100-byte values, default options (4 MiB memtable, 4 KiB blocks,
10 Bloom bits per key, 8 MiB block cache) unless stated. Read benchmarks run
against 200,000 keys (about 26 MB) loaded beforehand and fully compacted.

```sh
TMPDIR=~/.cache/taukv-bench go test -run '^$' -bench . -benchtime 2s -count 5 .
```

| benchmark | median | range (5 runs) | notes |
|-----------|--------|----------------|-------|
| `PutSequential` (1 writer, `SyncOff`) | 12.0 µs/op | 6.4 – 14.1 µs | see note below |
| `PutRandom` (1 writer, `SyncOff`) | 7.35 µs/op | 7.3 – 7.4 µs | 136k writes/s |
| `PutRandomParallel/sync=off` (16 writers) | 4.47 µs/op | 3.1 – 8.6 µs | 224k writes/s in total |
| `PutRandomParallel/sync=always` (16 writers) | 421 µs/op | 292 – 490 µs | 2.4k writes/s; each group commit waits for one fsync |
| `GetRandomHit` | 6.46 µs/op | 6.3 – 6.5 µs | data is 3× the block cache |
| `GetRandomMiss/bloom=on` | 0.47 µs/op | 0.44 – 1.04 µs | 0.008 block reads per lookup |
| `GetRandomMiss/bloom=off` | 3.74 µs/op | 3.65 – 3.85 µs | 0.92 block reads per lookup |
| `Scan100` (100 keys from a random start) | 16.1 µs/op | 15.7 – 16.5 µs | 6.2M keys/s |
| `ScanFull` (200,000 keys) | 28.2 ms/op | 27.6 – 28.8 ms | 7.1M keys/s |

**What the numbers say**

- **Single-writer puts** cost about 7 µs, and most of that is the `write(2)`
  system call that appends each record to the WAL (a CPU profile shows
  syscalls at 35% of all samples, then skip list insertion and allocation).
  TauKV makes one `write(2)` per commit on purpose: it is what lets every
  acknowledged write survive a process crash, even with `SyncOff`. Concurrent
  writers share that call through group commit, which is why 16 writers reach
  224k writes/s.
- **`SyncAlways`** is bounded by fsync latency. On this QLC drive under btrfs
  one fsync takes several milliseconds; group commit spreads it over all
  waiting writers, but the throughput is still two orders of magnitude below
  `SyncOff`.
- **Sequential inserts measured slower than random inserts** in this
  session (12.0 vs 7.35 µs). A later investigation (2026-12-19) could not
  reproduce it on either this commit or the current one: sequential puts took
  6.1–6.4 µs and random puts 6.8–7.0 µs, with no write stalls in either. The
  earlier figure most likely reflects a disturbed session; see section 3.
- **Point reads that hit** cost about 6.5 µs: the data set is three times the
  block cache, so most lookups read a 4 KiB block with `pread` (served by the
  OS page cache), verify its CRC and scan it linearly.

### Bloom filters

Missing keys that fall inside the key range of the tables:

| | block reads per lookup | time per lookup |
|---|---|---|
| Bloom filters on (10 bits/key) | 0.0079 | 0.47 µs |
| Bloom filters off | 0.92 | 3.74 µs |

The filter avoids **99.1%** of the disk reads for absent keys (the remaining
0.8% are false positives, matching the theoretical rate for 10 bits per key),
making those lookups about **8× faster**. The block cache was disabled for
this benchmark so that every block read reaches the file. Without filters,
0.92 rather than 1 read per lookup are needed because some missing keys fall
between two tables' key ranges.

### Write amplification

```sh
TMPDIR=~/.cache/taukv-bench TAUKV_BENCH_WA=1 go test -run TestWriteAmplification -v .
```

One million 116-byte writes per workload (118 MB of keys and values), default
options, measured after all compactions finished:

| workload | WAL | flush | compaction | total write amp. | flush + compaction only | final shape |
|----------|-----|-------|------------|------------------|-------------------------|-------------|
| sequential inserts | 142 MB | 126 MB | 0 MB | 2.27 | 1.06 | L1 9 MB, L2 103 MB, L3 14 MB |
| random inserts | 143 MB | 126 MB | 606 MB | 7.35 | 6.15 | L1 9 MB, L2 104 MB, L3 13 MB |
| random overwrites of 250k keys | 142 MB | 120 MB | 286 MB | 4.65 | 3.44 | L1 9 MB, L2 31 MB |

- The WAL writes about 1.2× the user data (record header, batch header and
  length prefixes).
- **Sequential** keys never overlap existing files, so every compaction is a
  *trivial move*: the files change level in the manifest without being
  rewritten. This includes L0→L1 when the L0 files overlap neither each other
  nor L1 (measured at the current commit; at v0.1.0, L0→L1 always rewrote the
  data, giving 126 MB of compaction and a total of 3.33).
- **Random** keys overlap every level, so data is rewritten each time it moves
  down: about 4.8 extra copies with only three levels in use. Leveled
  compaction trades this write cost for reads that touch at most one file per
  level.
- **Overwrites** shrink as they are compacted (older versions are dropped), so
  less data moves down and write amplification is lower than for inserts.

## 2. TauKV server vs Redis (redis-benchmark)

Both servers ran on the same machine, one at a time, with fresh data
directories on the NVMe drive. Redis ran from the official image with its
append-only file enabled, to match TauKV's write-ahead log:

| durability | TauKV | Redis |
|------------|-------|-------|
| batched fsync | `taukv-server -sync batch` (fsync every 100 ms) | `redis-server --appendonly yes --appendfsync everysec --save ""` |
| fsync every write | `taukv-server -sync always` | `redis-server --appendonly yes --appendfsync always --save ""` |

Client: 50 connections, 4 client threads, 100-byte values, random keys from a
100,000-key space (`SET` runs first, so most `GET`s hit), 1,000,000 requests
per run (4,000,000 with pipelining), 3 runs per row:

```sh
redis-benchmark -p <port> -t set,get -n 1000000 -c 50 -r 100000 -d 100 -P 1 --threads 4 --csv
redis-benchmark -p <port> -t set,get -n 4000000 -c 50 -r 100000 -d 100 -P 16 --threads 4 --csv
```

The whole comparison is scripted in
[`scripts/bench-redis.sh`](../scripts/bench-redis.sh).

### Batched fsync (`-sync batch` vs `appendfsync everysec`)

| test | server | requests/s | p50 | p99 | max |
|------|--------|-----------:|----:|----:|----:|
| SET | TauKV | 102,501 | 0.29 ms | 1.06 ms | 66 ms |
| SET | Redis | 76,899 | 0.60 ms | 1.15 ms | 15 ms |
| GET | TauKV | 181,752 | 0.16 ms | 0.29 ms | 4.6 ms |
| GET | Redis | 86,934 | 0.54 ms | 1.02 ms | 1.8 ms |
| SET, pipeline 16 | TauKV | 665,890 | 0.96 ms | 5.02 ms | 56 ms |
| SET, pipeline 16 | Redis | 456,413 | 1.49 ms | 3.63 ms | 23 ms |
| GET, pipeline 16 | TauKV | 1,453,488 | 0.39 ms | 1.46 ms | 4.9 ms |
| GET, pipeline 16 | Redis | 726,744 | 0.95 ms | 1.89 ms | 3.8 ms |

TauKV SET without pipelining varied between 93k and 167k requests/s across
the three runs; Redis stayed within 0.01%.

### fsync on every write (`-sync always` vs `appendfsync always`)

| test | server | requests/s | p50 | p99 | max |
|------|--------|-----------:|----:|----:|----:|
| SET | TauKV | 7,647 | 4.14 ms | 18.9 ms | 667 ms |
| SET | Redis | 10,563 | 3.44 ms | 14.8 ms | 779 ms |
| GET | TauKV | 137,836 | 0.18 ms | 0.58 ms | 3.9 ms |
| GET | Redis | 71,393 | 0.55 ms | 1.62 ms | 4.8 ms |
| SET, pipeline 16 | TauKV | 89,692 | 6.15 ms | 19.3 ms | 959 ms |
| SET, pipeline 16 | Redis | 126,723 | 5.40 ms | 18.3 ms | 71 ms |
| GET, pipeline 16 | TauKV | 940,734 | 0.53 ms | 2.80 ms | 9.7 ms |
| GET, pipeline 16 | Redis | 532,623 | 1.09 ms | 3.51 ms | 6.5 ms |

### Why TauKV is faster or slower in each case

**GET: TauKV about 2× faster.** This is not because TauKV's read path is
cheaper than Redis's — a Redis GET is a hash table lookup in memory, while a
TauKV GET searches a skip list and may read and checksum a block. TauKV wins
because it uses many cores: each connection is served by its own goroutine,
so 50 connections spread over 16 hardware threads. Redis executes commands on
a single thread (its optional I/O threads are off by default), and that one
core is saturated at 70–90k requests/s here. Per request, TauKV spends more
CPU; it simply has more of it available. The whole 100,000-key data set
(about 12 MB) also fits in TauKV's memtable, block cache and the OS page
cache, so no GET waits for the disk. A data set much larger than memory
would change this picture for both servers.

**SET with batched fsync: TauKV 1.3–1.5× faster, with worse tail latency.**
Parsing and executing commands again happens on many cores. Writes are then
serialized through the WAL, but group commit combines writes from different
connections into one `write(2)`, and a pipelined run of SETs from one
connection is committed as a single batch. The cost shows in the tail: the
maximum latency is 56–66 ms against Redis's 15–23 ms. Those spikes come from
background work — memtable rotation, flushes and compactions all write and
fsync files on the same drive — and from occasional write stalls when a full
memtable has to wait for the previous flush. Redis has no such background
work in this configuration, which is also why its throughput hardly varies
between runs while TauKV's does.

**SET with fsync on every write: Redis 1.4× faster.** Both servers are
bounded by fsync latency (p50 3–4 ms on this drive), and both amortize it:
Redis fsyncs once per event-loop iteration for all clients, TauKV once per
commit group. TauKV loses here because it issues more fsyncs than the WAL
alone needs: every flush (each 4 MiB of data) fsyncs a new SSTable, the
manifest and the directory, and every compaction fsyncs its output files and
the manifest. On btrfs an fsync is expensive and they queue behind each
other, so WAL fsyncs wait longer. With pipelining the gap stays similar
(90k vs 127k), and TauKV shows a 959 ms worst case caused by a write stall
while L0 was full.

**What would close the gaps:** for `-sync always`, issuing flush and
compaction fsyncs less often or with lower priority than WAL fsyncs; for tail
latency, a larger memtable or more than one frozen memtable (so writers do
not wait for a flush), and running compactions concurrently.

## 3. Changes since v0.1.0

Measured on 2026-12-19 on the same machine, with each change compared against
the commit before it in interleaved runs (5–6 repetitions, medians and
ranges). The machine was noisier than on 2026-12-08: maximum latencies of
0.5–3 s appeared in every variant, so only differences that held across
repetitions are listed.

`BenchmarkPutLatency` (random 116-byte puts) reports per-operation
percentiles and the time writers spent stalled:

```sh
TMPDIR=~/.cache/taukv-bench go test -run '^$' -bench PutLatency -benchtime 600000x -count 5 .
```

| change | what it measured | before | after |
|--------|------------------|--------|-------|
| L0→L1 trivial moves | write amp., sequential inserts | 3.33 | 2.27 |
| Queue of frozen memtables (`MaxFrozenMemtables`, default 2) | write stalls, 8 writers, `SyncOff`, 1.5M puts | 13 | 5 |
| Old WAL synced and closed in the background on rotation | max latency, 1 writer, `SyncOff` | 43.8 ms (12–226) | 15.9 ms (6.7–110) |
| Directory of a new WAL synced on its first sync | max latency, 1 writer, `SyncOff` | 16.9 ms (12–2000) | 0.49 ms (0.36–2800) |
| SSTable writeback started every 1 MiB | max latency, `SyncBatch`, 1 / 8 writers | 26.9 / 42.0 ms | 3.4 / 2.8 ms |
| SSTable writeback started every 1 MiB | p99.9, `SyncBatch`, 8 writers | 572 µs | 238 µs |
| 2 concurrent compactions instead of 1 (not the default) | write amp., random inserts / overwrites | 7.26–7.35 / 4.65 | 7.58–8.42 / 4.87–4.93 |

- p50, p99 and p99.9 did not change with the frozen-memtable queue (about
  6 / 14 / 28 µs for one writer and 25 / 82 / 200–450 µs for eight): flush
  stalls were never the cause of those percentiles. The queue removes most
  flush stalls; the remaining long stalls come from the L0 stop trigger, that
  is, from compaction throughput.
- A LevelDB-style slowdown (a 1 ms delay per write while L0 is near the stop
  trigger) cut the maximum but raised p99 at 8 writers from 81 µs to 1.1 ms
  and lowered throughput by 40%, so it was not adopted.
- Durable SETs (`-sync always`) did not measurably change, in
  `BenchmarkPutRandomParallel/sync=always` or in redis-benchmark: the runs
  were bimodal on this machine and the differences reversed between batches.
  The 1.4× gap to Redis in section 2 is still open.
- Concurrent compactions (`MaxConcurrentCompactions` 2 or 3) left p50, p99
  and p99.9 unchanged at 8 writers. Multi-second stalls appeared in 2 of 13
  runs with one compactor and in 0–1 of 13 with two, too few to call. The
  default stays at one compactor.

## Reproducing

```sh
# Engine benchmarks
TMPDIR=~/.cache/taukv-bench go test -run '^$' -bench . -benchtime 2s -count 5 .
TMPDIR=~/.cache/taukv-bench TAUKV_BENCH_WA=1 go test -run TestWriteAmplification -v .

# Server vs Redis (needs podman or docker; writes bench-redis.csv)
scripts/bench-redis.sh
```
