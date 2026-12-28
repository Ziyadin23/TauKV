# Design Decisions

Each entry: the decision, the alternatives considered, and why.

## D1. Toolchain: Go 1.26, tested on 1.26 and latest stable in CI
- **Decision:** `go.mod` declares `go 1.26`; CI runs on Go 1.26.x and the latest stable release.
- **Alternatives:** require the newest release (1.27) only.
- **Why:** the development machine has the distribution's Go 1.26 package. Declaring 1.26 keeps local builds working without toolchain downloads, and the CI matrix proves the code also builds on the latest release.

## D2. Public package at the module root
- **Decision:** the engine API lives in package `taukv` at the module root; implementation details live under `internal/`.
- **Alternatives:** a `pkg/taukv` or `engine/` subpackage.
- **Why:** shortest import path for users, and `internal/` stops users depending on internals.

## D3. Sequence numbers in internal keys
- **Decision:** every write gets a sequence number stored in an 8-byte trailer on each key (`seq << 8 | kind`).
- **Alternatives:** no sequence numbers, newest source wins by position.
- **Why:** gives consistent snapshots to `Get` and `Scan` while writes continue, allows an append-only lock-free skip list (an overwrite is a new node), and makes merging unambiguous. It costs 8 bytes per entry.

## D4. Full-snapshot manifest, rewritten atomically
- **Decision:** the manifest is a complete description of live files, rewritten by write-tmp → fsync → rename → fsync dir.
- **Alternatives:** an append-only manifest log of version edits plus a CURRENT pointer, as in LevelDB.
- **Why:** much simpler to read and to recover from; the number of files is small, so rewriting a few KB per flush or compaction is cheap.

## D5. One WAL file per memtable; flush recovered data on Open
- **Decision:** rotating the memtable starts a new WAL file. On `Open` the WALs are replayed into a memtable that is flushed to L0 right away, and then a fresh WAL is started.
- **Alternatives:** keep appending to the old WAL after recovery.
- **Why:** after recovery the old WAL may end in a torn record. Flushing and starting fresh avoids appending after garbage, and recovery stays one simple code path.

## D6. WAL record header carries its own checksum
- **Decision:** the record header is `length | CRC(length) | CRC(payload)`.
- **Alternatives:** a single CRC over length+payload; LevelDB's 32 KiB block fragmentation.
- **Why:** with a single CRC, a bit flip in a length field in the middle of the log looks like a torn tail and would silently drop every later record. With a header CRC, a bad length is reported as corruption. Only a damaged final record is treated as a torn write.

## D7. SSTable data blocks without prefix compression or restart points
- **Decision:** entries are stored whole and a block is searched linearly.
- **Alternatives:** LevelDB-style shared-prefix encoding with restart arrays.
- **Why:** simpler and easier to verify. Blocks are about 4 KiB, so a linear search costs little next to the disk read. Prefix compression would mostly save space, which is not a goal here.

## D8. A single frozen memtable
- **Superseded by D26.**
- **Decision:** at most one frozen memtable waits for flush; writers stall if the active memtable fills before that flush finishes.
- **Alternatives:** a queue of frozen memtables.
- **Why:** matches the read path in the spec (active → frozen → SSTables) and bounds memory. Flushing a 4 MiB memtable is fast, so stalls are rare.

## D9. Separate flusher and compactor goroutines
- **Decision:** one goroutine flushes memtables and another runs compactions, one at a time. (The "one at a time" part is superseded by D30.)
- **Alternatives:** a single background goroutine that does both (LevelDB).
- **Why:** a long compaction does not delay a flush, so writers stall less. Only the compactor touches levels ≥ 1, and the flusher only adds L0 files, so the two coordinate only when installing a version, which a manifest mutex serializes.

## D10. File deletion by per-file reference counts
- **Decision:** each SSTable counts the versions that contain it, and is closed and deleted when that count reaches zero.
- **Alternatives:** scan all live versions for referenced files on every change.
- **Why:** readers hold a version reference, so compaction can never delete a file that a reader is still using, and there is no global scan.

## D11. Bloom filter hashing
- **Decision:** a 64-bit FNV-1a hash, split into two 32-bit halves for double hashing (Kirsch–Mitzenmacher), with k = round(bitsPerKey × ln 2).
- **Alternatives:** murmur3 or xxhash (not in the standard library); k independent hashes.
- **Why:** standard library only. Double hashing gives the same false-positive rate as k independent hashes for a fraction of the cost.

## D12. No file locking on Windows
- **Decision:** the directory LOCK file uses `flock(2)` on Unix and is a no-op on other platforms.
- **Alternatives:** `LockFileEx` through `golang.org/x/sys`.
- **Why:** the engine uses the standard library only. Windows is a release target for the server binary, not a primary platform.

## D13. Manifest delivered with flushing (Phase 2), not with compaction
- **Decision:** the manifest was built in Phase 2, together with memtable flushing.
- **Alternatives:** in Phase 2, find live SSTables by listing the directory, and add the manifest in Phase 3.
- **Why:** once a flush deletes a WAL, its data exists only in an SSTable. Recovery must then know exactly which tables are live and the highest persisted sequence number. Listing the directory cannot tell a finished table from a half-written one without extra machinery that Phase 3 would throw away.

## D14. Flushes drop shadowed versions
- **Decision:** a memtable flush writes only the newest version of each key, tombstones included.
- **Alternatives:** write every version, and leave pruning to compaction.
- **Why:** older versions are needed only by readers whose snapshot predates the newer write. Those readers hold a reference to the memtable itself, not to the new table, so the older versions can be dropped. This shrinks L0 files when the workload overwrites keys.

## D15. Trivial moves in compaction
- **Decision:** when a compaction from L1+ picks a single file that overlaps nothing in the next level, the file moves down one level without being rewritten.
- **Alternatives:** always merge and rewrite.
- **Why:** sequential or append-mostly workloads produce many such files. Moving them costs one manifest write instead of rewriting megabytes, which cuts write amplification.

## D16. Iterator API: `Next() bool`, values valid until the next call
- **Decision:** `Scan` returns an `*Iterator` with `Next`, `Key`, `Value`, `Err` and `Close`. Key and value are valid until the next call to `Next`. Iterator errors (including `ErrClosed`) are reported by `Err`.
- **Alternatives:** a callback API; returning `(it, err)`; copying every key and value.
- **Why:** the same shape as `bufio.Scanner` and `sql.Rows`, so it is familiar. Not copying values keeps scans cheap. The iterator pins a version, so `Close` is required.

## D17. Group commit in every sync mode
- **Decision:** all writes go through the leader/follower commit queue, whatever the fsync policy.
- **Alternatives:** group commit only for `SyncAlways`, with a plain mutex otherwise.
- **Why:** one code path is simpler. Under contention it also cuts WAL `write(2)` calls and lock handoffs for `SyncBatch` and `SyncOff`. A lone writer finds the queue empty and becomes leader at once, without waiting.

## D18. Crash test re-executes the test binary
- **Decision:** the child process is the `go test` binary itself, selected by an environment variable in `TestMain`. The operation stream is derived from a seed, so the parent can rebuild the model from the last acknowledged index alone.
- **Alternatives:** a separate `cmd/` helper binary; streaming every key and value back to the parent.
- **Why:** nothing extra to build, it runs under `go test -race`, and the parent knows exactly which single operation may be in flight when the kill lands.

## D19. SCAN uses numeric cursors backed by a server-side table
- **Decision:** `SCAN` returns keys in sorted order. Each cursor is a number mapped on the server to "the next key to return" (plus the END bound). The server keeps the 10,000 most recent cursors. `START`/`END` options limit the scan to a key range.
- **Alternatives:** use the offset into the sorted key space as the cursor (simple, but O(offset) per call, so a full iteration is quadratic); return the next key itself as an opaque cursor string.
- **Why:** `redis-cli --scan` parses the cursor as an unsigned 64-bit integer, so an opaque key string would break it. The table makes each call O(log n + COUNT) and stays compatible. The cost: a cursor older than the last 10,000 handed out returns an error.

## D20. Server defaults: `127.0.0.1:6380`, `-sync=batch`
- **Decision:** the server listens on localhost port 6380 by default and fsyncs the WAL every 100 ms.
- **Alternatives:** `0.0.0.0:6379`; `-sync=always`.
- **Why:** there is no authentication, so binding to localhost is the safe default (the Docker image overrides it). Port 6380 avoids clashing with a local Redis. Batched fsync matches Redis's default `appendfsync everysec` trade-off. `-sync=always` is one flag away.

## D21. Simple semantics for DEL, EXISTS and DBSIZE
- **Decision:** `DEL` and `EXISTS` look each key up to compute the count Redis returns. `DBSIZE` counts keys with a full scan.
- **Alternatives:** maintain a live key counter (needs a read before every write, or a merge operator).
- **Why:** an LSM tree does not know whether a write creates or replaces a key without reading it. The returned counts are exact only when no other client modifies the same keys at the same moment; the writes themselves are always correct. `DBSIZE` costs O(n), which is documented.

## D22. One `write(2)` per commit, no user-space WAL buffer
- **Decision:** each commit (one batch, or one group of batches) reaches the operating system in a single `write(2)` before it is acknowledged, in every sync mode.
- **Alternatives:** buffer WAL records in memory and write them out periodically in `SyncOff`/`SyncBatch` mode.
- **Why:** with a user-space buffer, a process crash would lose acknowledged writes. Without one, the only difference between sync modes is what survives a power failure. This rule is easy to state and is checked by the crash test. The cost is one syscall per commit (about half of single-writer put time); group commit removes most of it under concurrency.

## D23. Container image: Alpine, non-root, data in `/data`
- **Decision:** a two-stage build produces a static binary (`CGO_ENABLED=0`) in an Alpine image. The server runs as an unprivileged user and listens on `0.0.0.0:6380` inside the container, with `/data` as a volume.
- **Alternatives:** `scratch` or distroless images.
- **Why:** Alpine keeps the image at about 12 MB and still offers a shell for debugging. A non-root user in a `/data` directory it owns works with named volumes without extra setup.

## D24. Read snapshots are taken after the state, under the state lock
- **Decision:** `Get` and `Scan` capture the memtables and the current version under `db.mu` (read lock) and load the last sequence number before releasing it.
- **Alternatives:** load the sequence number first, then the state (the original order); keep every version in flushed tables.
- **Why:** flushes (D14) and compactions drop shadowed versions, and they install their result under `db.mu`. With the sequence loaded first, a flush landing between the two steps could remove the only version visible at that sequence. Under the lock nothing is installed, and writers publish the sequence only after inserting into the memtable, so every entry up to it is in the captured state.

## D25. Replies are flushed when no complete command is buffered
- **Decision:** the server flushes pending replies whenever the bytes already read do not contain a complete command (`resp.Reader.CommandBuffered`), and combines pipelined SETs only while complete commands are buffered.
- **Alternatives:** flush when the read buffer is empty (the original rule).
- **Why:** a buffer holding only a blank line or part of a command is not empty, but reading on blocks on the network while earlier replies sit unsent; a client waiting for them hangs. The check walks the buffered lengths without copying, so it costs little per command.

## D26. A bounded queue of frozen memtables
- **Decision:** full memtables wait in an ordered queue (oldest first), each with its WAL number, up to `Options.MaxFrozenMemtables` (default 2). Writers stall only when the queue is full. The flusher always flushes the oldest memtable; after a flush the manifest's log number is the WAL of the oldest memtable still unflushed, that is the next frozen one, or the active one if the queue is empty, and only the flushed memtable's WAL is deleted. `Get` and `Scan` read the active memtable, then the frozen ones from newest to oldest, then L0 newest first, with the state captured under `db.mu` as in D24.
- **Alternatives:** keep one frozen memtable (D8); make the memtable larger.
- **Why:** with one slot, a burst that fills the active memtable while a flush runs stalls writers for the rest of the flush, which showed up as tens of milliseconds in the put tail latency. A short queue absorbs the burst at the price of memory: at most (`MaxFrozenMemtables` + 1) × `MemtableSize`. Recovery needs no change: it replays every WAL numbered at least the log number, in order, and the rule above never lets that number pass a WAL whose memtable is unflushed.

## D27. The old WAL is synced and closed in the background on rotation
- **Decision:** when the memtable rotates, the writer swaps in the new WAL and hands the old one to a goroutine that syncs and closes it. The flusher waits for that goroutine before it deletes the file, `Close` waits for it with the other background work, and an error is recorded as a background error.
- **Alternatives:** close the old WAL inside `makeRoomForWrite` (the original); skip the sync in `Close`.
- **Why:** closing a log fsyncs it, and with `SyncOff` or `SyncBatch` a full memtable's worth of data is still dirty, so the fsync took 10 to 60 ms while the writer held `writeMu`. That was the larger part of the 10 to 100 ms maximum put latency seen without any stall. Durability is unchanged: the log is still synced before it is closed, and nothing deletes it before its memtable is flushed and the manifest is durable (D26). A writer that appended to the old log before the swap has already returned from `Append`, so D22 still holds.
- **Ordering:** a WAL's data becomes durable only after every older WAL's data is durable. Each new log records its predecessor's background close (`wal.Writer.SetPredecessor`); its first `Sync` or `Close` waits for it, before its own directory and file syncs, and returns its error, again on every later `Sync` while the wait fails. Without this, a power failure after the sync loop synced log N but before the background sync of log N-1 finished would leave a lost or torn tail in N-1 followed by durable records in N, a history that is not a prefix and that recovery rejects as corruption (only the newest log may have a torn tail). Closes chain, so the guarantee holds across several rotations. Under `SyncAlways` the old log is already synced and the wait is short.

## D28. A new WAL's directory entry is synced on its first sync
- **Decision:** `wal.Create` no longer fsyncs the directory. The writer remembers that the entry is not yet durable and does it at the start of its first `Sync` (and in `Close`, if it was never synced); a failed directory sync is retried by the next call.
- **Alternatives:** sync the directory in `newLog` (the original); create the next WAL ahead of time in the background.
- **Why:** creating the file and syncing the directory sat in the rotation path under `writeMu`, costing 1 to 45 ms (with outliers of hundreds of ms). Under `SyncAlways` an acknowledged write has been through `Sync`, so its data and its directory entry are durable before the acknowledgement, as before (the first commit after a rotation pays the directory sync, which is no worse than today). Under `SyncBatch` the sync loop makes the entry durable with the first batch of data; `SyncOff` promises nothing about power failure. The manifest may name the new WAL as its log number before the entry is durable. If power fails then, recovery finds no such file and replays the older logs it does find, which is correct because everything acknowledged as durable in the missing log would have synced its entry first, and an unsynced log promised nothing. Older logs are not deleted before the manifest that obsoletes them is durable (D26), and the manifest write itself syncs the directory, which makes the entry durable as a side effect in most cases.

## D29. SSTable writeback starts every 1 MiB
- **Decision:** while writing a table, after every 1 MiB the writer flushes its buffer and calls `sync_file_range(SYNC_FILE_RANGE_WRITE)` on the new bytes (`fsutil.StartWriteback`, Linux amd64 and arm64; a no-op elsewhere). The final fsync stays; the call is only a hint and its errors are ignored.
- **Alternatives:** `fdatasync` every N bytes (blocks the flusher or compactor on every chunk); a configurable `bytes_per_sync` option; do nothing.
- **Why:** with one fsync at the end of a table, the kernel writes a whole memtable's worth of dirty pages at once, and the burst delays `write(2)` and fsync calls on the WAL. Starting writeback early spreads the I/O out. On the benchmark machine the maximum put latency with `SyncBatch` fell from about 27 ms to 3 ms (1 writer) and from 42 ms to 3 ms (8 writers) at the median. It is an internal constant: no workload showed that a different value matters, and the hint cannot affect correctness.

## D30. Concurrent compactions with a key-range conflict rule
- **Decision:** `Options.MaxConcurrentCompactions` workers (default 1) each pick and run a compaction. Under `db.mu` the DB keeps the list of running compactions and marks their input files as compacting. Every compaction records two key spans: the range it reads at its input level `L`, and the union of all its inputs, which is the range it reads and writes at `L+1`. Two compactions conflict if both are from L0, or if they touch a common level with overlapping spans (this covers two compactions of one level pair, and one whose output level is the other's input level). The picker skips files that are being compacted and candidates that conflict with a running compaction. L0 → L1 is considered first (superseded by D31) and takes all L0 files, as before, so at most one runs at a time and files flushed meanwhile wait for the next one. If L0 needs compaction but conflicts with a running one, no other compaction that would conflict with it is started, so a stream of L1 → L2 jobs cannot starve it. With 1 worker nothing runs next to anything and the picker chooses exactly what it did before.
- **Install:** `logAndApply` takes the manifest mutex, builds the next version from `db.current` as it is at that moment, and swaps it in under `db.mu`; the edit only deletes the compaction's own inputs and adds its own outputs. So two compactions finishing together each apply on top of the other's result, and the version a compaction started from is used only for reading. Inputs cannot disappear in between because only their owner deletes them, and the conflict rule keeps the outputs of L1+ levels disjoint from every other running output.
- **Tombstones:** a compaction with output level `n` drops a tombstone for key `k` if the version it started from has no file for `k` below `n`. That is safe if no older version of `k` can arrive below `n` while it runs. An older version moves down only through a compaction that reads it at some level `m <= n` and writes at `m+1 > n`, so `m = n`, and that compaction reads `k`'s file at level `n` inside a span that contains `k`. The dropping compaction's span at level `n` also contains `k` (the tombstone is one of its inputs' keys), so the two conflict and cannot run together. Compactions that finish before ours starts are already in the version we read; compactions that start after ours is registered are checked against it. Compactions entirely below `n` only move versions that were already below `n`, so the answer for `k` does not change; the stale view can only make us keep a tombstone we could have dropped, never drop one we needed. Flushes add to L0 only and are newer than everything.
- **Alternatives:** per-file locking without key ranges (cannot see that a new file would land in a range being written); subcompactions (split one job over several goroutines, which does not remove the head-of-line blocking); a separate L0 worker (the same idea with a fixed role).
- **Why:** with one compactor a long deep compaction left L0 waiting until writers hit `L0StopTrigger`. Note the limit of the idea: under random writes an L0 → L1 compaction includes every L1 file, so it cannot run next to an L1 → L2 compaction (they share files); it does run next to compactions at L2 and deeper, and next to L1 → L2 jobs on key ranges it does not touch.
- **Default 1:** interleaved runs of 8-writer random puts (800k operations, 8 to 13 runs per setting) showed the same median latencies for 1, 2 and 3 workers. The rare multi-second stall (a run with up to 12 s of stall time, seen in about 2 of 13 runs with one worker and 1 of 13 with two) was not removed reliably. Write amplification of random inserts rose from 7.3 with one worker to 7.6 to 8.4 with two and 8.0 to 9.0 with three, because the second worker starts smaller compactions. So concurrency is available but off by default; the stalls need L0 → L1 itself to get faster or smaller, which this change does not do.

## D31. L0 competes with the other levels by score
- **Decision:** L0's score is its file count divided by `L0CompactionTrigger`; a deeper level's score is its size divided by its budget. The picker tries the levels from the highest score down, and the deeper level wins a tie. L0 → L1 still takes every L0 file and the overlapping L1 files. The reservation of D30 is unchanged in purpose: a blocked L0 compaction holds back the levels ranked below it, not those ranked above.
- **Problem:** L0 was always compacted first. Under sustained random writes L0 was back at its trigger by the time an L0 → L1 compaction finished, so L1 was not compacted at all. In a 3M-put run L1 grew from its 10 MiB budget to 234 MB, every L0 → L1 compaction rewrote all of it, single compactions took up to 2.6 s, and writers waited for them at `L0StopTrigger`.
- **Why it is enough:** an L1 → L2 compaction moves one file of about `TargetFileSize` and is short, so draining L1 between two L0 → L1 compactions costs little, and it keeps the next one small. L0 cannot be starved: while it waits its score rises with every flush, and compacting L1 lowers L1's. Levels below L0 are chosen only from what is over budget, so there is nothing to tune.
- **L0 order is untouched:** `L0 → L1` takes all of L0, so no L0 file is left behind an older one, and `version.get` can keep ordering L0 by file number.
- **Alternatives:**
  - *Compact only the oldest L0 files and what overlaps them.* Correctness requires taking every older L0 file that overlaps a chosen one, and with random keys that closure is all of L0, so the job does not shrink.
  - *Intra-L0 compaction* (merge a run of L0 files into one L0 file). The output gets a new file number, which would rank it above files flushed after its inputs; it needs L0 ordered by sequence number, which the manifest does not record, or the run must include the newest file, which a concurrent flush breaks. It also rewrites data without moving it down, and leaves the growth of L1 in place.
  - *Put L0 first once it reaches `L0StopTrigger`*, that is, while writers wait for it. Tried and dropped. With 3M puts, 7 interleaved runs per side, it shortened the long waits somewhat (runs with a put over 3 s: 2 of 14 against 4 of 14; median maximum 2.0 against 2.6 s with `SyncOff`, 2.6 against 2.9 s with `SyncBatch`), but L1 peaked at 90 to 176 MB instead of 65 to 71 MB. In one 9M-put run per mode the peak rose to 231 and 264 MB while it stayed at 71 MB without the rule: writers reach the trigger again before the lower-ranked L1 compactions have caught up, so L1 grows with the length of the burst, which is the problem this decision removes.
  - *Raise `L0StopTrigger` or slow writes down.* The former only delays the stall while L1 keeps growing; the latter was rejected for its effect on p99 (see `docs/BENCHMARKS.md`).
- **Measured:** 3M random puts, 8 writers, 8 interleaved runs per side, before → after, medians: stall time 28 → 14 s (`SyncOff`) and 32 → 14 s (`SyncBatch`), throughput 8.5 → 13.4 and 7.7 → 12.4 MB/s, maximum latency 4.4 → 2.5 s. Runs with a put slower than 3 s fell from 14 of 16 to 2 of 16. p99 and write amplification did not change beyond noise.
- **Limit:** writers that outpace compaction still reach `L0StopTrigger`, more often but for less time. A wait is then usually one L0 → L1 compaction of up to about 70 MB, which takes 1 to 2.5 s here and which intra-L0 compaction would not shorten. When the disk is slow, the wait also covers the L1 compactions ranked above L0. Puts slower than 10 s still happen then: 2 runs of 16 after the change, 3 of 16 before it.

## D33. Striped key locks make read-modify-write commands atomic
- **Superseded by D34.**
- **Decision:** the server hashes every key onto a table of 1024 read-write locks. A command that writes without reading (`SET` without options, `MSET`, a pipelined run of `SET`s) holds its locks shared; a command that reads before it writes (`DEL`, `SET NX/XX/GET`, `INCR`, `APPEND` and the rest) holds them exclusively. Both hold them until `DB.Write` has returned. A command with several keys locks each stripe once, in ascending order, which rules out deadlock. Replies are written after the locks are released, so a slow client cannot keep a key locked. Plain reads take no lock.
- **Alternatives:** plain mutexes; a read-modify-write primitive in the engine, run under the writer lock; one goroutine that executes all writes, as Redis does.
- **Why:** with plain mutexes, clients writing one hot key would commit one at a time and lose group commit, which under `-sync=always` costs an fsync per write. Shared locks keep blind writes as concurrent as before. An engine primitive would have to read inside the commit path, so a read from disk would delay every writer, not only those of one key; a single writer goroutine gives up the parallelism altogether.
- **Limits:** the locks belong to the server, so a program that uses the engine directly is not covered by them. Read-modify-write commands on one key (or on keys sharing a stripe) run one after another, so under `-sync=always` a single hot counter advances at most once per fsync. Commands that only read take no lock: `MGET` and `EXISTS` with several keys can see part of a concurrent multi-key write. `DEL` counts are now exact (compare D21).

## D34. Read-modify-write runs inside the group commit
- **Decision:** `DB.Update(fn)` queues a function in the commit queue next to the batches of `DB.Write`. The leader of a group, holding `writeMu`, takes its members in queue order and calls each function with a `Tx`; the writes the function makes through it are appended to the group's combined batch, so the WAL format does not change. `Tx.Get` sees the `Tx`'s own writes, then the writes ahead of it in the group (which are not in the memtable until the WAL append has succeeded), then the database. Both layers are indexed by key only when something is read. The server's read-modify-write commands use `Update`, the other writes use `Write`, and the lock table of D33 is gone.
- **Why:** the queue already orders all writes, so a function run at its position in the queue is atomic and linearizable with respect to every other write, with no key locks, and updates of one hot key share one WAL record and one fsync. Engine users get the same atomicity as the server.
- **Errors:** a function that returns an error, or writes past a size limit, contributes nothing and fails alone. A panic is recovered so that the queue keeps a leader, and raised again in the goroutine that called `Update`. If the group cannot be committed, every member gets that error, including those that wrote nothing or failed by themselves, because what they read may be lost.
- **Cost:** functions run one at a time while every writer waits, including for any read from disk, which D33 rejected as the price of an engine primitive. It buys back an fsync per command under `-sync=always`, and functions that hit the memtable or block cache are cheap. A group whose updates write more than 1 MiB is cut short and the rest stays queued.
- **Alternatives:** keep D33 (one fsync per command on a hot key); release the key lock before the fsync and hold back the reply (writes would become visible before they are durable, or the engine would need a separate apply and sync step); read ahead outside the lock and validate at commit (retries under exactly the contention that matters); a `Merge` operator (covers counters and appends, not conditional writes).

## D35. The expiry time is stored with the value, and expiry is lazy
- **Decision:** an entry that expires has its own kind, `KindSetWithExpiry` (2), and its stored value is an 8-byte big-endian unix-millisecond time followed by the value. The layouts of WAL records, SSTables and the manifest do not change. Every read treats an entry whose time has passed as a deletion: `Get`, `Scan` and `Tx.Get` compare it with the wall clock. A key lasts through its expiry millisecond, as in Redis. An iterator reads the clock once, when `Scan` is called, and a `Tx` once, when it first needs it, so a read-modify-write sees one moment. `SearchKey` now carries the highest kind; with `KindSet` a read at sequence *n* would have skipped a kind-2 entry written at *n*.
- **Compaction:** an expired entry still hides the older versions of its key, which may lie in deeper levels, so dropping it could bring one back. It is treated exactly as a tombstone: rewritten as one, with the same sequence number and no value, and dropped only when no deeper level covers the key. The argument of D30 for dropping tombstones under concurrent compactions applies unchanged. A compaction reads the clock once. Rewriting frees the value early and makes the expiry permanent: a clock set back cannot revive the entry. Flushes keep expired entries, and trivial moves (D15) carry them along untouched.
- **No active expiry (superseded by D38):** nothing looks for expired keys. They cost space until a compaction that rewrites them happens for its own reasons, and reads of ranges full of them step over each one. Redis also samples keys in the background; doing that here would mean writing tombstones for data that compaction discards anyway.
- **Clock:** times are absolute, so they survive restarts, and depend on the machine's clock. A forward jump expires keys early and lets compaction discard them; a backward jump revives expired entries not yet compacted.
- **Changing an expiry** (`EXPIRE`, `PERSIST`, `GETEX`) reads the value and writes it again inside `DB.Update` (D34), at the cost of the value's size.
- **Compatibility:** databases from v0.2.0 open unchanged. v0.2.0 rejects kind 2 as corruption, in a WAL or a table, rather than misreading it; a database that never used expiry stays readable by it. No format version was added: the unknown kind already stops an old binary.
- **Alternatives:**
  - *An expiry field in every entry:* 8 bytes and a new format for every key, expiring or not.
  - *A second keyspace of expiry times:* `EXPIRE` would not rewrite the value, but every read would need a second lookup, and compaction could not tell from an entry that it has expired.
  - *The time in the internal key:* changes ordering, the filter and every file format.
  - *An active expiry goroutine* that deletes keys as they fall due: needs an index by time, or repeated scans, and writes more to free space that compaction frees anyway.

## D36. Sharded LRU block cache
- **Decision:** `internal/cache.Cache` divides its keys over a power-of-2 number of shards, each with its own `sync.Mutex`, map, intrusive doubly-linked LRU list and hit/miss counters, padded to keep adjacent shards off one cache line. `cache.New(capacity)` chooses up to 64 shards while there are at least 128 KiB for each (`NewSharded` allows explicit counts up to 256). Block keys (`FileNum`, `Offset`) are mixed with a splitmix64-style finalizer to select a shard. The capacity is not divided: one atomic counter tracks the size of all shards, and `Put` reserves space in it, evicting from the key's own shard first and then from the others.
- **Alternatives:** keep a single mutex-guarded `container/list` cache; give every shard a fixed part of the capacity; switch to a scan-resistant or lock-free policy (CLOCK-Pro, S3-FIFO); expose a shard-count knob in `Options`.
- **Why:** under concurrent reads hitting cached SSTable blocks, a single cache mutex became a contention bottleneck across cores, and `container/list` allocated a wrapper element per entry. Sharding eliminates most cross-core lock contention while keeping LRU order within a shard. A block holds at least one whole entry, so it can be as large as a value: with a fixed part per shard, blocks over 128 KiB would never be cached in the default 8 MiB. Sharing the capacity costs an atomic addition per `Put`, which has just read a block, and nothing per `Get`.

## D37. Explicit `DB.Snapshot` pinning state, sequence number, and expiry clock
- **Decision:** `DB.NewSnapshot()` captures the database's `readState` (active and frozen memtables, a version reference, and `lastSeq`, taken under `db.mu` as in D24) along with a frozen wall-clock timestamp (`clock.millis()`). `*Snapshot` provides `Get`, `GetWithExpiry`, `Scan`, and `Close`, and is safe for concurrent use; `Scan` takes its own reference on the version so an iterator remains valid even if the snapshot is closed first. The server's `MGET` and `EXISTS` commands now execute against a short-lived snapshot.
- **Alternatives:** leave multi-key reads as independent `DB.Get` calls (able to observe half of a concurrent `MSET` or keys expiring mid-command); run read-only commands inside `DB.Update` (serializing readers behind writers); pin only the sequence number without freezing the expiry clock.
- **Why:** reusing `readState` gives multi-key reads and multi-range scans an atomic point-in-time view without blocking writers or compaction. Freezing the expiry clock at `NewSnapshot` ensures a key visible at the start of a snapshot does not vanish halfway through an `MGET`, `EXISTS`, or paired scan. Requiring callers to call `Close` (before `DB.Close`) matches `Iterator` (D16) and bounds how long obsolete SSTables stay pinned.

## D38. Active key expiry that pays for itself, with zero on-disk format changes
- **Decision:** supersedes the "No active expiry" clause of D35. When `Options.ExpiryCheckInterval > 0` (default `1s`; negative disables; also disabled when `DisableCompaction` is true), a background `expiryLoop` wakes every interval and does three things.
  - *Tables:* flushes and compactions profile the expiry times of the entries they write (`expiryProfile`, at most 2048 points) and keep one time per table in memory, `expiryDueAt`: when 25% of its bytes will have expired. The compactor rewrites a table once that time has passed, if no ordinary compaction can start. Below L0 it does so in place, one table at a time, deepest level first, so the overlapping tables of the next level are not touched. L0 tables can only move to L1 together, so they do that only if due tables make up half of the input.
  - *Tombstones:* an expired entry becomes a tombstone if a deeper level overlaps its key. A table with 25% tombstones is rewritten again once nothing below overlaps it.
  - *Memtable:* the active memtable is flushed early only if nothing was written since the last tick, it is at least a quarter full, and half of it has expired. One in use fills up and is flushed anyway.
  - *Reopened tables* have an unknown `expiryDueAt`; each tick reads one of them to find it.
- **Failures:** this work is optional, so its failure must not stop the database as other background errors do. If a file cannot be created, the old state stays in place and a later tick tries again. A table that cannot be read is left out from then on, and reads and ordinary compactions report it. Two failures remain background errors: one that leaves unclear whether the manifest was replaced, and a failed flush of an early-frozen memtable once writers have filled the next one.
- **Alternatives:** rewrite a table as soon as its first key has expired (with TTLs spread over an hour, an idle 50 MB database wrote 80 MB/s, about 1 MB per reclaimed key); store the expiry times in SSTable footers or the manifest (breaks compatibility with v0.3.0); sample keys and write tombstones like Redis (adds WAL traffic for entries compaction removes anyway); scan every SSTable during `Open` (slows startup).
- **Why:** expired data is bounded at about a quarter of each table below L0, and freeing it costs about three bytes written for each byte freed. What is left waits for an ordinary compaction: small L0 tables, and memtables under a quarter full.

## D39. Server hardening: `AUTH`, stdlib TLS 1.2+, and shutdown-safe client timeouts
- **Decision:** `server.Config` adds optional `Password`, `TLSConfig`, `IdleTimeout`, `ReadTimeout`, and `WriteTimeout`, exposed on `taukv-server` as `-password` (falling back to `TAUKV_PASSWORD`), `-tls-cert`/`-tls-key`, `-idle-timeout`, `-read-timeout`, and `-write-timeout`.
  - When `Password` is non-empty, connections start unauthenticated and reject all commands except `AUTH` and `QUIT` with `NOAUTH`; `AUTH` accepts both `AUTH password` and Redis 6+ `AUTH default password`, comparing SHA-256 digests with `crypto/subtle.ConstantTimeCompare` so that not even the length leaks, and pipelined `SET` batching is disabled until authenticated. Until then a command may have at most 10 arguments of 16 KiB, as in Redis, so that strangers cannot make the server buffer much. Also as in Redis, unknown commands and wrong arities are reported before `NOAUTH`; clients that open with `HELLO` need that to fall back to `AUTH`.
  - When `TLSConfig` is set (requiring both `-tls-cert` and `-tls-key` on the CLI), `Serve` wraps the listener with `crypto/tls.NewListener` enforcing `MinVersion >= tls.VersionTLS12`. A connection over `MaxClients` gets one second for both the handshake and the error message.
  - `IdleTimeout` bounds the wait for the first byte of a command and `ReadTimeout` the time from there to its end (`timeoutReader`); either works without the other. `WriteTimeout` bounds every underlying reply write (`deadlineWriter`) and is removed after it, because a TLS connection also writes while reading, to answer a key update. Read-deadline updates check `shuttingDown` so handlers never overwrite the immediate deadline `Shutdown` sets to wake idle connections.
- **Alternatives:** full multi-user Redis ACLs (`ACL SETUSER`, per-command rules); a single combined read timeout for idle and partial reads; ignoring deadlines during shutdown and relying on the shutdown timeout to force-close connections.
- **Why:** single-password `AUTH` (with `default` username compatibility for modern Redis clients) and stdlib TLS 1.2+ cover standard network deployment needs with zero external dependencies and no ACL state to persist. Splitting idle and active read timeouts protects against stalled clients without disconnecting legitimately idle connections, and preserving `Shutdown`'s immediate deadline keeps graceful shutdown fast and deterministic.

## D40. `DB.Clear` deletes every key while holding off writers
- **Decision:** `DB.Clear` holds `writeMu` while it scans the database and writes tombstones for all keys, in batches of about 1 MiB that become visible one by one. `FLUSHDB` and `FLUSHALL` use it.
- **Alternatives:** scan a snapshot and delete its keys in ordinary batches (a concurrent `RENAME` could carry an old value past the scan, and a concurrent `MSET` could lose half of its keys); one batch for everything (its size is unbounded); replace the version with an empty one, which is O(1) but has to cancel the flushes and compactions in progress.
- **Why:** with writers held off, everything written before the call is gone and everything written later is kept. Redis also blocks its clients during a synchronous flush. Readers are not blocked and can see a large database partly cleared.
