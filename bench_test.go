package taukv

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Benchmarks use 16-byte keys and 100-byte values. Run them with, e.g.:
//
//	go test -run '^$' -bench . -benchtime 3s
//
// Benchmarks that need a populated database load benchKeys keys first; the
// load is not timed.

const (
	benchKeys      = 200_000
	benchValueSize = 100
)

func benchKey(dst []byte, i uint64) []byte {
	return fmt.Appendf(dst[:0], "key-%011d", i)
}

func benchValue(r *rand.Rand) []byte {
	v := make([]byte, benchValueSize)
	for i := 0; i+8 <= len(v); i += 8 {
		binary.LittleEndian.PutUint64(v[i:], r.Uint64())
	}
	return v
}

func benchOpen(b *testing.B, opts *Options) *DB {
	b.Helper()
	if opts == nil {
		opts = &Options{}
	}
	db, err := Open(b.TempDir(), opts)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	return db
}

// benchLoad writes the even keys 0, 2, ..., 2*(benchKeys-1) so that odd keys
// are guaranteed misses, then waits until flushes and compactions finish.
func benchLoad(b *testing.B, db *DB) {
	b.Helper()
	r := rand.New(rand.NewPCG(1, 2))
	var batch Batch
	var key []byte
	for i := 0; i < benchKeys; i++ {
		key = benchKey(key, uint64(2*i))
		batch.Put(key, benchValue(r))
		if batch.Len() == 1000 {
			if err := db.Write(&batch); err != nil {
				b.Fatal(err)
			}
			batch.Reset()
		}
	}
	if err := db.Write(&batch); err != nil {
		b.Fatal(err)
	}
	waitForCompactions(b, db)
}

func reportStats(b *testing.B, db *DB) {
	st := db.Stats()
	b.ReportMetric(st.WriteAmplification(), "write-amp")
}

func BenchmarkPutSequential(b *testing.B) {
	db := benchOpen(b, &Options{Sync: SyncOff})
	r := rand.New(rand.NewPCG(3, 4))
	value := benchValue(r)
	var key []byte
	i := uint64(0)
	b.SetBytes(16 + benchValueSize)
	for b.Loop() {
		key = benchKey(key, i)
		i++
		if err := db.Put(key, value); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	reportStats(b, db)
}

func BenchmarkPutRandom(b *testing.B) {
	db := benchOpen(b, &Options{Sync: SyncOff})
	r := rand.New(rand.NewPCG(5, 6))
	value := benchValue(r)
	var key []byte
	b.SetBytes(16 + benchValueSize)
	for b.Loop() {
		key = benchKey(key, r.Uint64N(1<<40))
		if err := db.Put(key, value); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	reportStats(b, db)
}

// BenchmarkPutRandomParallel measures concurrent writers, where group commit
// combines their writes.
func BenchmarkPutRandomParallel(b *testing.B) {
	for _, mode := range []SyncMode{SyncOff, SyncAlways} {
		b.Run("sync="+mode.String(), func(b *testing.B) {
			db := benchOpen(b, &Options{Sync: mode})
			b.SetBytes(16 + benchValueSize)
			b.RunParallel(func(pb *testing.PB) {
				r := rand.New(rand.NewPCG(rand.Uint64(), 7))
				value := benchValue(r)
				var key []byte
				for pb.Next() {
					key = benchKey(key, r.Uint64N(1<<40))
					if err := db.Put(key, value); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkGetRandomHit(b *testing.B) {
	db := benchOpen(b, nil)
	benchLoad(b, db)
	r := rand.New(rand.NewPCG(8, 9))
	var key []byte
	for b.Loop() {
		key = benchKey(key, 2*r.Uint64N(benchKeys))
		if _, err := db.Get(key); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkGetRandomMiss looks up absent keys that fall inside the key range
// of the tables, with Bloom filters on and off. The block cache is disabled
// so that every block read is a read from the file (the OS page cache still
// serves most of them). blockreads/op shows how many data blocks one lookup
// reads.
func BenchmarkGetRandomMiss(b *testing.B) {
	for _, bits := range []int{10, -1} {
		name := "bloom=on"
		if bits < 0 {
			name = "bloom=off"
		}
		b.Run(name, func(b *testing.B) {
			db := benchOpen(b, &Options{BloomBitsPerKey: bits, BlockCacheSize: -1})
			benchLoad(b, db)
			before := db.Stats().BlockReads
			r := rand.New(rand.NewPCG(10, 11))
			var key []byte
			for b.Loop() {
				key = benchKey(key, 2*r.Uint64N(benchKeys)+1)
				if _, err := db.Get(key); err != ErrNotFound {
					b.Fatalf("want ErrNotFound, got %v", err)
				}
			}
			b.ReportMetric(float64(db.Stats().BlockReads-before)/float64(b.N), "blockreads/op")
		})
	}
}

// BenchmarkScan reads 100 consecutive keys from a random start.
func BenchmarkScan100(b *testing.B) {
	db := benchOpen(b, nil)
	benchLoad(b, db)
	r := rand.New(rand.NewPCG(12, 13))
	var key []byte
	for b.Loop() {
		key = benchKey(key, 2*r.Uint64N(benchKeys-100))
		it := db.Scan(key, nil)
		n := 0
		for n < 100 && it.Next() {
			n++
		}
		if err := it.Err(); err != nil || n != 100 {
			b.Fatalf("scanned %d keys, err %v", n, err)
		}
		it.Close()
	}
	b.ReportMetric(100, "keys/op")
}

// BenchmarkScanFull iterates over the whole database.
func BenchmarkScanFull(b *testing.B) {
	db := benchOpen(b, nil)
	benchLoad(b, db)
	for b.Loop() {
		it := db.Scan(nil, nil)
		n := 0
		for it.Next() {
			n++
		}
		if err := it.Err(); err != nil || n != benchKeys {
			b.Fatalf("scanned %d keys, err %v", n, err)
		}
		it.Close()
	}
	b.ReportMetric(benchKeys, "keys/op")
}

// TestWriteAmplification writes a fixed workload with default options and
// reports how many bytes reached the disk per byte written by the user. It
// takes a while, so it only runs when TAUKV_BENCH_WA is set:
//
//	TAUKV_BENCH_WA=1 go test -run TestWriteAmplification -v
func TestWriteAmplification(t *testing.T) {
	if os.Getenv("TAUKV_BENCH_WA") == "" {
		t.Skip("set TAUKV_BENCH_WA=1 to run")
	}
	const ops = 1_000_000
	workloads := []struct {
		name string
		key  func(r *rand.Rand, i int) uint64
	}{
		{"sequential inserts", func(r *rand.Rand, i int) uint64 { return uint64(i) }},
		{"random inserts", func(r *rand.Rand, i int) uint64 { return r.Uint64N(1 << 40) }},
		{"random overwrites (250k keys)", func(r *rand.Rand, i int) uint64 { return r.Uint64N(250_000) }},
	}
	for _, w := range workloads {
		opts := &Options{Sync: SyncOff}
		if v := os.Getenv("TAUKV_BENCH_COMPACTORS"); v != "" {
			opts.MaxConcurrentCompactions, _ = strconv.Atoi(v)
		}
		db, err := Open(t.TempDir(), opts)
		if err != nil {
			t.Fatal(err)
		}
		r := rand.New(rand.NewPCG(14, 15))
		value := benchValue(r)
		var key []byte
		start := time.Now()
		for i := 0; i < ops; i++ {
			key = benchKey(key, w.key(r, i))
			if err := db.Put(key, value); err != nil {
				t.Fatal(err)
			}
		}
		waitForCompactions(t, db)
		elapsed := time.Since(start)
		st := db.Stats()
		lsm := float64(st.FlushBytes+st.CompactionBytes) / float64(st.UserBytes)
		var levels []string
		for l, ls := range st.Levels {
			if ls.Files > 0 {
				levels = append(levels, fmt.Sprintf("L%d=%d files/%.1fMB", l, ls.Files, float64(ls.Bytes)/1e6))
			}
		}
		t.Logf("%-30s user=%.1fMB wal=%.1fMB flush=%.1fMB compaction=%.1fMB | write-amp total=%.2f (flush+compaction %.2f) | %d compactions, %d write stalls | %v | %s",
			w.name, mb(st.UserBytes), mb(st.WALBytes), mb(st.FlushBytes), mb(st.CompactionBytes),
			st.WriteAmplification(), lsm, st.Compactions, st.WriteStalls, elapsed.Round(time.Millisecond), strings.Join(levels, " "))
		db.Close()
	}
}

func mb(n int64) float64 { return float64(n) / 1e6 }

// BenchmarkPutLatency records the latency of every random put and reports
// percentiles and write stalls. Use a fixed operation count so runs compare,
// e.g. -benchtime 600000x. The 8-writer variants divide the operations among
// goroutines; each latency covers one Put call.
func BenchmarkPutLatency(b *testing.B) {
	for _, mode := range []SyncMode{SyncOff, SyncBatch} {
		for _, writers := range []int{1, 8} {
			name := fmt.Sprintf("sync=%s/writers=%d", mode, writers)
			b.Run(name, func(b *testing.B) {
				opts := &Options{Sync: mode, SyncInterval: 100 * time.Millisecond}
				if v := os.Getenv("TAUKV_BENCH_FROZEN"); v != "" {
					opts.MaxFrozenMemtables, _ = strconv.Atoi(v)
				}
				if v := os.Getenv("TAUKV_BENCH_COMPACTORS"); v != "" {
					opts.MaxConcurrentCompactions, _ = strconv.Atoi(v)
				}
				db := benchOpen(b, opts)
				samples := make([][]int64, writers)
				var wg sync.WaitGroup
				b.SetBytes(16 + benchValueSize)
				b.ResetTimer()
				for w := 0; w < writers; w++ {
					n := b.N / writers
					if w < b.N%writers {
						n++
					}
					samples[w] = make([]int64, 0, n)
					wg.Add(1)
					go func() {
						defer wg.Done()
						r := rand.New(rand.NewPCG(uint64(w)+11, 13))
						value := benchValue(r)
						var key []byte
						for i := 0; i < n; i++ {
							key = benchKey(key, r.Uint64N(1<<40))
							t0 := time.Now()
							if err := db.Put(key, value); err != nil {
								b.Error(err)
								return
							}
							samples[w] = append(samples[w], int64(time.Since(t0)))
						}
					}()
				}
				wg.Wait()
				b.StopTimer()
				var all []int64
				for _, s := range samples {
					all = append(all, s...)
				}
				if len(all) == 0 {
					return
				}
				slices.Sort(all)
				pct := func(p float64) float64 {
					return float64(all[min(len(all)-1, int(p*float64(len(all))))]) / 1e3
				}
				b.ReportMetric(pct(0.50), "p50-us")
				b.ReportMetric(pct(0.99), "p99-us")
				b.ReportMetric(pct(0.999), "p99.9-us")
				b.ReportMetric(float64(all[len(all)-1])/1e3, "max-us")
				st := db.Stats()
				b.ReportMetric(float64(st.WriteStalls), "stalls")
				b.ReportMetric(float64(st.WriteStallTime)/1e6, "stall-ms")
			})
		}
	}
}
