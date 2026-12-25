//go:build unix

package taukv

import (
	"bufio"
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// The crash test runs the test binary itself as a child process (see
// TestMain). The child applies a deterministic stream of operations to the
// database and prints "ack N" after operation N returns. The parent kills
// the child with SIGKILL at a random moment, reopens the database and checks
// that its contents equal the model after the acknowledged operations,
// possibly plus the single operation that was in flight.

const (
	envCrashDir  = "TAUKV_CRASH_CHILD"
	envCrashSeed = "TAUKV_CRASH_SEED"
	envCrashSync = "TAUKV_CRASH_SYNC"
	crashKeys    = 400
)

func TestMain(m *testing.M) {
	if dir := os.Getenv(envCrashDir); dir != "" {
		crashChild(dir)
		return
	}
	os.Exit(m.Run())
}

func crashOptions(mode SyncMode) *Options {
	return &Options{
		Sync:                mode,
		SyncInterval:        5 * time.Millisecond,
		MemtableSize:        24 << 10,
		BlockSize:           1 << 10,
		L0CompactionTrigger: 2,
		L0StopTrigger:       8,
		LevelSizeBase:       64 << 10,
		TargetFileSize:      16 << 10,
	}
}

// crashOp is one operation of the deterministic stream: a put, a delete or a
// multi-key batch. A nil value means delete. Some puts expire: at a time
// that has long passed, or at one far in the future, so that what the
// database must hold does not depend on when it is looked at.
type crashOp struct {
	keys   []string
	values [][]byte
	expiry []time.Time // zero for none
}

// crashFar is the base of the expiry times that never come in a test run.
const crashFar = int64(1) << 50

// crashExpiry returns the expiry time a surviving value must have: values
// starting with "exp" record the operation that set it.
func crashExpiry(value string) time.Time {
	rest, ok := strings.CutPrefix(value, "exp")
	if !ok {
		return time.Time{}
	}
	i, _ := strconv.ParseInt(rest[:strings.IndexByte(rest, '.')], 10, 64)
	return time.UnixMilli(crashFar + i)
}

type opStream struct{ r *rand.Rand }

func newOpStream(seed uint64) *opStream {
	return &opStream{r: rand.New(rand.NewPCG(seed, 0x7a756b76))}
}

func (s *opStream) next(i int) crashOp {
	n := 1
	if s.r.IntN(10) == 0 {
		n = 2 + s.r.IntN(4) // a batch
	}
	var op crashOp
	for j := 0; j < n; j++ {
		op.keys = append(op.keys, fmt.Sprintf("key-%04d", s.r.IntN(crashKeys)))
		if s.r.IntN(5) == 0 {
			op.values = append(op.values, nil)
			op.expiry = append(op.expiry, time.Time{})
		} else {
			prefix, at := "op", time.Time{}
			switch s.r.IntN(10) {
			case 0:
				prefix, at = "exp", time.UnixMilli(crashFar+int64(i))
			case 1:
				prefix, at = "gone", time.UnixMilli(1+int64(i))
			}
			op.expiry = append(op.expiry, at)
			v := fmt.Appendf(nil, "%s%d.%d|", prefix, i, j)
			v = append(v, bytes.Repeat([]byte{byte('a' + i%26)}, s.r.IntN(200))...)
			op.values = append(op.values, v)
		}
	}
	return op
}

func (op crashOp) apply(m model) {
	for i, k := range op.keys {
		if v := op.values[i]; v == nil || bytes.HasPrefix(v, []byte("gone")) {
			delete(m, k)
		} else {
			m[k] = string(op.values[i])
		}
	}
}

func crashChild(dir string) {
	seed, _ := strconv.ParseUint(os.Getenv(envCrashSeed), 10, 64)
	mode, _ := strconv.Atoi(os.Getenv(envCrashSync))
	opts := crashOptions(SyncMode(mode))
	opts.MaxFrozenMemtables = 1 + int(seed%4) // several frozen memtables are common
	opts.MaxConcurrentCompactions = 1 + int(seed/4%3)
	db, err := Open(dir, opts)
	if err != nil {
		fmt.Printf("error open: %v\n", err)
		os.Exit(2)
	}
	os.Stdout.WriteString("ready\n")
	ops := newOpStream(seed)
	for i := 0; ; i++ {
		op := ops.next(i)
		apply := func(w interface {
			Put(key, value []byte)
			PutWithExpiry(key, value []byte, expireAt time.Time)
			Delete(key []byte)
		}) {
			for j, k := range op.keys {
				if op.values[j] == nil {
					w.Delete([]byte(k))
				} else {
					w.PutWithExpiry([]byte(k), op.values[j], op.expiry[j])
				}
			}
		}
		// Every third operation goes through Update; the log is the same.
		if i%3 == 0 {
			err = db.Update(func(tx *Tx) error { apply(tx); return nil })
		} else {
			var b Batch
			apply(&b)
			err = db.Write(&b)
		}
		if err != nil {
			fmt.Printf("error write: %v\n", err)
			os.Exit(3)
		}
		// One write call per line: the line reaches the pipe atomically
		// before the next operation starts.
		os.Stdout.WriteString("ack " + strconv.Itoa(i) + "\n")
	}
}

// crashCycle runs one child until it is killed and returns the index of the
// last acknowledged operation (-1 for none) and whether Open finished. The
// delay before the kill is counted from the child's start, or from the end
// of its Open (recovery) if afterReady is set.
func crashCycle(t *testing.T, dir string, seed uint64, mode SyncMode, delay time.Duration, afterReady bool) (lastAck int, ready bool) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(),
		envCrashDir+"="+dir,
		envCrashSeed+"="+strconv.FormatUint(seed, 10),
		envCrashSync+"="+strconv.Itoa(int(mode)))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lastAck = -1
	var childErr string
	readyCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := sc.Text()
			switch {
			case line == "ready":
				ready = true
				close(readyCh)
			case strings.HasPrefix(line, "ack "):
				lastAck, _ = strconv.Atoi(line[4:])
			case strings.HasPrefix(line, "error"):
				childErr = line
			}
		}
	}()
	if afterReady {
		select {
		case <-readyCh:
		case <-time.After(30 * time.Second):
			cmd.Process.Kill()
			t.Fatalf("seed %d: child did not become ready", seed)
		}
	}
	time.Sleep(delay)
	cmd.Process.Kill() // SIGKILL
	wg.Wait()
	cmd.Wait()
	if childErr != "" {
		t.Fatalf("seed %d: child failed: %s\n%s", seed, childErr, stderr.String())
	}
	return lastAck, ready
}

// TestCrashRecovery kills a writing child process with SIGKILL many times
// and verifies after every kill that all acknowledged writes are present,
// nothing else is (except the one in-flight operation), and no corrupted
// data is returned. Set TAUKV_CRASH_CYCLES to change the number of cycles.
func TestCrashRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("crash test skipped in short mode")
	}
	cycles := 1000
	if s := os.Getenv("TAUKV_CRASH_CYCLES"); s != "" {
		cycles, _ = strconv.Atoi(s)
	}
	dir := t.TempDir()
	m := model{}
	r := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1))
	var acked, inFlightApplied, notReady int
	var maxTables int
	start := time.Now()
	for c := 0; c < cycles; c++ {
		seed := r.Uint64()
		mode := SyncMode(c % 3)
		delay := time.Duration(r.IntN(40)) * time.Millisecond
		afterReady := r.IntN(5) != 0 // otherwise the kill may hit recovery
		lastAck, ready := crashCycle(t, dir, seed, mode, delay, afterReady)
		if !ready {
			notReady++
		}

		ops := newOpStream(seed)
		for i := 0; i <= lastAck; i++ {
			ops.next(i).apply(m)
		}
		acked += lastAck + 1
		inflight := ops.next(lastAck + 1)

		db, err := Open(dir, crashOptions(SyncOff))
		if err != nil {
			t.Fatalf("cycle %d (seed %d, %s): reopen failed: %v", c, seed, mode, err)
		}
		got := model{}
		for _, kv := range scanAll(t, db, nil, nil) {
			got[kv[0]] = kv[1]
		}
		for i := 0; i < 20; i++ { // point reads must agree with the scan
			k := fmt.Sprintf("key-%04d", r.IntN(crashKeys))
			v, err := db.Get([]byte(k))
			if want, ok := got[k]; (ok && (err != nil || string(v) != want)) || (!ok && err != ErrNotFound) {
				t.Fatalf("cycle %d: Get(%s) = %q, %v; scan says %q", c, k, v, err, want)
			}
		}
		maxTables = max(maxTables, len(tableFiles(t, dir)))
		for k, v := range got {
			if _, at, err := db.GetWithExpiry([]byte(k)); err != nil || !at.Equal(crashExpiry(v)) {
				t.Fatalf("cycle %d (seed %d): %s = %.20q expires %v, %v; want %v", c, seed, k, v, at, err, crashExpiry(v))
			}
		}
		db.Close()

		if !maps.Equal(got, m) {
			withInflight := maps.Clone(m)
			inflight.apply(withInflight)
			if !maps.Equal(got, withInflight) {
				t.Fatalf("cycle %d (seed %d, %s, %d acked): database differs from model:\n%s",
					c, seed, mode, lastAck+1, describeDiff(m, got))
			}
			m = withInflight
			inFlightApplied++
		}
	}
	t.Logf("crash test: %d kill cycles in %v, %d acknowledged operations verified, "+
		"%d in-flight operations found applied, %d kills before Open finished, up to %d tables, %d live keys",
		cycles, time.Since(start).Round(time.Second), acked, inFlightApplied, notReady, maxTables, len(m))
}

func describeDiff(want, got model) string {
	var sb strings.Builder
	n := 0
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			fmt.Fprintf(&sb, "  %s: want %.20q got %.20q (present=%v)\n", k, v, g, ok)
			n++
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok {
			fmt.Fprintf(&sb, "  %s: unexpected %.20q\n", k, v)
			n++
		}
	}
	out := sb.String()
	if len(out) > 2000 {
		out = out[:2000] + "..."
	}
	return fmt.Sprintf("%d differences:\n%s", n, out)
}
