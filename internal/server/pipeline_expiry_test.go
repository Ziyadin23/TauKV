package server

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

func startSyncAlwaysServer(t *testing.T) *testServer {
	t.Helper()
	db, err := taukv.Open(t.TempDir(), &taukv.Options{Sync: taukv.SyncAlways, MemtableSize: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	ts := &testServer{srv: New(db, Config{}), db: db, addr: ln.Addr().String(), done: make(chan error, 1)}
	go func() { ts.done <- ts.srv.Serve(ln) }()
	t.Cleanup(func() {
		ts.srv.Shutdown(context.Background())
		db.Close()
	})
	return ts
}

// TestPipelineExpiringSetBatching checks that a pipelined run mixing plain SET,
// SET with EX/PX/EXAT/PXAT, SETEX, and PSETEX is committed in a batched write
// under SyncAlways while preserving every value and expiry.
func TestPipelineExpiringSetBatching(t *testing.T) {
	ts := startSyncAlwaysServer(t)
	c := dial(t, ts.addr)

	// Warm up the connection so the server handler is already blocked in Read.
	if got := c.do("PING"); got != "PONG" {
		t.Fatalf("PING = %s", got)
	}

	const (
		rounds = 10
		farSec = int64(4000000000)
		farMS  = int64(4000000000123)
	)
	var buf []byte
	totalWrites := 0
	for i := 0; i < rounds; i++ {
		buf = resp.AppendCommand(buf, "SET", fmt.Sprintf("plain:%d", i), fmt.Sprintf("vp%d", i))
		buf = resp.AppendCommand(buf, "SET", fmt.Sprintf("ex:%d", i), fmt.Sprintf("vex%d", i), "EX", "120")
		buf = resp.AppendCommand(buf, "set", fmt.Sprintf("px:%d", i), fmt.Sprintf("vpx%d", i), "px", "120000")
		buf = resp.AppendCommand(buf, "SET", fmt.Sprintf("exat:%d", i), fmt.Sprintf("vexat%d", i), "EXAT", strconv.FormatInt(farSec+int64(i), 10))
		buf = resp.AppendCommand(buf, "SET", fmt.Sprintf("pxat:%d", i), fmt.Sprintf("vpxat%d", i), "PXAT", strconv.FormatInt(farMS+int64(i), 10))
		buf = resp.AppendCommand(buf, "SETEX", fmt.Sprintf("setex:%d", i), "120", fmt.Sprintf("vsetex%d", i))
		buf = resp.AppendCommand(buf, "psetex", fmt.Sprintf("psetex:%d", i), "120000", fmt.Sprintf("vpsetex%d", i))
		totalWrites += 7
	}

	syncsBefore := ts.db.Stats().WALSyncs
	if _, err := c.conn.Write(buf); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < totalWrites; i++ {
		if got := c.read().String(); got != "OK" {
			t.Fatalf("reply %d = %s, want OK", i, got)
		}
	}
	syncs := ts.db.Stats().WALSyncs - syncsBefore
	t.Logf("%d pipelined expiring SET commands committed with %d WAL sync(s)", totalWrites, syncs)
	if syncs < 1 || syncs > 3 {
		t.Fatalf("WALSyncs = %d for %d pipelined commands, want 1..3 (batched)", syncs, totalWrites)
	}

	// Verify values and expiries of every written key.
	for i := 0; i < rounds; i++ {
		plainKey := fmt.Sprintf("plain:%d", i)
		if got := c.do("GET", plainKey); got != fmt.Sprintf("%q", fmt.Sprintf("vp%d", i)) {
			t.Fatalf("GET %s = %s", plainKey, got)
		}
		if got := c.do("TTL", plainKey); got != "-1" {
			t.Fatalf("TTL %s = %s, want -1", plainKey, got)
		}

		for _, tc := range []struct {
			key string
			val string
		}{
			{fmt.Sprintf("ex:%d", i), fmt.Sprintf("vex%d", i)},
			{fmt.Sprintf("px:%d", i), fmt.Sprintf("vpx%d", i)},
			{fmt.Sprintf("setex:%d", i), fmt.Sprintf("vsetex%d", i)},
			{fmt.Sprintf("psetex:%d", i), fmt.Sprintf("vpsetex%d", i)},
		} {
			if got := c.do("GET", tc.key); got != fmt.Sprintf("%q", tc.val) {
				t.Fatalf("GET %s = %s, want %q", tc.key, got, tc.val)
			}
			ttl, err := strconv.ParseInt(c.do("TTL", tc.key), 10, 64)
			if err != nil || ttl < 100 || ttl > 120 {
				t.Fatalf("TTL %s = %d (%v), want in [100, 120]", tc.key, ttl, err)
			}
		}

		exatKey := fmt.Sprintf("exat:%d", i)
		if got := c.do("GET", exatKey); got != fmt.Sprintf("%q", fmt.Sprintf("vexat%d", i)) {
			t.Fatalf("GET %s = %s", exatKey, got)
		}
		wantExatMS := strconv.FormatInt((farSec+int64(i))*1000, 10)
		if got := c.do("PEXPIRETIME", exatKey); got != wantExatMS {
			t.Fatalf("PEXPIRETIME %s = %s, want %s", exatKey, got, wantExatMS)
		}

		pxatKey := fmt.Sprintf("pxat:%d", i)
		if got := c.do("GET", pxatKey); got != fmt.Sprintf("%q", fmt.Sprintf("vpxat%d", i)) {
			t.Fatalf("GET %s = %s", pxatKey, got)
		}
		wantPxatMS := strconv.FormatInt(farMS+int64(i), 10)
		if got := c.do("PEXPIRETIME", pxatKey); got != wantPxatMS {
			t.Fatalf("PEXPIRETIME %s = %s, want %s", pxatKey, got, wantPxatMS)
		}
	}

	// Verify command accounting includes all batched commands accurately.
	// 1 (PING) + 70 (writes) + 10*(2 + 4*2 + 2 + 2) (checks) + 1 (INFO itself)
	wantCmds := 1 + totalWrites + rounds*14 + 1
	c.send("INFO")
	if info := c.read().Str; !strings.Contains(info, fmt.Sprintf("total_commands_processed:%d\r\n", wantCmds)) {
		t.Errorf("INFO total_commands_processed mismatch, want %d in:\n%s", wantCmds, info)
	}
}

// TestPipelineExpiringSetInvalidFailsAlone checks that any invalid command in
// the middle (or start) of a pipelined expiring-SET run fails alone with the
// exact Redis error while every valid command before and after succeeds.
func TestPipelineExpiringSetInvalidFailsAlone(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)

	bigKey := strings.Repeat("k", taukv.MaxKeySize+1)
	const (
		syntax = "ERR(ERR syntax error)"
		notInt = "ERR(ERR value is not an integer or out of range)"
	)
	invalid := func(name string) string {
		return "ERR(ERR invalid expire time in '" + name + "' command)"
	}
	arity := func(name string) string {
		return "ERR(ERR wrong number of arguments for '" + name + "' command)"
	}

	type cmdWant struct {
		args      []string
		want      string
		errPrefix bool // if true, check strings.HasPrefix(got, want)
	}
	steps := []cmdWant{
		{[]string{"SET", "bad0", "v", "EX", "0"}, invalid("set"), false},
		{[]string{"SET", "ok1", "v1", "EX", "60"}, "OK", false},
		{[]string{"SETEX", "ok2", "60", "v2"}, "OK", false},
		{[]string{"SET", "bad1", "v", "EX", "0"}, invalid("set"), false},
		{[]string{"PSETEX", "ok3", "60000", "v3"}, "OK", false},
		{[]string{"SETEX", "bad2", "-1", "v"}, invalid("setex"), false},
		{[]string{"SET", "ok4", "v4", "PX", "60000"}, "OK", false},
		{[]string{"PSETEX", "bad3", "0", "v"}, invalid("psetex"), false},
		{[]string{"SET", "ok5", "v5"}, "OK", false},
		{[]string{"SET", "bad4", "v", "BOGUS"}, syntax, false},
		{[]string{"SET", "ok6", "v6", "EXAT", "4000000000"}, "OK", false},
		{[]string{"SET", "bad5", "v", "EX", "10", "PX", "10"}, syntax, false},
		{[]string{"SET", "ok7", "v7", "PXAT", "4000000000500"}, "OK", false},
		{[]string{"SETEX", "bad6", "abc", "v"}, notInt, false},
		{[]string{"SETEX", "bad7", "60"}, arity("setex"), false},
		{[]string{"PSETEX", "bad8", "60", "v", "extra"}, arity("psetex"), false},
		{[]string{"SET", "ok8", "v8", "EX", "60"}, "OK", false},
		{[]string{"SET", bigKey, "v", "EX", "60"}, "ERR(", true},
		{[]string{"SETEX", bigKey, "60", "v"}, "ERR(", true},
		{[]string{"SET", "ok9", "v9", "EX", "60"}, "OK", false},
	}

	var buf []byte
	for _, s := range steps {
		buf = resp.AppendCommand(buf, s.args...)
	}
	if _, err := c.conn.Write(buf); err != nil {
		t.Fatal(err)
	}
	for i, s := range steps {
		got := c.read().String()
		if s.errPrefix {
			if !strings.HasPrefix(got, s.want) {
				t.Fatalf("step %d (%v) = %s, want prefix %s", i, s.args[0], got, s.want)
			}
		} else if got != s.want {
			t.Fatalf("step %d (%v) = %s, want %s", i, s.args, got, s.want)
		}
	}

	// Verify all valid keys were persisted and invalid ones were not.
	for i := 1; i <= 9; i++ {
		k := fmt.Sprintf("ok%d", i)
		want := fmt.Sprintf(`"v%d"`, i)
		if got := c.do("GET", k); got != want {
			t.Fatalf("GET %s = %s, want %s", k, got, want)
		}
	}
	if got := c.do("TTL", "ok5"); got != "-1" {
		t.Fatalf("TTL ok5 = %s, want -1", got)
	}
	if got := c.do("PEXPIRETIME", "ok6"); got != "4000000000000" {
		t.Fatalf("PEXPIRETIME ok6 = %s", got)
	}
	if got := c.do("PEXPIRETIME", "ok7"); got != "4000000000500" {
		t.Fatalf("PEXPIRETIME ok7 = %s", got)
	}
	for i := 0; i <= 8; i++ {
		k := fmt.Sprintf("bad%d", i)
		if got := c.do("EXISTS", k); got != "0" {
			t.Fatalf("EXISTS %s = %s, want 0", k, got)
		}
	}
}

// TestPipelineExpiringSetOrdering checks exact command ordering when expiring
// batched SETs are interleaved with conditional writes (NX, XX, GET, KEEPTTL),
// reads, same-key overwrites, and already-expired timestamps.
func TestPipelineExpiringSetOrdering(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)

	const farSec = "4000000000"
	const farMS = "4000000000000"

	var buf []byte
	add := func(args ...string) {
		buf = resp.AppendCommand(buf, args...)
	}

	// Interleave batched writes with NX/XX/GET/KEEPTTL and reads.
	add("SETEX", "k", "60", "v1")
	add("SET", "k", "v2", "NX")              // must see k from preceding batch -> (nil)
	add("SET", "k", "v3", "XX", "EX", "120") // must see k -> OK and update to 120s
	add("GET", "k")
	add("TTL", "k")
	add("SET", "k", "v4", "GET", "EXAT", farSec) // returns previous "v3"
	add("SET", "k", "v5", "KEEPTTL")             // preserves farSec expiry
	add("GET", "k")
	add("PEXPIRETIME", "k")

	// Already-expired timestamp in a batched run makes key absent immediately.
	add("SET", "k2", "live", "EX", "60")
	add("SET", "k2", "dead", "EXAT", "1")
	add("GET", "k2")
	add("TTL", "k2")

	// Same-key overwrite within a single batched run: expiring -> plain clears TTL.
	add("SETEX", "same1", "60", "old")
	add("SET", "same1", "new")
	add("GET", "same1")
	add("TTL", "same1")

	// Same-key overwrite within a single batched run: plain -> expiring sets TTL.
	add("SET", "same2", "old")
	add("PSETEX", "same2", "120000", "new")
	add("GET", "same2")
	add("TTL", "same2")

	if _, err := c.conn.Write(buf); err != nil {
		t.Fatal(err)
	}

	expect := func(label, want string) {
		t.Helper()
		if got := c.read().String(); got != want {
			t.Fatalf("%s = %s, want %s", label, got, want)
		}
	}
	expectTTLRange := func(label string, lo, hi int64) {
		t.Helper()
		raw := c.read().String()
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < lo || n > hi {
			t.Fatalf("%s = %s, want integer in [%d, %d]", label, raw, lo, hi)
		}
	}

	expect("SETEX k", "OK")
	expect("SET k NX", "(nil)")
	expect("SET k XX EX 120", "OK")
	expect("GET k (after XX)", `"v3"`)
	expectTTLRange("TTL k (after XX EX 120)", 100, 120)
	expect("SET k GET EXAT", `"v3"`)
	expect("SET k KEEPTTL", "OK")
	expect("GET k (after KEEPTTL)", `"v5"`)
	expect("PEXPIRETIME k", farMS)

	expect("SET k2 live", "OK")
	expect("SET k2 dead EXAT 1", "OK")
	expect("GET k2", "(nil)")
	expect("TTL k2", "-2")

	expect("SETEX same1", "OK")
	expect("SET same1", "OK")
	expect("GET same1", `"new"`)
	expect("TTL same1", "-1")

	expect("SET same2", "OK")
	expect("PSETEX same2", "OK")
	expect("GET same2", `"new"`)
	expectTTLRange("TTL same2", 100, 120)
}

// TestPipelineRepeatedExpiryOption checks that SET with a repeated same-unit
// expiry option (where Redis uses the last value) works and is batched in a
// pipeline.
func TestPipelineRepeatedExpiryOption(t *testing.T) {
	ts := startSyncAlwaysServer(t)
	c := dial(t, ts.addr)
	if got := c.do("PING"); got != "PONG" {
		t.Fatalf("PING = %s", got)
	}

	var buf []byte
	const n = 20
	for i := 0; i < n; i++ {
		buf = resp.AppendCommand(buf, "SET", fmt.Sprintf("repex:%d", i), "v", "EX", "10", "EX", "100")
		buf = resp.AppendCommand(buf, "SET", fmt.Sprintf("reppx:%d", i), "v", "px", "10000", "PX", "100000")
	}
	syncsBefore := ts.db.Stats().WALSyncs
	if _, err := c.conn.Write(buf); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2*n; i++ {
		if got := c.read().String(); got != "OK" {
			t.Fatalf("reply %d = %s, want OK", i, got)
		}
	}
	if syncs := ts.db.Stats().WALSyncs - syncsBefore; syncs < 1 || syncs > 3 {
		t.Fatalf("WALSyncs = %d for %d pipelined repeated-expiry SETs, want 1..3", syncs, 2*n)
	}
	for i := 0; i < n; i++ {
		for _, k := range []string{fmt.Sprintf("repex:%d", i), fmt.Sprintf("reppx:%d", i)} {
			ttl, err := strconv.ParseInt(c.do("TTL", k), 10, 64)
			if err != nil || ttl < 80 || ttl > 100 {
				t.Fatalf("TTL %s = %d (%v), want in [80, 100]", k, ttl, err)
			}
		}
	}
}

// TestParseBatchableSet exercises parseBatchableSet directly across accepted
// and rejected command shapes.
func TestParseBatchableSet(t *testing.T) {
	toArgs := func(ss ...string) [][]byte {
		out := make([][]byte, len(ss))
		for i, s := range ss {
			out[i] = []byte(s)
		}
		return out
	}

	accepted := []struct {
		args      []string
		wantKey   string
		wantVal   string
		hasExpiry bool
	}{
		{[]string{"SET", "k", "v"}, "k", "v", false},
		{[]string{"set", "k", "v", "ex", "10"}, "k", "v", true},
		{[]string{"SET", "k", "v", "PX", "5000"}, "k", "v", true},
		{[]string{"SET", "k", "v", "EXAT", "4000000000"}, "k", "v", true},
		{[]string{"SET", "k", "v", "PXAT", "4000000000123"}, "k", "v", true},
		{[]string{"SET", "k", "v", "EX", "10", "EX", "100"}, "k", "v", true},
		{[]string{"SETEX", "k", "10", "v"}, "k", "v", true},
		{[]string{"psetex", "k", "1000", "v"}, "k", "v", true},
	}
	for _, tc := range accepted {
		k, v, exp, ok := parseBatchableSet(toArgs(tc.args...))
		if !ok {
			t.Errorf("parseBatchableSet(%v) = ok=false, want true", tc.args)
			continue
		}
		if string(k) != tc.wantKey || string(v) != tc.wantVal {
			t.Errorf("parseBatchableSet(%v) = (%q, %q), want (%q, %q)", tc.args, k, v, tc.wantKey, tc.wantVal)
		}
		if exp.IsZero() == tc.hasExpiry {
			t.Errorf("parseBatchableSet(%v) expire.IsZero()=%v, want hasExpiry=%v", tc.args, exp.IsZero(), tc.hasExpiry)
		}
	}

	rejected := [][]string{
		{},
		{"SET"},
		{"SET", "k"},
		{"GET", "k"},
		{"SET", "k", "v", "NX"},
		{"SET", "k", "v", "XX"},
		{"SET", "k", "v", "GET"},
		{"SET", "k", "v", "KEEPTTL"},
		{"SET", "k", "v", "EX", "10", "NX"},
		{"SET", "k", "v", "EX", "0"},
		{"SET", "k", "v", "EX", "-1"},
		{"SET", "k", "v", "EX", "abc"},
		{"SET", "k", "v", "EX", "10", "PX", "10"},
		{"SET", "k", "v", "BOGUS"},
		{"SET", "k", "v", "EX"},
		{"SETEX", "k", "0", "v"},
		{"SETEX", "k", "-5", "v"},
		{"SETEX", "k", "10"},
		{"SETEX", "k", "10", "v", "extra"},
		{"PSETEX", "k", "0", "v"},
		{"PSETEX", "k", "9223372036854775807", "v"},
		{"PSETEX", "k", "10"},
		{"SET", strings.Repeat("k", taukv.MaxKeySize+1), "v", "EX", "10"},
		{"SETEX", strings.Repeat("k", taukv.MaxKeySize+1), "10", "v"},
		{"PSETEX", strings.Repeat("k", taukv.MaxKeySize+1), "10", "v"},
	}
	for _, args := range rejected {
		if _, _, _, ok := parseBatchableSet(toArgs(args...)); ok {
			t.Errorf("parseBatchableSet(%v) = ok=true, want false", args[0])
		}
	}
}
