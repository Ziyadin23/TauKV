package server

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

func init() {
	const (
		syntax    = "ERR(ERR syntax error)"
		noSuchKey = "ERR(ERR no such key)"
		farMS     = "4000000000123"
		farMS2    = "4000000000456"
	)
	arity := func(name string) string {
		return "ERR(ERR wrong number of arguments for '" + name + "' command)"
	}

	commandTables["keys"] = []step{
		// UNLINK
		cmd("0", "UNLINK", "kmissing"),
		cmd("OK", "SET", "k1", "v1"),
		cmd("1", "UNLINK", "k1"),
		cmd("(nil)", "GET", "k1"),
		cmd("OK", "MSET", "k1", "1", "k2", "2", "k3", "3"),
		cmd("2", "UNLINK", "k1", "k2", "k1", "kmissing"),
		cmd("1", "DBSIZE"),
		cmd("OK", "SET", "kexp", "v", "PXAT", "1"),
		cmd("0", "UNLINK", "kexp"),
		cmd("1", "UNLINK", "k3"),
		cmd(arity("unlink"), "UNLINK"),

		// RENAME
		cmd(noSuchKey, "RENAME", "kmissing", "kdst"),
		cmd(noSuchKey, "RENAME", "kmissing", "kmissing"),
		cmd("OK", "SET", "kexp", "v", "PXAT", "1"),
		cmd(noSuchKey, "RENAME", "kexp", "kdst"),
		cmd("OK", "SET", "ksrc", "hello"),
		cmd("OK", "RENAME", "ksrc", "kdst"),
		cmd("(nil)", "GET", "ksrc"),
		cmd(`"hello"`, "GET", "kdst"),
		// Overwrite existing destination
		cmd("OK", "SET", "knew", "world"),
		cmd("OK", "RENAME", "kdst", "knew"),
		cmd("(nil)", "GET", "kdst"),
		cmd(`"hello"`, "GET", "knew"),
		// Preserve TTL on RENAME
		cmd("OK", "SET", "kttl", "timed", "PXAT", farMS),
		cmd("OK", "RENAME", "kttl", "kttl2"),
		cmd("-2", "PEXPIRETIME", "kttl"),
		cmd(farMS, "PEXPIRETIME", "kttl2"),
		cmd(`"timed"`, "GET", "kttl2"),
		// Self-rename preserves value and TTL
		cmd("OK", "RENAME", "kttl2", "kttl2"),
		cmd(farMS, "PEXPIRETIME", "kttl2"),
		cmd(`"timed"`, "GET", "kttl2"),
		// Overwriting expiring destination with persistent key clears destination TTL
		cmd("OK", "RENAME", "knew", "kttl2"),
		cmd("-1", "TTL", "kttl2"),
		cmd(`"hello"`, "GET", "kttl2"),
		cmd(arity("rename"), "RENAME"),
		cmd(arity("rename"), "RENAME", "kttl2"),
		cmd(arity("rename"), "RENAME", "kttl2", "k2", "k3"),

		// RENAMENX
		cmd(noSuchKey, "RENAMENX", "kmissing", "kdst"),
		cmd(noSuchKey, "RENAMENX", "kmissing", "kmissing"),
		cmd("OK", "SET", "kexp", "v", "PXAT", "1"),
		cmd(noSuchKey, "RENAMENX", "kexp", "kdst"),
		// Destination exists -> 0, unchanged
		cmd("OK", "SET", "ka", "va"),
		cmd("OK", "SET", "kb", "vb"),
		cmd("0", "RENAMENX", "ka", "kb"),
		cmd(`"va"`, "GET", "ka"),
		cmd(`"vb"`, "GET", "kb"),
		// Self-rename on existing key -> 0
		cmd("0", "RENAMENX", "ka", "ka"),
		cmd(`"va"`, "GET", "ka"),
		// Success -> 1, preserves TTL
		cmd("OK", "SET", "ksrc2", "vsrc2", "PXAT", farMS2),
		cmd("1", "RENAMENX", "ksrc2", "kdst2"),
		cmd("(nil)", "GET", "ksrc2"),
		cmd(`"vsrc2"`, "GET", "kdst2"),
		cmd(farMS2, "PEXPIRETIME", "kdst2"),
		// Expired destination treated as absent -> 1
		cmd("OK", "SET", "kexpdst", "old", "PXAT", "1"),
		cmd("1", "RENAMENX", "kdst2", "kexpdst"),
		cmd("(nil)", "GET", "kdst2"),
		cmd(`"vsrc2"`, "GET", "kexpdst"),
		cmd(farMS2, "PEXPIRETIME", "kexpdst"),
		cmd(arity("renamenx"), "RENAMENX"),
		cmd(arity("renamenx"), "RENAMENX", "ka"),
		cmd(arity("renamenx"), "RENAMENX", "ka", "kb", "kc"),

		// TYPE
		cmd("string", "TYPE", "ka"),
		cmd("none", "TYPE", "kmissing"),
		cmd("OK", "SET", "kexptype", "v", "PXAT", "1"),
		cmd("none", "TYPE", "kexptype"),
		cmd(arity("type"), "TYPE"),
		cmd(arity("type"), "TYPE", "ka", "kb"),

		// FLUSHDB / FLUSHALL + single-key KEYS (deterministic order against Redis)
		cmd("OK", "FLUSHDB"),
		cmd("0", "DBSIZE"),
		cmd("[]", "KEYS", "*"),
		cmd("OK", "SET", "konly", "1"),
		cmd(`["konly"]`, "KEYS", "*"),
		cmd(`["konly"]`, "KEYS", "k????"),
		cmd("[]", "KEYS", "nomatch*"),
		cmd(arity("keys"), "KEYS"),
		cmd(arity("keys"), "KEYS", "*", "extra"),

		cmd("OK", "FLUSHDB", "ASYNC"),
		cmd("0", "DBSIZE"),
		cmd("OK", "SET", "k1", "1"),
		cmd("OK", "FLUSHDB", "SYNC"),
		cmd("0", "DBSIZE"),
		cmd("OK", "SET", "k1", "1"),
		cmd("OK", "FLUSHDB", "async"),
		cmd("0", "DBSIZE"),
		cmd("OK", "SET", "k1", "1"),
		cmd("OK", "FLUSHDB", "sync"),
		cmd("0", "DBSIZE"),
		cmd("OK", "SET", "k1", "1"),
		cmd("OK", "FLUSHALL"),
		cmd("0", "DBSIZE"),
		cmd("OK", "SET", "k1", "1"),
		cmd("OK", "FLUSHALL", "ASYNC"),
		cmd("0", "DBSIZE"),
		cmd("OK", "SET", "k1", "1"),
		cmd("OK", "FLUSHALL", "SYNC"),
		cmd("0", "DBSIZE"),
		cmd("OK", "SET", "k1", "1"),
		cmd(syntax, "FLUSHDB", "BOGUS"),
		cmd(syntax, "FLUSHDB", "ASYNC", "SYNC"),
		cmd(syntax, "FLUSHALL", "BOGUS"),
		cmd(syntax, "FLUSHALL", "SYNC", "EXTRA"),
		cmd("1", "DBSIZE"),
	}
}

func TestKeyCommands(t *testing.T) { runTable(t, "keys") }

func TestUnlinkExpired(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)

	for _, args := range [][]string{
		{"SET", "live1", "1"},
		{"SET", "live2", "2"},
		{"SET", "live3", "3"},
		{"SET", "exp1", "x", "PX", "60"},
		{"SET", "exp2", "y", "PX", "60"},
	} {
		if got := c.do(args...); got != "OK" {
			t.Fatalf("%v = %s, want OK", args, got)
		}
	}

	time.Sleep(100 * time.Millisecond)

	if got := c.do("UNLINK", "live1", "live1", "live2", "exp1", "exp2", "missing"); got != "2" {
		t.Fatalf("UNLINK = %s, want 2", got)
	}
	if got := c.do("DBSIZE"); got != "1" {
		t.Fatalf("DBSIZE = %s, want 1", got)
	}
	if got := c.do("GET", "live3"); got != `"3"` {
		t.Fatalf("GET live3 = %s, want \"3\"", got)
	}
}

func TestRenameExpiryAndConcurrency(t *testing.T) {
	t.Run("ExpiredSourceAndDest", func(t *testing.T) {
		ts := startServer(t, Config{})
		c := dial(t, ts.addr)

		const farMS = "4000000000789"
		c.do("SET", "srcExp", "v", "PX", "60")
		c.do("SET", "dstExp", "old", "PX", "60")
		c.do("SET", "liveSrc", "kept", "PXAT", farMS)

		time.Sleep(100 * time.Millisecond)

		if got := c.do("RENAME", "srcExp", "dst"); got != "ERR(ERR no such key)" {
			t.Fatalf("RENAME expired source = %s, want ERR no such key", got)
		}
		if got := c.do("RENAMENX", "srcExp", "dst"); got != "ERR(ERR no such key)" {
			t.Fatalf("RENAMENX expired source = %s, want ERR no such key", got)
		}
		if got := c.do("RENAMENX", "liveSrc", "dstExp"); got != "1" {
			t.Fatalf("RENAMENX onto expired dest = %s, want 1", got)
		}
		if got := c.do("GET", "dstExp"); got != `"kept"` {
			t.Fatalf("GET dstExp = %s, want \"kept\"", got)
		}
		if got := c.do("PEXPIRETIME", "dstExp"); got != farMS {
			t.Fatalf("PEXPIRETIME dstExp = %s, want %s", got, farMS)
		}
		if got := c.do("EXISTS", "liveSrc"); got != "0" {
			t.Fatalf("EXISTS liveSrc = %s, want 0", got)
		}
	})

	// Concurrent RENAME and RENAMENX of a single conserved key across a ring of
	// slots must never lose or duplicate the key or corrupt its value/TTL.
	t.Run("ConcurrentRename", func(t *testing.T) {
		ts := startServer(t, Config{})
		c := dial(t, ts.addr)

		const (
			farMS   = "4000000000999"
			slots   = 6
			workers = 8
			rounds  = 250
		)
		if got := c.do("SET", "slot:0", "token", "PXAT", farMS); got != "OK" {
			t.Fatalf("seed SET = %s", got)
		}

		concurrently(t, ts.addr, workers, func(worker int, wc *client) {
			rng := rand.New(rand.NewPCG(uint64(worker+1), 42))
			for range rounds {
				src := fmt.Sprintf("slot:%d", rng.IntN(slots))
				dst := fmt.Sprintf("slot:%d", rng.IntN(slots))
				op := "RENAME"
				if rng.IntN(2) == 0 {
					op = "RENAMENX"
				}
				if _, err := wc.conn.Write(resp.AppendCommand(nil, op, src, dst)); err != nil {
					t.Errorf("%s %s %s write: %v", op, src, dst, err)
					return
				}
				rep, err := wc.r.ReadReply()
				if err != nil {
					t.Errorf("%s %s %s read: %v", op, src, dst, err)
					return
				}
				if rep.Type == '-' && rep.Str != "ERR no such key" {
					t.Errorf("%s %s %s unexpected error: %s", op, src, dst, rep.Str)
					return
				}
			}
		})

		if got := c.do("DBSIZE"); got != "1" {
			t.Fatalf("DBSIZE after concurrent renames = %s, want 1", got)
		}
		c.send("KEYS", "slot:*")
		rep := c.read()
		if rep.Type != '*' || len(rep.Array) != 1 {
			t.Fatalf("KEYS slot:* = %s, want 1 key", rep)
		}
		survivor := rep.Array[0].Str
		if got := c.do("GET", survivor); got != `"token"` {
			t.Fatalf("GET %s = %s, want \"token\"", survivor, got)
		}
		if got := c.do("PEXPIRETIME", survivor); got != farMS {
			t.Fatalf("PEXPIRETIME %s = %s, want %s", survivor, got, farMS)
		}
	})
}

func TestKeys(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)

	// Empty DB
	if got := c.do("KEYS", "*"); got != "[]" {
		t.Fatalf("KEYS * on empty DB = %s, want []", got)
	}

	// Insert out of sorted order to verify ascending order in reply.
	keys := []string{
		"user:2", "user:10", "user:1",
		"k3", "k1", "k4", "k2",
		"a*b", "a?b", "a[1]", "axb",
	}
	for _, k := range keys {
		if got := c.do("SET", k, "v"); got != "OK" {
			t.Fatalf("SET %s = %s", k, got)
		}
	}
	if got := c.do("SET", "k_expired", "gone", "PX", "60"); got != "OK" {
		t.Fatalf("SET k_expired = %s", got)
	}
	time.Sleep(100 * time.Millisecond)

	cases := []struct {
		pattern string
		want    string
	}{
		{"*", `["a*b" "a?b" "a[1]" "axb" "k1" "k2" "k3" "k4" "user:1" "user:10" "user:2"]`},
		{"user:*", `["user:1" "user:10" "user:2"]`},
		{"k[1-3]", `["k1" "k2" "k3"]`},
		{"k?", `["k1" "k2" "k3" "k4"]`},
		{`a\*b`, `["a*b"]`},
		{`a\?b`, `["a?b"]`},
		{`a\[1\]`, `["a[1]"]`},
		{"a?b", `["a*b" "a?b" "axb"]`},
		{"k_expired", "[]"},
		{"nomatch", "[]"},
	}
	for _, tc := range cases {
		if got := c.do("KEYS", tc.pattern); got != tc.want {
			t.Errorf("KEYS %q = %s, want %s", tc.pattern, got, tc.want)
		}
	}

	if got := c.do("KEYS"); got != "ERR(ERR wrong number of arguments for 'keys' command)" {
		t.Errorf("KEYS (no args) = %s", got)
	}
	if got := c.do("KEYS", "*", "extra"); got != "ERR(ERR wrong number of arguments for 'keys' command)" {
		t.Errorf("KEYS (extra arg) = %s", got)
	}
}

func TestType(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)

	checkSimple := func(key, want string) {
		t.Helper()
		c.send("TYPE", key)
		rep := c.read()
		if rep.Type != '+' || rep.Str != want {
			t.Errorf("TYPE %q = (type=%q, str=%q), want simple string '+' %q", key, rep.Type, rep.Str, want)
		}
	}

	checkSimple("missing", "none")

	c.do("SET", "k", "val")
	checkSimple("k", "string")

	c.do("SET", "empty", "")
	checkSimple("empty", "string")

	c.do("SET", "exp", "val", "PX", "60")
	checkSimple("exp", "string")
	time.Sleep(100 * time.Millisecond)
	checkSimple("exp", "none")

	if got := c.do("TYPE"); got != "ERR(ERR wrong number of arguments for 'type' command)" {
		t.Errorf("TYPE (no args) = %s", got)
	}
	if got := c.do("TYPE", "k", "extra"); got != "ERR(ERR wrong number of arguments for 'type' command)" {
		t.Errorf("TYPE (extra arg) = %s", got)
	}
}

func TestFlushDBAndFlushAll(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)

	// Flushing an empty DB succeeds.
	for _, args := range [][]string{
		{"FLUSHDB"},
		{"FLUSHDB", "ASYNC"},
		{"FLUSHDB", "SYNC"},
		{"FLUSHALL"},
		{"FLUSHALL", "ASYNC"},
		{"FLUSHALL", "SYNC"},
	} {
		if got := c.do(args...); got != "OK" {
			t.Fatalf("%v on empty DB = %s, want OK", args, got)
		}
		if got := c.do("DBSIZE"); got != "0" {
			t.Fatalf("DBSIZE after %v = %s, want 0", args, got)
		}
	}

	// Syntax errors must not delete existing data.
	c.do("SET", "keep", "1")
	for _, args := range [][]string{
		{"FLUSHDB", "INVALID"},
		{"FLUSHDB", "ASYNC", "SYNC"},
		{"FLUSHALL", "INVALID"},
		{"FLUSHALL", "SYNC", "EXTRA"},
	} {
		if got := c.do(args...); got != "ERR(ERR syntax error)" {
			t.Errorf("%v = %s, want ERR syntax error", args, got)
		}
	}
	if got := c.do("GET", "keep"); got != `"1"` {
		t.Fatalf("keep was lost after failed flush: %s", got)
	}

	// Large DB spanning multiple delete batches by key count.
	const numKeys = 5500
	var b taukv.Batch
	for i := range numKeys {
		b.Put([]byte(fmt.Sprintf("k:%05d", i)), []byte("v"))
		if b.Len() == 1000 {
			if err := ts.db.Write(&b); err != nil {
				t.Fatal(err)
			}
			b.Reset()
		}
	}
	if b.Len() > 0 {
		if err := ts.db.Write(&b); err != nil {
			t.Fatal(err)
		}
	}
	if got := c.do("DBSIZE"); got != fmt.Sprintf("%d", numKeys+1) {
		t.Fatalf("DBSIZE before FLUSHDB = %s, want %d", got, numKeys+1)
	}
	if got := c.do("FLUSHDB"); got != "OK" {
		t.Fatalf("FLUSHDB = %s, want OK", got)
	}
	if got := c.do("DBSIZE"); got != "0" {
		t.Fatalf("DBSIZE after FLUSHDB = %s, want 0", got)
	}
	if got := c.do("KEYS", "*"); got != "[]" {
		t.Fatalf("KEYS * after FLUSHDB = %s, want []", got)
	}

	// Large DB spanning multiple delete batches by key byte size.
	const bigKeyCount = 1500
	pad := strings.Repeat("x", 1024)
	b.Reset()
	for i := range bigKeyCount {
		b.Put([]byte(fmt.Sprintf("big:%04d:%s", i, pad)), []byte("v"))
		if b.Len() == 100 {
			if err := ts.db.Write(&b); err != nil {
				t.Fatal(err)
			}
			b.Reset()
		}
	}
	if b.Len() > 0 {
		if err := ts.db.Write(&b); err != nil {
			t.Fatal(err)
		}
	}
	if got := c.do("DBSIZE"); got != fmt.Sprintf("%d", bigKeyCount) {
		t.Fatalf("DBSIZE before FLUSHALL = %s, want %d", got, bigKeyCount)
	}
	if got := c.do("FLUSHALL", "ASYNC"); got != "OK" {
		t.Fatalf("FLUSHALL ASYNC = %s, want OK", got)
	}
	if got := c.do("DBSIZE"); got != "0" {
		t.Fatalf("DBSIZE after FLUSHALL = %s, want 0", got)
	}

	// Verify RESP reply type of FLUSHDB / FLUSHALL is simple string "+OK".
	c.send("FLUSHDB", "SYNC")
	if rep := c.read(); rep.Type != '+' || rep.Str != "OK" {
		t.Errorf("FLUSHDB SYNC reply = (type=%q, str=%q), want '+' OK", rep.Type, rep.Str)
	}
}

// TestFlushAllAgainstRename moves values across the key space while FLUSHALL
// runs. None of them may survive it under another name.
func TestFlushAllAgainstRename(t *testing.T) {
	ts := startServer(t, Config{})
	c, mover := dial(t, ts.addr), dial(t, ts.addr)
	for round := range 10 {
		var b taukv.Batch
		for i := range 3000 {
			b.Put([]byte(fmt.Sprintf("k%05d", i)), []byte("v"))
		}
		b.Put([]byte("zz-old"), []byte("old"))
		if err := ts.db.Write(&b); err != nil {
			t.Fatal(err)
		}
		c.send("FLUSHALL")
		time.Sleep(time.Duration(round) * 150 * time.Microsecond)
		mover.send("RENAME", "zz-old", "a-new")
		if got := c.read().String(); got != "OK" {
			t.Fatalf("FLUSHALL = %s", got)
		}
		if got := mover.read().String(); got != "OK" && got != "ERR(ERR no such key)" {
			t.Fatalf("RENAME = %s", got)
		}
		if _, err := ts.db.Get([]byte("a-new")); !errors.Is(err, taukv.ErrNotFound) {
			t.Fatalf("round %d: a value from before FLUSHALL survived: %v", round, err)
		}
	}
}
