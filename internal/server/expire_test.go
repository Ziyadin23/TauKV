package server

import (
	"math"
	"strconv"
	"testing"
	"time"
)

func init() {
	const (
		syntax = "ERR(ERR syntax error)"
		notInt = "ERR(ERR value is not an integer or out of range)"
		// Unix times in the year 2096, in seconds and milliseconds.
		far   = "4000000000"
		farMS = "4000000000000"
		huge  = "9223372036854775807"
	)
	invalid := func(name string) string { return "ERR(ERR invalid expire time in '" + name + "' command)" }
	arity := func(name string) string { return "ERR(ERR wrong number of arguments for '" + name + "' command)" }

	set := []step{
		cmd("OK", "SET", "k", "v", "EX", "100"),
		cmd("100", "TTL", "k"),
		cmd("OK", "SET", "k", "v"),
		cmd("-1", "TTL", "k"),
		cmd("OK", "SET", "k", "v", "px", "100000"),
		cmd("100", "TTL", "k"),
		cmd("OK", "SET", "k", "v", "EXAT", far),
		cmd(far, "EXPIRETIME", "k"),
		cmd(farMS, "PEXPIRETIME", "k"),
		cmd("OK", "SET", "k", "v2", "KEEPTTL"),
		cmd(farMS, "PEXPIRETIME", "k"),
		cmd(`"v2"`, "SET", "k", "v3", "keepttl", "GET", "XX"),
		cmd(farMS, "PEXPIRETIME", "k"),
		cmd("OK", "SET", "k", "v", "PXAT", "4000000000123"),
		cmd("4000000000123", "PEXPIRETIME", "k"),
		cmd("(nil)", "SET", "k", "w", "NX", "EX", "5"),
		cmd("4000000000123", "PEXPIRETIME", "k"),
		cmd("(nil)", "SET", "k2", "w", "XX", "EX", "5"),
		cmd("-2", "TTL", "k2"),
		cmd("OK", "SET", "k2", "w", "NX", "EXAT", far),
		cmd(far, "EXPIRETIME", "k2"),
		cmd("OK", "SET", "k3", "v", "KEEPTTL"),
		cmd("-1", "TTL", "k3"),
		cmd("OK", "SET", "k", "v", "EX", "10", "EX", "100"),
		cmd("100", "TTL", "k"),
		cmd("OK", "SET", "k", "v", "KEEPTTL", "KEEPTTL"),
		cmd("OK", "SET", "k", "v", "PXAT", huge),
		cmd(huge, "PEXPIRETIME", "k"),
		cmd("9223372036854776", "EXPIRETIME", "k"),

		// A time that has passed: the key is set and gone.
		cmd("OK", "SET", "k", "v", "EXAT", "1"),
		cmd("0", "EXISTS", "k"),
		cmd("OK", "SET", "k", "v"),
		cmd(`"v"`, "SET", "k", "w", "PXAT", "1", "GET"),
		cmd("(nil)", "GET", "k"),
		cmd("-2", "TTL", "k"),

		cmd(invalid("set"), "SET", "k", "v", "EX", "0"),
		cmd(invalid("set"), "SET", "k", "v", "EX", "-1"),
		cmd(invalid("set"), "SET", "k", "v", "PX", "0"),
		cmd(invalid("set"), "SET", "k", "v", "EXAT", "0"),
		cmd(invalid("set"), "SET", "k", "v", "PXAT", "-5"),
		cmd(invalid("set"), "SET", "k", "v", "EX", huge),
		cmd(invalid("set"), "SET", "k", "v", "EX", "9223372036854775"),
		cmd(invalid("set"), "SET", "k", "v", "PX", huge),
		cmd(invalid("set"), "SET", "k", "v", "EXAT", huge),
		cmd(invalid("set"), "SET", "k", "v", "EX", "0", "NX"),
		cmd(notInt, "SET", "k", "v", "EX", "abc"),
		cmd(notInt, "SET", "k", "v", "PX", "1.5"),
		cmd(notInt, "SET", "k", "v", "EX", "+1"),
		cmd(syntax, "SET", "k", "v", "EX", "abc", "BOGUS"),
		cmd(syntax, "SET", "k", "v", "EX", "10", "PX", "10"),
		cmd(syntax, "SET", "k", "v", "EXAT", "10", "PXAT", "10"),
		cmd(syntax, "SET", "k", "v", "EX", "10", "KEEPTTL"),
		cmd(syntax, "SET", "k", "v", "KEEPTTL", "PX", "10"),
		cmd(syntax, "SET", "k", "v", "PERSIST"),
		cmd("0", "EXISTS", "k"),

		cmd("OK", "SETEX", "k", "100", "v"),
		cmd("100", "TTL", "k"),
		cmd(`"v"`, "GET", "k"),
		cmd("OK", "PSETEX", "k", "100000", "w"),
		cmd("100", "TTL", "k"),
		cmd(`"w"`, "GET", "k"),
		cmd(invalid("setex"), "SETEX", "k", "0", "v"),
		cmd(invalid("setex"), "SETEX", "k", huge, "v"),
		cmd(invalid("psetex"), "PSETEX", "k", "-5", "v"),
		cmd(notInt, "SETEX", "k", "abc", "v"),
		cmd(arity("setex"), "SETEX", "k", "1"),
		cmd(arity("psetex"), "PSETEX", "k", "1", "v", "x"),
	}

	getex := []step{
		cmd("(nil)", "GETEX", "k"),
		cmd("(nil)", "GETEX", "k", "EX", "10"),
		cmd("(nil)", "GETEX", "k", "EX", "0"), // the key is looked up first
		cmd("(nil)", "GETEX", "k", "EX", "abc"),
		cmd(syntax, "GETEX", "k", "BOGUS"),
		cmd("OK", "SET", "k", "v"),
		cmd(`"v"`, "GETEX", "k"),
		cmd("-1", "TTL", "k"),
		cmd(`"v"`, "GETEX", "k", "EX", "100"),
		cmd("100", "TTL", "k"),
		cmd(`"v"`, "GETEX", "k"),
		cmd("100", "TTL", "k"),
		cmd(`"v"`, "GETEX", "k", "persist", "PERSIST"),
		cmd("-1", "TTL", "k"),
		cmd(`"v"`, "GETEX", "k", "PX", "100000"),
		cmd("100", "TTL", "k"),
		cmd(`"v"`, "GETEX", "k", "EXAT", far),
		cmd(farMS, "PEXPIRETIME", "k"),
		cmd(`"v"`, "GETEX", "k", "PXAT", "4000000000007"),
		cmd("4000000000007", "PEXPIRETIME", "k"),
		cmd(invalid("getex"), "GETEX", "k", "EX", "0"),
		cmd(invalid("getex"), "GETEX", "k", "PXAT", "-1"),
		cmd(invalid("getex"), "GETEX", "k", "EX", huge),
		cmd(notInt, "GETEX", "k", "EX", "abc"),
		cmd(syntax, "GETEX", "k", "EX"),
		cmd(syntax, "GETEX", "k", "PERSIST", "EX", "1"),
		cmd(syntax, "GETEX", "k", "EX", "1", "PERSIST"),
		cmd(syntax, "GETEX", "k", "EX", "5", "PX", "5"),
		cmd(syntax, "GETEX", "k", "KEEPTTL"),
		cmd(syntax, "GETEX", "k", "NX"),
		cmd("4000000000007", "PEXPIRETIME", "k"),
		cmd(`"v"`, "GETEX", "k", "EXAT", "1"),
		cmd("0", "EXISTS", "k"),
		cmd(arity("getex"), "GETEX"),
	}

	expire := []step{
		cmd("0", "EXPIRE", "k", "10"),
		cmd("0", "PERSIST", "k"),
		cmd("-2", "TTL", "k"),
		cmd("-2", "PTTL", "k"),
		cmd("-2", "EXPIRETIME", "k"),
		cmd("-2", "PEXPIRETIME", "k"),
		cmd("OK", "SET", "k", "v"),
		cmd("-1", "TTL", "k"),
		cmd("-1", "PTTL", "k"),
		cmd("-1", "EXPIRETIME", "k"),
		cmd("-1", "PEXPIRETIME", "k"),
		cmd("0", "PERSIST", "k"),
		cmd("1", "EXPIRE", "k", "100"),
		cmd("100", "TTL", "k"),
		cmd("1", "PERSIST", "k"),
		cmd("-1", "TTL", "k"),
		cmd("1", "PEXPIRE", "k", "100000"),
		cmd("100", "TTL", "k"),
		cmd("1", "EXPIREAT", "k", far),
		cmd(farMS, "PEXPIRETIME", "k"),
		cmd("1", "PEXPIREAT", "k", "4000000000499"),
		cmd(far, "EXPIRETIME", "k"),
		cmd("1", "PEXPIREAT", "k", "4000000000500"),
		cmd("4000000001", "EXPIRETIME", "k"),
		cmd(`"v"`, "GET", "k"),

		// NX, XX, GT and LT. A key with no expiry counts as living forever.
		cmd("1", "PERSIST", "k"),
		cmd("0", "EXPIREAT", "k", far, "XX"),
		cmd("0", "EXPIREAT", "k", far, "GT"),
		cmd("0", "EXPIREAT", "k", far, "XX", "LT"),
		cmd("-1", "TTL", "k"),
		cmd("1", "EXPIREAT", "k", far, "LT"),
		cmd("1", "PERSIST", "k"),
		cmd("1", "EXPIREAT", "k", far, "nx", "NX"),
		cmd("0", "EXPIREAT", "k", "4000000001", "NX"),
		cmd("0", "EXPIREAT", "k", far, "GT"),
		cmd("0", "EXPIREAT", "k", far, "LT"),
		cmd("0", "EXPIREAT", "k", "3999999999", "GT"),
		cmd("0", "EXPIREAT", "k", "4000000001", "LT"),
		cmd("1", "EXPIREAT", "k", "4000000001", "GT"),
		cmd("1", "EXPIREAT", "k", "3999999999", "LT"),
		cmd("1", "EXPIREAT", "k", "4000000002", "XX"),
		cmd("1", "EXPIREAT", "k", "4000000003", "XX", "GT"),
		cmd("4000000003", "EXPIRETIME", "k"),
		cmd("0", "EXPIRE", "k", "-1", "GT"),
		cmd("0", "EXPIRE", "k", "-1", "NX"),
		cmd("1", "EXISTS", "k"),
		cmd("1", "EXPIRE", "k", "-1", "LT"),
		cmd("0", "EXISTS", "k"),

		// An expiry that has already passed deletes the key.
		cmd("OK", "SET", "k", "v"),
		cmd("1", "EXPIRE", "k", "0"),
		cmd("0", "EXISTS", "k"),
		cmd("0", "EXPIRE", "k", "10"),
		cmd("OK", "SET", "k", "v"),
		cmd("1", "PEXPIREAT", "k", "1"),
		cmd("0", "EXISTS", "k"),
		cmd("OK", "SET", "k", "v"),
		cmd("1", "EXPIREAT", "k", "-1000"),
		cmd("0", "EXISTS", "k"),
		cmd("OK", "SET", "k", "v"),
		cmd("1", "PEXPIRE", "k", "-"+huge),
		cmd("0", "EXISTS", "k"),

		cmd("OK", "SET", "k", "v"),
		cmd("ERR(ERR NX and XX, GT or LT options at the same time are not compatible)", "EXPIRE", "k", "10", "NX", "XX"),
		cmd("ERR(ERR NX and XX, GT or LT options at the same time are not compatible)", "EXPIRE", "k", "10", "NX", "GT"),
		cmd("ERR(ERR NX and XX, GT or LT options at the same time are not compatible)", "EXPIRE", "k", "abc", "LT", "NX"),
		cmd("ERR(ERR GT and LT options at the same time are not compatible)", "EXPIRE", "k", "10", "GT", "LT"),
		cmd("ERR(ERR Unsupported option Foo)", "EXPIRE", "k", "abc", "Foo"),
		cmd(notInt, "EXPIRE", "k", "abc"),
		cmd(notInt, "PEXPIREAT", "k", "1.5"),
		cmd(invalid("expire"), "EXPIRE", "nokey", huge),
		cmd(invalid("expire"), "EXPIRE", "k", huge),
		cmd(invalid("expire"), "EXPIRE", "k", "-"+huge),
		cmd(invalid("pexpire"), "PEXPIRE", "k", huge),
		cmd(invalid("expireat"), "EXPIREAT", "k", huge),
		cmd(invalid("expireat"), "EXPIREAT", "k", "-"+huge),
		cmd("-1", "TTL", "k"),
		cmd("1", "PEXPIREAT", "k", huge),
		cmd(huge, "PEXPIRETIME", "k"),
		cmd(arity("expire"), "EXPIRE", "k"),
		cmd(arity("pexpireat"), "PEXPIREAT", "k"),
		cmd(arity("ttl"), "TTL", "k", "x"),
		cmd(arity("persist"), "PERSIST"),
	}

	// What the older commands do to the expiry of a key.
	keep := []step{
		cmd("OK", "SET", "k", "1", "EXAT", far),
		cmd("2", "INCR", "k"),
		cmd("1", "DECR", "k"),
		cmd("6", "INCRBY", "k", "5"),
		cmd("4", "DECRBY", "k", "2"),
		cmd(`"5.5"`, "INCRBYFLOAT", "k", "1.5"),
		cmd("4", "APPEND", "k", "x"),
		cmd("4", "SETRANGE", "k", "0", "y"),
		cmd("4", "SETRANGE", "k", "0", ""),
		cmd("0", "SETNX", "k", "3"),
		cmd("0", "MSETNX", "k", "3", "k2", "3"),
		cmd("(nil)", "SET", "k", "6", "NX"),
		cmd(`"y.5x"`, "GET", "k"),
		cmd("4", "STRLEN", "k"),
		cmd(`".5"`, "GETRANGE", "k", "1", "2"),
		cmd(far, "EXPIRETIME", "k"),

		cmd(`"y.5x"`, "GETSET", "k", "2"),
		cmd("-1", "TTL", "k"),
		cmd("1", "EXPIREAT", "k", far),
		cmd(`"2"`, "SET", "k", "3", "XX", "GET"),
		cmd("-1", "TTL", "k"),
		cmd("1", "EXPIREAT", "k", far),
		cmd("OK", "MSET", "k", "5"),
		cmd("-1", "TTL", "k"),
		cmd("1", "EXPIREAT", "k", far),
		cmd(`"5"`, "GETDEL", "k"),
		cmd("OK", "SET", "k", "1", "KEEPTTL"),
		cmd("-1", "TTL", "k"),

		// An expired key is like a missing one.
		cmd("OK", "SET", "k", "9", "PXAT", "1"),
		cmd("(nil)", "GET", "k"),
		cmd(`[(nil)]`, "MGET", "k"),
		cmd("0", "EXISTS", "k"),
		cmd("0", "STRLEN", "k"),
		cmd(`""`, "GETRANGE", "k", "0", "-1"),
		cmd("0", "DEL", "k"),
		cmd("(nil)", "GETDEL", "k"),
		cmd("1", "INCR", "k"),
		cmd("-1", "TTL", "k"),
		cmd("OK", "SET", "k", "9", "PXAT", "1"),
		cmd("1", "APPEND", "k", "a"),
		cmd("-1", "TTL", "k"),
		cmd("OK", "SET", "k", "9", "PXAT", "1"),
		cmd("2", "SETRANGE", "k", "1", "a"),
		cmd(`"\x00a"`, "GET", "k"),
		cmd("OK", "SET", "k", "9", "PXAT", "1"),
		cmd("(nil)", "SET", "k", "8", "XX"),
		cmd("1", "SETNX", "k", "8"),
		cmd("OK", "SET", "k", "9", "PXAT", "1"),
		cmd("1", "MSETNX", "k", "8"),
		cmd("OK", "SET", "k", "9", "PXAT", "1"),
		cmd("(nil)", "GETSET", "k", "8"),
		cmd("OK", "SET", "k", "9", "PXAT", "1"),
		cmd("OK", "SET", "k", "8", "KEEPTTL"),
		cmd("-1", "TTL", "k"),
		cmd("OK", "SET", "k", "9", "PXAT", "1"),
		cmd("OK", "SET", "k2", "9"),
		cmd(`["0" ["k2"]]`, "SCAN", "0"),
		cmd("1", "DBSIZE"),
	}

	commandTables["expiry-set"] = set
	commandTables["expiry-getex"] = getex
	commandTables["expiry-expire"] = expire
	commandTables["expiry-keep"] = keep
}

func TestExpirySetCommands(t *testing.T)     { runTable(t, "expiry-set") }
func TestGetEx(t *testing.T)                 { runTable(t, "expiry-getex") }
func TestExpireCommands(t *testing.T)        { runTable(t, "expiry-expire") }
func TestExpiryOfOtherCommands(t *testing.T) { runTable(t, "expiry-keep") }

// TestKeysExpire waits for short lifetimes to run out.
func TestKeysExpire(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	// One run of pipelined commands, as a plain SET may follow an expiring one.
	for _, args := range [][]string{
		{"SET", "a", "1", "PX", "200"},
		{"PSETEX", "b", "200", "1"},
		{"SET", "c", "1"},
		{"PEXPIRE", "c", "200"},
		{"SET", "d", "1", "PX", "200"},
		{"SET", "d", "2"},
		{"SET", "e", "1", "EX", "100"},
	} {
		c.send(args...)
	}
	for _, want := range []string{"OK", "OK", "OK", "1", "OK", "OK", "OK"} {
		if got := c.read().String(); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	for _, key := range []string{"a", "b", "c"} {
		pttl, err := strconv.ParseInt(c.do("PTTL", key), 10, 64)
		if err != nil || pttl > 200 || pttl < -2 {
			t.Errorf("PTTL %s = %d, %v", key, pttl, err)
		}
	}
	time.Sleep(250 * time.Millisecond)
	for _, s := range []step{
		cmd(`[(nil) (nil) (nil) "2" "1"]`, "MGET", "a", "b", "c", "d", "e"),
		cmd("2", "DBSIZE"),
		cmd(`["0" ["d" "e"]]`, "SCAN", "0"),
		cmd("-2", "PTTL", "a"),
	} {
		if got := c.do(s.args...); got != s.want {
			t.Errorf("%q = %s, want %s", s.args, got, s.want)
		}
	}
}

// TestRelativeExpiry checks the times that relative lifetimes turn into.
func TestRelativeExpiry(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	for _, tc := range []struct {
		args []string
		life time.Duration
	}{
		{[]string{"SET", "k", "v", "EX", "1000"}, 1000 * time.Second},
		{[]string{"SET", "k", "v", "PX", "5000"}, 5 * time.Second},
		{[]string{"SETEX", "k", "1000", "v"}, 1000 * time.Second},
		{[]string{"PSETEX", "k", "5000", "v"}, 5 * time.Second},
		{[]string{"GETEX", "k", "EX", "2000"}, 2000 * time.Second},
		{[]string{"EXPIRE", "k", "3000"}, 3000 * time.Second},
		{[]string{"PEXPIRE", "k", "7000"}, 7 * time.Second},
	} {
		before := time.Now().Add(tc.life).UnixMilli()
		c.do(tc.args...)
		after := time.Now().Add(tc.life).UnixMilli()
		at, err := strconv.ParseInt(c.do("PEXPIRETIME", "k"), 10, 64)
		if err != nil || at < before || at > after {
			t.Errorf("after %q the key expires at %d, want in [%d, %d]", tc.args, at, before, after)
		}
	}
	// TTL rounds to the nearest second.
	c.do("PEXPIRE", "k", "100900")
	if got := c.do("TTL", "k"); got != "101" {
		t.Errorf("TTL = %s", got)
	}
	// The largest time neither overflows the reply nor the rounding.
	c.do("PEXPIREAT", "k", strconv.FormatInt(math.MaxInt64, 10))
	if got, err := strconv.ParseInt(c.do("TTL", "k"), 10, 64); err != nil || got < math.MaxInt64/2000 {
		t.Errorf("TTL = %d, %v", got, err)
	}
}
