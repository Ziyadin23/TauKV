package server

import "testing"

func init() {
	const syntax = "ERR(ERR syntax error)"
	commandTables["set"] = []step{
		cmd("(nil)", "SET", "k", "v", "XX"),
		cmd("0", "EXISTS", "k"),
		cmd("OK", "SET", "k", "v1", "NX"),
		cmd("(nil)", "SET", "k", "v2", "NX"),
		cmd(`"v1"`, "GET", "k"),
		cmd("OK", "SET", "k", "v3", "xx"),
		cmd(`"v3"`, "SET", "k", "v4", "GET"),
		cmd(`"v4"`, "SET", "k", "v5", "NX", "GET"),
		cmd(`"v4"`, "GET", "k"),
		cmd(`"v4"`, "SET", "k", "v5", "get", "XX"),
		cmd("(nil)", "SET", "k2", "a", "GET", "XX"),
		cmd("(nil)", "SET", "k2", "a", "GET", "NX"),
		cmd(`"a"`, "GET", "k2"),
		cmd("(nil)", "SET", "k3", "", "GET"),
		cmd(`""`, "SET", "k3", "x", "GET"),
		cmd("OK", "SET", "k", "v", "XX", "XX"),
		cmd(syntax, "SET", "k", "v", "NX", "XX"),
		cmd(syntax, "SET", "k", "v", "XX", "NX"),
		cmd(syntax, "SET", "k", "v", "BOGUS"),
		cmd(syntax, "SET", "k", "v", "EX"),
		cmd(syntax, "SET", "k", "v", "GET", "PXAT"),
		cmd("ERR(ERR wrong number of arguments for 'set' command)", "SET", "k"),

		cmd("1", "SETNX", "k4", "first"),
		cmd("0", "SETNX", "k4", "second"),
		cmd(`"first"`, "GET", "k4"),
		cmd("ERR(ERR wrong number of arguments for 'setnx' command)", "SETNX", "k4"),

		cmd("(nil)", "GETSET", "k5", "one"),
		cmd(`"one"`, "GETSET", "k5", "two"),
		cmd(`"two"`, "GET", "k5"),
		cmd("ERR(ERR wrong number of arguments for 'getset' command)", "GETSET", "k5"),

		cmd(`"two"`, "GETDEL", "k5"),
		cmd("(nil)", "GETDEL", "k5"),
		cmd("0", "EXISTS", "k5"),
		cmd("ERR(ERR wrong number of arguments for 'getdel' command)", "GETDEL", "k5", "k4"),
	}
}

func TestSetCommands(t *testing.T) { runTable(t, "set") }

func TestSetExpiryRejected(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	for _, opts := range [][]string{{"EX", "1"}, {"PX", "1"}, {"EXAT", "1"}, {"PXAT", "1"}, {"KEEPTTL"}, {"NX", "ex", "1", "GET"}} {
		args := append([]string{"SET", "k", "v"}, opts...)
		if got := c.do(args...); got != "ERR(ERR expiry options are not supported)" {
			t.Errorf("%q = %s", args, got)
		}
	}
	if got := c.do("GET", "k"); got != "(nil)" {
		t.Fatalf("rejected SET wrote %s", got)
	}
}
