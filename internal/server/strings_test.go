package server

import (
	"strings"
	"testing"

	taukv "github.com/Ziyadin23/TauKV"
)

func init() {
	const (
		notInt = "ERR(ERR value is not an integer or out of range)"
		offset = "ERR(ERR offset is out of range)"
	)
	commandTables["strings"] = []step{
		cmd("0", "STRLEN", "k"),
		cmd("0", "APPEND", "k", ""),
		cmd("1", "EXISTS", "k"),
		cmd("5", "APPEND", "k", "Hello"),
		cmd("11", "APPEND", "k", " World"),
		cmd("11", "APPEND", "k", ""),
		cmd(`"Hello World"`, "GET", "k"),
		cmd("11", "STRLEN", "k"),
		cmd("ERR(ERR wrong number of arguments for 'append' command)", "APPEND", "k"),
		cmd("ERR(ERR wrong number of arguments for 'strlen' command)", "STRLEN", "k", "k"),

		cmd(`"Hello"`, "GETRANGE", "k", "0", "4"),
		cmd(`"World"`, "GETRANGE", "k", "-5", "-1"),
		cmd(`"Hello World"`, "GETRANGE", "k", "0", "-1"),
		cmd(`"Hello World"`, "GETRANGE", "k", "-100", "100"),
		cmd(`"d"`, "GETRANGE", "k", "10", "100"),
		cmd(`""`, "GETRANGE", "k", "11", "100"),
		cmd(`""`, "GETRANGE", "k", "5", "4"),
		cmd(`""`, "GETRANGE", "k", "-1", "-5"),
		cmd(`"H"`, "GETRANGE", "k", "0", "-100"),
		cmd(`"H"`, "GETRANGE", "k", "-100", "-100"),
		cmd(`""`, "GETRANGE", "k", "-100", "-101"),
		cmd(`"Hello World"`, "GETRANGE", "k", "-9223372036854775808", "9223372036854775807"),
		cmd(`""`, "GETRANGE", "missing", "0", "-1"),
		cmd(notInt, "GETRANGE", "k", "a", "1"),
		cmd(notInt, "GETRANGE", "k", "1", "1.0"),
		cmd("ERR(ERR wrong number of arguments for 'getrange' command)", "GETRANGE", "k", "1"),

		cmd("11", "SETRANGE", "k", "6", "Redis"),
		cmd(`"Hello Redis"`, "GET", "k"),
		cmd("13", "SETRANGE", "k", "11", "!!"),
		cmd("13", "SETRANGE", "k", "0", "J"),
		cmd(`"Jello Redis!!"`, "GET", "k"),
		cmd("13", "SETRANGE", "k", "100", ""),
		cmd("8", "SETRANGE", "k2", "5", "abc"),
		cmd(`"\x00\x00\x00\x00\x00abc"`, "GET", "k2"),
		cmd("0", "SETRANGE", "k3", "5", ""),
		cmd("0", "SETRANGE", "k3", "9223372036854775807", ""),
		cmd("0", "EXISTS", "k3"),
		cmd(offset, "SETRANGE", "k", "-1", "x"),
		cmd(offset, "SETRANGE", "k3", "-1", ""),
		cmd(notInt, "SETRANGE", "k", "x", "x"),
		cmd("ERR(ERR wrong number of arguments for 'setrange' command)", "SETRANGE", "k", "1"),

		cmd("1", "MSETNX", "k4", "a", "k5", "b"),
		cmd("0", "MSETNX", "k6", "c", "k5", "d"),
		cmd("0", "EXISTS", "k6"),
		cmd(`["a" "b"]`, "MGET", "k4", "k5"),
		cmd("1", "MSETNX", "k7", "first", "k7", "last"),
		cmd(`"last"`, "GET", "k7"),
		cmd("ERR(ERR wrong number of arguments for 'msetnx' command)", "MSETNX", "k8"),
		cmd("ERR(ERR wrong number of arguments for 'msetnx' command)", "MSETNX", "k8", "a", "k9"),
	}
}

func TestStringCommands(t *testing.T) { runTable(t, "strings") }

func TestStringSizeLimit(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	const tooLong = "ERR(ERR string exceeds maximum allowed size (proto-max-bulk-len))"
	for _, args := range [][]string{
		{"SETRANGE", "k", "67108864", "x"},
		{"SETRANGE", "k", "9223372036854775807", "x"},
		{"APPEND", "k", strings.Repeat("v", taukv.MaxValueSize+1)},
	} {
		if got := c.do(args...); got != tooLong {
			t.Errorf("%s %s = %s", args[0], args[1], got)
		}
	}
	if got := c.do("SETRANGE", "k", "67108863", "x"); got != "67108864" {
		t.Fatalf("SETRANGE to the limit = %s", got)
	}
	if got := c.do("APPEND", "k", "x"); got != tooLong {
		t.Errorf("APPEND past the limit = %s", got)
	}
	if got := c.do("STRLEN", "k"); got != "67108864" {
		t.Errorf("STRLEN = %s", got)
	}
}
