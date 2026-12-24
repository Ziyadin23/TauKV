package server

import (
	"testing"
)

// step is a command and the reply it must get, rendered as resp.Reply.String
// does. The same tables are replayed against Redis by TestRedisCompat.
type step struct {
	args []string
	want string
}

// cmd builds a step.
func cmd(want string, args ...string) step { return step{args, want} }

// commandTables holds the reply tables by name. Every table starts from an
// empty database and uses only keys beginning with "k".
var commandTables = map[string][]step{}

func runTable(t *testing.T, name string) {
	t.Helper()
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	for _, s := range commandTables[name] {
		if got := c.do(s.args...); got != s.want {
			t.Errorf("%q = %s, want %s", s.args, got, s.want)
		}
	}
}
