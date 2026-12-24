package server

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Ziyadin23/TauKV/internal/resp"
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

// concurrently runs fn once on each of n connections at the same time.
func concurrently(t *testing.T, addr string, n int, fn func(worker int, c *client)) {
	t.Helper()
	clients := make([]*client, n)
	for i := range clients {
		clients[i] = dial(t, addr)
	}
	var wg sync.WaitGroup
	for i, c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fn(i, c)
		}()
	}
	wg.Wait()
}

// exchange writes a pipeline and returns its n replies. Unlike client.do it
// may be used outside the test goroutine.
func (c *client) exchange(pipeline []byte, n int) []resp.Reply {
	if _, err := c.conn.Write(pipeline); err != nil {
		c.t.Error(err)
		return nil
	}
	replies := make([]resp.Reply, 0, n)
	for range n {
		rep, err := c.r.ReadReply()
		if err != nil {
			c.t.Error(err)
			break
		}
		if rep.Type == '-' {
			c.t.Error(rep.Str)
		}
		replies = append(replies, rep)
	}
	return replies
}

func TestConcurrentIncr(t *testing.T) {
	ts := startServer(t, Config{})
	const workers, each = 16, 200
	concurrently(t, ts.addr, workers, func(i int, c *client) {
		incr := [][]string{{"INCR", "n"}, {"INCRBY", "n", "1"}, {"INCRBYFLOAT", "n", "1"}, {"DECRBY", "n", "-1"}}[i%4]
		for range each {
			c.exchange(resp.AppendCommand(nil, incr...), 1)
		}
	})
	if got := dial(t, ts.addr).do("GET", "n"); got != fmt.Sprintf(`"%d"`, workers*each) {
		t.Fatalf("n = %s, want %d", got, workers*each)
	}
}

// TestConcurrentSetAndIncr races blind writes, single and pipelined, against
// increments. Every blind write stores a multiple of a number larger than all
// the increments together, so an increment computed from a value read before
// a write but committed after it would bring the older value back.
func TestConcurrentSetAndIncr(t *testing.T) {
	ts := startServer(t, Config{})
	const writers, rounds, step = 8, 300, 1_000_000
	concurrently(t, ts.addr, 2*writers, func(i int, c *client) {
		key := "k" + strconv.Itoa(i%writers)
		if i >= writers {
			for range rounds * 2 {
				c.exchange(resp.AppendCommand(nil, "INCR", key), 1)
			}
			return
		}
		// The only writer of blind values to this key: after a SET its value
		// can only grow by increments until the next SET.
		for r := 1; r <= rounds; r++ {
			v := strconv.Itoa(r * step)
			var p []byte
			if r%2 == 0 {
				p = resp.AppendCommand(p, "SET", key, v)
				p = resp.AppendCommand(p, "SET", "other"+key, v) // a pipelined run
			} else {
				p = resp.AppendCommand(p, "MSET", key, v)
				p = resp.AppendCommand(p, "PING")
			}
			p = resp.AppendCommand(p, "GET", key)
			replies := c.exchange(p, 3)
			if len(replies) != 3 {
				return
			}
			if n, _ := strconv.Atoi(replies[2].Str); n < r*step || n >= (r+1)*step {
				t.Errorf("%s = %d after writing %s", key, n, v)
				return
			}
		}
	})
}

func TestConcurrentAppend(t *testing.T) {
	ts := startServer(t, Config{})
	const workers, each = 16, 100
	concurrently(t, ts.addr, workers, func(i int, c *client) {
		for j := range each {
			c.exchange(resp.AppendCommand(nil, "APPEND", "log", fmt.Sprintf("%02d:%03d;", i, j)), 1)
		}
	})
	v, err := ts.db.Get([]byte("log"))
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Split(strings.TrimSuffix(string(v), ";"), ";")
	next := make([]int, workers)
	for _, fragment := range got {
		var i, j int
		if _, err := fmt.Sscanf(fragment, "%d:%d", &i, &j); err != nil || j != next[i] {
			t.Fatalf("fragment %q out of order or damaged", fragment)
		}
		next[i]++
	}
	if len(got) != workers*each {
		t.Fatalf("%d fragments, want %d", len(got), workers*each)
	}
}

// TestConcurrentExclusiveCommands checks that commands which report whether a
// key existed agree on a single winner.
func TestConcurrentExclusiveCommands(t *testing.T) {
	ts := startServer(t, Config{})
	const workers, rounds = 8, 100
	wins := make([]atomic.Int64, 4)
	concurrently(t, ts.addr, workers, func(_ int, c *client) {
		for r := range rounds {
			k := strconv.Itoa(r)
			p := resp.AppendCommand(nil, "SETNX", "a"+k, "v")
			p = resp.AppendCommand(p, "MSETNX", "b"+k, "v", "c"+k, "v")
			p = resp.AppendCommand(p, "SET", "d"+k, "v", "NX")
			replies := c.exchange(p, 3)
			if len(replies) != 3 {
				return
			}
			wins[0].Add(replies[0].Int)
			wins[1].Add(replies[1].Int)
			if !replies[2].Null {
				wins[2].Add(1)
			}
		}
	})
	// The keys exist now: of concurrent removals only one may count each.
	concurrently(t, ts.addr, workers, func(i int, c *client) {
		for r := range rounds {
			k := strconv.Itoa(r)
			p := resp.AppendCommand(nil, "DEL", "a"+k, "b"+k, "c"+k)
			p = resp.AppendCommand(p, "GETDEL", "d"+k)
			replies := c.exchange(p, 2)
			if len(replies) != 2 {
				return
			}
			wins[3].Add(replies[0].Int)
			if !replies[1].Null {
				wins[3].Add(1)
			}
		}
	})
	for i, want := range []int64{rounds, rounds, rounds, 4 * rounds} {
		if got := wins[i].Load(); got != want {
			t.Errorf("count %d = %d, want %d", i, got, want)
		}
	}
}

func TestStripeSet(t *testing.T) {
	l := newKeyLocks()
	var set stripeSet
	want := map[*lockStripe]bool{}
	for i := range 5000 {
		k := []byte(strconv.Itoa(i % 3000))
		l.add(&set, k)
		want[&l.stripes[l.index(k)]] = true
	}
	last, n := -1, 0
	l.each(&set, func(s *lockStripe) {
		i := 0
		for &l.stripes[i] != s {
			i++
		}
		if i <= last || !want[s] {
			t.Fatalf("stripe %d after %d", i, last)
		}
		last, n = i, n+1
	})
	if n != len(want) {
		t.Fatalf("visited %d stripes, want %d", n, len(want))
	}
}

// TestPipelinedReadModifyWrite mixes the new commands into pipelines with
// runs of plain SETs.
func TestPipelinedReadModifyWrite(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	var p []byte
	var want []string
	add := func(reply string, args ...string) {
		p = resp.AppendCommand(p, args...)
		want = append(want, reply)
	}
	for i := range 200 {
		v := strconv.Itoa(i)
		add("OK", "SET", "a", v)
		add("OK", "SET", "b", v)
		add(strconv.Itoa(i+1), "INCR", "a")
		add("OK", "SET", "c", "x")
		add("(nil)", "SET", "c", "y", "NX") // not batched with the plain SETs
		add(`"x"`, "SET", "c", "z", "GET")
		add("OK", "SET", "c", "w")
		add("1", "STRLEN", "c")
		add(fmt.Sprintf("%q", v), "GET", "b")
	}
	if _, err := c.conn.Write(p); err != nil {
		t.Fatal(err)
	}
	for i, w := range want {
		if got := c.read().String(); got != w {
			t.Fatalf("reply %d = %s, want %s", i, got, w)
		}
	}
}
