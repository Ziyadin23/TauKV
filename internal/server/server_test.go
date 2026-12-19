package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

type testServer struct {
	srv  *Server
	db   *taukv.DB
	addr string
	done chan error
}

func startServer(t *testing.T, cfg Config) *testServer {
	t.Helper()
	db, err := taukv.Open(t.TempDir(), &taukv.Options{Sync: taukv.SyncOff, MemtableSize: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ts := &testServer{srv: New(db, cfg), db: db, addr: ln.Addr().String(), done: make(chan error, 1)}
	go func() { ts.done <- ts.srv.Serve(ln) }()
	t.Cleanup(func() {
		ts.srv.Shutdown(context.Background())
		db.Close()
	})
	return ts
}

type client struct {
	t    *testing.T
	conn net.Conn
	r    *resp.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(30 * time.Second))
	return &client{t: t, conn: c, r: resp.NewReader(c)}
}

func (c *client) send(args ...string) {
	c.t.Helper()
	if _, err := c.conn.Write(resp.AppendCommand(nil, args...)); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) read() resp.Reply {
	c.t.Helper()
	rep, err := c.r.ReadReply()
	if err != nil {
		c.t.Fatalf("read reply: %v", err)
	}
	return rep
}

// do sends a command and returns the reply rendered as a string.
func (c *client) do(args ...string) string {
	c.t.Helper()
	c.send(args...)
	return c.read().String()
}

func TestBasicCommands(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"PING"}, "PONG"},
		{[]string{"ping", "hi"}, `"hi"`},
		{[]string{"ECHO", "x y"}, `"x y"`},
		{[]string{"GET", "k"}, "(nil)"},
		{[]string{"SET", "k", "v1"}, "OK"},
		{[]string{"GET", "k"}, `"v1"`},
		{[]string{"SET", "k", "v2"}, "OK"},
		{[]string{"GET", "k"}, `"v2"`},
		{[]string{"EXISTS", "k", "nope", "k"}, "2"},
		{[]string{"MSET", "a", "1", "b", "2", "c", "3"}, "OK"},
		{[]string{"MGET", "a", "missing", "c"}, `["1" (nil) "3"]`},
		{[]string{"DBSIZE"}, "4"},
		{[]string{"DEL", "a", "b", "a", "missing"}, "2"},
		{[]string{"DBSIZE"}, "2"},
		{[]string{"GET", "a"}, "(nil)"},
		{[]string{"SELECT", "0"}, "OK"},
		{[]string{"SELECT", "1"}, "ERR(ERR DB index is out of range (TauKV has a single database))"},
		{[]string{"SET", "k", "v", "EX", "10"}, "ERR(ERR syntax error (SET options are not supported))"},
		{[]string{"MSET", "a"}, "ERR(ERR wrong number of arguments for 'mset' command)"},
		{[]string{"MSET", "a", "1", "b"}, "ERR(ERR wrong number of arguments for 'mset' command)"},
		{[]string{"GET"}, "ERR(ERR wrong number of arguments for 'get' command)"},
		{[]string{"COMMAND", "DOCS"}, "[]"},
		{[]string{"CONFIG", "GET", "save"}, `["save" ""]`},
		{[]string{"CONFIG", "GET", "*"}, `["save" "" "appendonly" "yes"]`},
		{[]string{"CONFIG", "GET", "maxmemory"}, "[]"},
		{[]string{"CONFIG", "SET", "x", "y"}, "ERR(ERR CONFIG subcommand not supported)"},
		{[]string{"FROB", "x"}, "ERR(ERR unknown command 'FROB', with args beginning with: 'x' )"},
	}
	for _, s := range steps {
		if got := c.do(s.args...); got != s.want {
			t.Errorf("%v = %s, want %s", s.args, got, s.want)
		}
	}
	info := c.do("INFO")
	for _, want := range []string{"redis_version:", "connected_clients:1", "total_commands_processed:", "level0:files="} {
		if !strings.Contains(info, want) {
			t.Errorf("INFO missing %q", want)
		}
	}
	if got := c.do("QUIT"); got != "OK" {
		t.Fatalf("QUIT = %s", got)
	}
	if _, err := c.r.ReadReply(); err != io.EOF {
		t.Fatalf("connection should be closed after QUIT, got %v", err)
	}
}

func TestBinarySafe(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	key := "k\x00\r\n\xff"
	val := strings.Repeat("\x00\r\n$*", 1000)
	c.do("SET", key, val)
	c.send("GET", key)
	if rep := c.read(); rep.Str != val {
		t.Fatal("binary value corrupted")
	}
	big := strings.Repeat("x", 4<<20)
	if got := c.do("SET", "big", big); got != "OK" {
		t.Fatal(got)
	}
	c.send("GET", "big")
	if rep := c.read(); rep.Str != big {
		t.Fatal("large value corrupted")
	}
}

func TestInlineCommands(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	c.conn.Write([]byte("SET greeting \"hello world\"\r\nGET greeting\r\nPING\n"))
	for _, want := range []string{"OK", `"hello world"`, "PONG"} {
		if got := c.read().String(); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}

func TestPipelining(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	const n = 5000
	var buf []byte
	for i := 0; i < n; i++ {
		buf = resp.AppendCommand(buf, "SET", fmt.Sprintf("key:%05d", i), fmt.Sprintf("v%d", i))
		buf = resp.AppendCommand(buf, "GET", fmt.Sprintf("key:%05d", i))
	}
	go c.conn.Write(buf) // one large write carrying 10000 commands
	for i := 0; i < n; i++ {
		if got := c.read().String(); got != "OK" {
			t.Fatalf("SET %d = %s", i, got)
		}
		if got := c.read().String(); got != fmt.Sprintf(`"v%d"`, i) {
			t.Fatalf("GET %d = %s", i, got)
		}
	}
}

func TestProtocolErrorClosesConnection(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	c.conn.Write([]byte("*1\r\n:oops\r\n"))
	rep := c.read()
	if rep.Type != '-' || !strings.Contains(rep.Str, "Protocol error") {
		t.Fatalf("got %s", rep)
	}
	if _, err := c.r.ReadReply(); err == nil {
		t.Fatal("connection should be closed")
	}
}

func TestScan(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	var want []string
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("user:%04d", i)
		want = append(want, k)
		c.do("SET", k, "x")
	}
	for i := 0; i < 50; i++ {
		c.do("SET", fmt.Sprintf("item:%02d", i), "y")
	}

	scanAll := func(extra ...string) []string {
		var keys []string
		cursor := "0"
		for calls := 0; ; calls++ {
			if calls > 10000 {
				t.Fatal("SCAN does not terminate")
			}
			c.send(append([]string{"SCAN", cursor}, extra...)...)
			rep := c.read()
			if rep.Type != '*' || len(rep.Array) != 2 {
				t.Fatalf("bad SCAN reply %s", rep)
			}
			for _, k := range rep.Array[1].Array {
				keys = append(keys, k.Str)
			}
			cursor = rep.Array[0].Str
			if cursor == "0" {
				return keys
			}
		}
	}

	got := scanAll("MATCH", "user:*", "COUNT", "37")
	if !slices.Equal(got, want) {
		t.Fatalf("SCAN MATCH returned %d keys, want %d in sorted order", len(got), len(want))
	}
	if all := scanAll(); len(all) != 1050 || !slices.IsSorted(all) {
		t.Fatalf("full SCAN returned %d keys (sorted=%v)", len(all), slices.IsSorted(all))
	}
	rng := scanAll("START", "user:0100", "END", "user:0200", "COUNT", "7")
	if !slices.Equal(rng, want[100:200]) {
		t.Fatalf("SCAN START/END returned %d keys: %v...", len(rng), rng[:min(3, len(rng))])
	}
	if got := c.do("SCAN", "123456789"); !strings.Contains(got, "invalid or expired cursor") {
		t.Fatalf("unknown cursor: %s", got)
	}
	if got := c.do("SCAN", "0", "COUNT", "0"); !strings.HasPrefix(got, "ERR") {
		t.Fatalf("COUNT 0: %s", got)
	}
}

func TestMaxClients(t *testing.T) {
	ts := startServer(t, Config{MaxClients: 2})
	a := dial(t, ts.addr)
	b := dial(t, ts.addr)
	a.do("PING")
	b.do("PING")
	c := dial(t, ts.addr)
	rep, err := c.r.ReadReply()
	if err != nil || rep.Type != '-' || !strings.Contains(rep.Str, "max number of clients") {
		t.Fatalf("third client: %v %v", rep, err)
	}
	a.conn.Close()
	// Once a slot frees up, new clients are accepted again.
	deadline := time.Now().Add(5 * time.Second)
	for {
		d := dial(t, ts.addr)
		d.send("PING")
		if rep, err := d.r.ReadReply(); err == nil && rep.Str == "PONG" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("slot was not released")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestConcurrentClients(t *testing.T) {
	ts := startServer(t, Config{})
	var wg sync.WaitGroup
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := dial(t, ts.addr)
			for i := 0; i < 200; i++ {
				k := fmt.Sprintf("c%d:%d", g, i)
				if got := c.do("SET", k, k); got != "OK" {
					t.Errorf("SET: %s", got)
					return
				}
				if got := c.do("GET", k); got != fmt.Sprintf("%q", k) {
					t.Errorf("GET: %s", got)
					return
				}
			}
		}()
	}
	wg.Wait()
	c := dial(t, ts.addr)
	if got := c.do("DBSIZE"); got != "4000" {
		t.Fatalf("DBSIZE = %s", got)
	}
}

// TestGracefulShutdown checks that commands already sent are answered,
// that the server then closes connections and stops accepting, and that
// Serve returns ErrServerClosed.
func TestGracefulShutdown(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	idle := dial(t, ts.addr)
	idle.do("PING")

	var buf []byte
	for i := 0; i < 2000; i++ {
		buf = resp.AppendCommand(buf, "SET", fmt.Sprintf("k%d", i), "v")
	}
	c.conn.Write(buf)
	time.Sleep(20 * time.Millisecond) // let the server start reading the pipeline

	if err := ts.srv.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-ts.done; !errors.Is(err, ErrServerClosed) {
		t.Fatalf("Serve returned %v", err)
	}
	// Every reply the server wrote is a complete OK; then the stream ends.
	answered := 0
	for {
		rep, err := c.r.ReadReply()
		if err != nil {
			break
		}
		if rep.String() != "OK" {
			t.Fatalf("reply %d = %s", answered, rep)
		}
		answered++
	}
	if answered == 0 {
		t.Fatal("no buffered command was answered before shutdown")
	}
	if _, err := idle.r.ReadReply(); err == nil {
		t.Fatal("idle connection should be closed")
	}
	if conn, err := net.DialTimeout("tcp", ts.addr, time.Second); err == nil {
		conn.Close()
		t.Fatal("server still accepting after shutdown")
	}
	// Answered writes are in the database.
	if _, err := ts.db.Get([]byte("k0")); err != nil {
		t.Fatalf("k0: %v", err)
	}
	t.Logf("%d of 2000 pipelined commands answered before shutdown", answered)
}

// TestPipelinedSetRuns checks that runs of pipelined SETs (which the server
// commits as one batch) keep their order relative to other commands.
func TestPipelinedSetRuns(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	var buf []byte
	var want []string
	for i := 0; i < 300; i++ {
		k := fmt.Sprintf("k%d", i%7)
		buf = resp.AppendCommand(buf, "SET", k, fmt.Sprint(i))
		want = append(want, "OK")
		if i%10 == 9 {
			buf = resp.AppendCommand(buf, "GET", k)
			want = append(want, fmt.Sprintf("%q", fmt.Sprint(i)))
		}
		if i%50 == 49 {
			buf = resp.AppendCommand(buf, "DEL", k)
			want = append(want, "1")
			buf = resp.AppendCommand(buf, "SET", "x", "y", "EX", "1") // an invalid SET ends a run too
			want = append(want, "ERR(ERR syntax error (SET options are not supported))")
		}
	}
	buf = resp.AppendCommand(buf, "SET", "last", "v")
	want = append(want, "OK")
	if _, err := c.conn.Write(buf); err != nil {
		t.Fatal(err)
	}
	for i, w := range want {
		if got := c.read().String(); got != w {
			t.Fatalf("reply %d = %s, want %s", i, got, w)
		}
	}
	if got := c.do("GET", "last"); got != `"v"` {
		t.Fatalf("last = %s", got)
	}
	if got := c.do("INFO"); !strings.Contains(got, fmt.Sprintf("total_commands_processed:%d", len(want)+2)) {
		t.Errorf("command count wrong in INFO")
	}
}

// flakyListener fails the first n Accept calls with a non-timeout error,
// then delegates to the real listener.
type flakyListener struct {
	net.Listener
	mu    sync.Mutex
	fails int
	calls int
}

func (l *flakyListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	l.calls++
	if l.fails > 0 {
		l.fails--
		l.mu.Unlock()
		return nil, errors.New("accept: too many open files")
	}
	l.mu.Unlock()
	return l.Listener.Accept()
}

func TestServeSurvivesAcceptErrors(t *testing.T) {
	db, err := taukv.Open(t.TempDir(), &taukv.Options{Sync: taukv.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := &flakyListener{Listener: inner, fails: 3}
	srv := New(db, Config{})
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	defer srv.Shutdown(context.Background())

	c := dial(t, inner.Addr().String())
	if got := c.do("PING"); got != "PONG" {
		t.Fatalf("PING = %s", got)
	}
	select {
	case err := <-done:
		t.Fatalf("Serve returned after transient accept errors: %v", err)
	default:
	}
}

func TestServeReturnsErrorWhenListenerClosed(t *testing.T) {
	db, err := taukv.Open(t.TempDir(), &taukv.Options{Sync: taukv.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(db, Config{})
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	time.Sleep(50 * time.Millisecond)
	ln.Close()
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Serve = %v, want net.ErrClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after the listener was closed")
	}
}

func TestInvalidSetInPipelineFailsAlone(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	var buf []byte
	buf = resp.AppendCommand(buf, "SET", "a", "1")
	buf = resp.AppendCommand(buf, "SET", strings.Repeat("k", taukv.MaxKeySize+1), "x")
	buf = resp.AppendCommand(buf, "SET", "b", "2")
	buf = resp.AppendCommand(buf, "GET", "a")
	buf = resp.AppendCommand(buf, "GET", "b")
	if _, err := c.conn.Write(buf); err != nil {
		t.Fatal(err)
	}
	var got []string
	for range 5 {
		got = append(got, c.read().String())
	}
	if got[0] != "OK" || !strings.HasPrefix(got[1], "ERR(") || got[2] != "OK" || got[3] != `"1"` || got[4] != `"2"` {
		t.Fatalf("replies = %q", got)
	}
}

func TestInvalidFirstSetInPipelineFailsAlone(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	var buf []byte
	buf = resp.AppendCommand(buf, "SET", "k", strings.Repeat("v", taukv.MaxValueSize+1))
	buf = resp.AppendCommand(buf, "SET", "b", "2")
	buf = resp.AppendCommand(buf, "GET", "b")
	if _, err := c.conn.Write(buf); err != nil {
		t.Fatal(err)
	}
	if got := c.read().String(); !strings.HasPrefix(got, "ERR(") {
		t.Fatalf("first reply = %s, want an error", got)
	}
	if a, b := c.read().String(), c.read().String(); a != "OK" || b != `"2"` {
		t.Fatalf("replies = %s, %s", a, b)
	}
}

// expectReply reads one reply within a short deadline.
func (c *client) expectReply(want string) {
	c.t.Helper()
	c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	defer c.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	if got := c.read().String(); got != want {
		c.t.Fatalf("reply = %s, want %s", got, want)
	}
}

func TestRepliesFlushedBeforeBlankLine(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	// A plain SET followed by nothing but a blank line: the reply must not
	// wait for the next command.
	if _, err := c.conn.Write([]byte("SET a b\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	c.expectReply("OK")
	if _, err := c.conn.Write([]byte("GET a\r\n*0\r\n")); err != nil {
		t.Fatal(err)
	}
	c.expectReply(`"b"`)
}

func TestRepliesFlushedBeforePartialCommand(t *testing.T) {
	ts := startServer(t, Config{})
	c := dial(t, ts.addr)
	if _, err := c.conn.Write([]byte("GET x\r\n*1\r\n$4\r\nPI")); err != nil {
		t.Fatal(err)
	}
	c.expectReply("(nil)")
	if _, err := c.conn.Write([]byte("NG\r\n")); err != nil {
		t.Fatal(err)
	}
	c.expectReply("PONG")
	// The same with a SET run ending in a partial command.
	if _, err := c.conn.Write([]byte("SET a 1\r\nSET b 2\r\n*3\r\n$3\r\nSE")); err != nil {
		t.Fatal(err)
	}
	c.expectReply("OK")
	c.expectReply("OK")
}
