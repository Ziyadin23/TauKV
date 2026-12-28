package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Ziyadin23/TauKV/internal/resp"
)

// TestTimeoutsAreIndependent checks that each of IdleTimeout and ReadTimeout
// covers its own phase only when the other is disabled.
func TestTimeoutsAreIndependent(t *testing.T) {
	const timeout, pause = 100 * time.Millisecond, 400 * time.Millisecond
	t.Run("ReadTimeoutAllowsIdle", func(t *testing.T) {
		t.Parallel()
		c := dial(t, startServer(t, Config{ReadTimeout: timeout}).addr)
		for range 2 {
			time.Sleep(pause)
			if got := c.do("PING"); got != "PONG" {
				t.Fatalf("PING after a pause = %s", got)
			}
		}
	})
	t.Run("IdleTimeoutAllowsSlowCommand", func(t *testing.T) {
		t.Parallel()
		c := dial(t, startServer(t, Config{IdleTimeout: timeout}).addr)
		for range 2 {
			for _, part := range []string{"*2\r\n$4\r\nPI", "NG\r\n$2\r\n", "hi\r\n"} {
				if _, err := io.WriteString(c.conn, part); err != nil {
					t.Fatal(err)
				}
				time.Sleep(pause / 2)
			}
			// The reply came during the last pause, and the idle timeout has
			// closed the connection since.
			if got := c.read().String(); got != `"hi"` {
				t.Fatalf("slow command = %s", got)
			}
			if _, err := c.r.ReadReply(); err == nil {
				t.Fatal("idle connection still open after the command")
			}
			c = dial(t, startServer(t, Config{IdleTimeout: timeout}).addr)
		}
	})
	t.Run("ReadTimeoutStartsWithCommand", func(t *testing.T) {
		t.Parallel()
		c := dial(t, startServer(t, Config{ReadTimeout: timeout}).addr)
		time.Sleep(pause)
		io.WriteString(c.conn, "*1\r\n$4\r\nPI")
		start := time.Now()
		if rep, err := c.r.ReadReply(); err == nil {
			t.Fatalf("stalled command answered with %s", rep)
		}
		if d := time.Since(start); d < timeout/2 || d > 10*timeout {
			t.Fatalf("stalled command cut off after %v, want about %v", d, timeout)
		}
	})
	t.Run("PartialPipelinedCommand", func(t *testing.T) {
		t.Parallel()
		c := dial(t, startServer(t, Config{IdleTimeout: time.Minute, ReadTimeout: timeout}).addr)
		io.WriteString(c.conn, "PING\r\n*1\r\n$4\r\nPI")
		if got := c.read().String(); got != "PONG" {
			t.Fatalf("PING = %s", got)
		}
		start := time.Now()
		if rep, err := c.r.ReadReply(); err == nil {
			t.Fatalf("stalled command answered with %s", rep)
		}
		if d := time.Since(start); d > 10*timeout {
			t.Fatalf("stalled command cut off after %v", d)
		}
	})
}

// TestTLSRejectDoesNotWaitForHandshake opens connections over the limit that
// never send anything.
func TestTLSRejectDoesNotWaitForHandshake(t *testing.T) {
	t.Parallel()
	cert, pool := selfSignedTLS(t)
	ts := startServer(t, Config{MaxClients: 1, TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}}})
	clientCfg := &tls.Config{RootCAs: pool, ServerName: "127.0.0.1"}
	first, err := tls.Dial("tcp", ts.addr, clientCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	var silent []net.Conn
	for range 5 {
		c, err := net.Dial("tcp", ts.addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		silent = append(silent, c)
	}
	for i, c := range silent {
		c.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.Copy(io.Discard, c); err != nil {
			t.Fatalf("silent connection %d over the limit is not closed: %v", i, err)
		}
	}
	// A client that does shake hands is told why.
	c, err := tls.Dial("tcp", ts.addr, clientCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if got, _ := io.ReadAll(c); string(got) != "-ERR max number of clients reached\r\n" {
		t.Fatalf("rejected client read %q", got)
	}
}

// TestUnauthenticatedLimits checks that large commands are refused before
// AUTH, without waiting for their contents, and accepted afterwards.
func TestUnauthenticatedLimits(t *testing.T) {
	ts := startServer(t, Config{Password: "secret"})
	for _, tc := range []struct{ name, input, want string }{
		{"argument", "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$400000000\r\n", "ERR(ERR Protocol error: invalid bulk length)"},
		{"count", "*11\r\n", "ERR(ERR Protocol error: invalid multibulk length)"},
	} {
		c := dial(t, ts.addr)
		io.WriteString(c.conn, tc.input)
		if got := c.read().String(); got != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.want)
		}
		if _, err := c.r.ReadReply(); err == nil {
			t.Errorf("%s: connection still open", tc.name)
		}
	}

	// The limits end with AUTH, also for commands in the same pipeline.
	c := dial(t, ts.addr)
	big := strings.Repeat("x", 100_000)
	mset := []string{"MSET"}
	for i := range 20 {
		mset = append(mset, fmt.Sprintf("k%d", i), "v")
	}
	pipe := resp.AppendCommand(nil, "AUTH", "nope")
	pipe = resp.AppendCommand(pipe, "AUTH", "secret")
	pipe = resp.AppendCommand(pipe, mset...)
	pipe = resp.AppendCommand(pipe, "SET", "big", big)
	pipe = resp.AppendCommand(pipe, "STRLEN", "big")
	if _, err := c.conn.Write(pipe); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"ERR(" + errWrongPass + ")", "OK", "OK", "OK", "100000"} {
		if got := c.read().String(); got != want {
			t.Fatalf("reply %d = %s, want %s", i, got, want)
		}
	}
}

// deadlineConn records the write deadline in force.
type deadlineConn struct {
	net.Conn
	out      bytes.Buffer
	deadline time.Time
	during   []time.Time // the deadline at each Write
}

func (c *deadlineConn) SetWriteDeadline(t time.Time) error { c.deadline = t; return nil }
func (c *deadlineConn) Write(p []byte) (int, error) {
	c.during = append(c.during, c.deadline)
	return c.out.Write(p)
}

// TestWriteDeadlineIsRemoved checks that a write deadline covers only the write
// it was set for. TLS connections also write while the server reads.
func TestWriteDeadlineIsRemoved(t *testing.T) {
	c := &deadlineConn{}
	w := deadlineWriter{c: c, timeout: time.Minute}
	for range 2 {
		if _, err := w.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		if !c.deadline.IsZero() {
			t.Fatal("write deadline left in place")
		}
	}
	for _, d := range c.during {
		if left := time.Until(d); left < 50*time.Second || left > time.Minute {
			t.Fatalf("written with a deadline %v away", left)
		}
	}
}

// TestShutdownWithTimeouts checks that Shutdown wakes connections in every
// phase when timeouts are set.
func TestShutdownWithTimeouts(t *testing.T) {
	ts := startServer(t, Config{IdleTimeout: time.Minute, ReadTimeout: time.Minute, WriteTimeout: time.Minute})
	idle, partial := dial(t, ts.addr), dial(t, ts.addr)
	idle.do("PING")
	partial.do("PING")
	io.WriteString(partial.conn, "*1\r\n$4\r\nPI")
	time.Sleep(20 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ts.srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}
