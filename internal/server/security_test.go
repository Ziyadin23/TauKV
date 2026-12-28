package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

func TestAuth(t *testing.T) {
	t.Run("Required", func(t *testing.T) {
		ts := startServer(t, Config{Password: "secret"})
		c := dial(t, ts.addr)

		wantNoAuth := "ERR(NOAUTH Authentication required.)"
		for _, args := range [][]string{
			{"PING"},
			{"GET", "k"},
			{"SET", "k", "v"},
			{"SETEX", "k", "60", "v"},
		} {
			if got := c.do(args...); got != wantNoAuth {
				t.Fatalf("unauthenticated %v = %s, want %s", args, got, wantNoAuth)
			}
		}

		// As in Redis, these errors come first. Clients that open with HELLO
		// need the first one to fall back to AUTH.
		for _, tc := range []struct {
			args []string
			want string
		}{
			{[]string{"HELLO", "3", "AUTH", "default", "secret"}, "ERR(ERR unknown command 'HELLO', with args beginning with: '3' 'AUTH' 'default' 'secret' )"},
			{[]string{"GET"}, "ERR(ERR wrong number of arguments for 'get' command)"},
		} {
			if got := c.do(tc.args...); got != tc.want {
				t.Fatalf("unauthenticated %v = %s, want %s", tc.args, got, tc.want)
			}
		}

		// Pipelined SET/SETEX/PSETEX must NOT hit execSetRun or mutate DB.
		var pipe []byte
		pipe = resp.AppendCommand(pipe, "SET", "p1", "v1")
		pipe = resp.AppendCommand(pipe, "SET", "p2", "v2")
		pipe = resp.AppendCommand(pipe, "SETEX", "p3", "60", "v3")
		pipe = resp.AppendCommand(pipe, "PSETEX", "p4", "60000", "v4")
		if _, err := c.conn.Write(pipe); err != nil {
			t.Fatal(err)
		}
		for i := range 4 {
			if got := c.read().String(); got != wantNoAuth {
				t.Fatalf("pipelined unauthenticated reply %d = %s, want %s", i, got, wantNoAuth)
			}
		}
		for _, k := range []string{"k", "p1", "p2", "p3", "p4"} {
			if _, err := ts.db.Get([]byte(k)); !errors.Is(err, taukv.ErrNotFound) {
				t.Fatalf("key %q mutated before AUTH: err=%v", k, err)
			}
		}

		// Wrong credentials and bad arity.
		wantWrongPass := "ERR(WRONGPASS invalid username-password pair or user is disabled.)"
		for _, args := range [][]string{
			{"AUTH", "wrong"},
			{"AUTH", "wronguser", "secret"},
			{"AUTH", "default", "wrong"},
			{"AUTH", "DEFAULT", "secret"},
			{"AUTH", ""},
			{"AUTH", "secret2"},
		} {
			if got := c.do(args...); got != wantWrongPass {
				t.Fatalf("%v = %s, want %s", args, got, wantWrongPass)
			}
		}
		wantArity := "ERR(ERR wrong number of arguments for 'auth' command)"
		for _, args := range [][]string{
			{"AUTH"},
			{"AUTH", "default", "secret", "extra"},
		} {
			if got := c.do(args...); got != wantArity {
				t.Fatalf("%v = %s, want %s", args, got, wantArity)
			}
		}
		// Still unauthenticated after failed AUTH attempts.
		if got := c.do("PING"); got != wantNoAuth {
			t.Fatalf("PING after failed AUTH = %s, want %s", got, wantNoAuth)
		}

		// QUIT works before authentication.
		qc := dial(t, ts.addr)
		if got := qc.do("QUIT"); got != "OK" {
			t.Fatalf("unauthenticated QUIT = %s, want OK", got)
		}
		if _, err := qc.r.ReadReply(); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF after QUIT, got %v", err)
		}

		// Single-argument AUTH succeeds, then normal and pipelined commands work.
		if got := c.do("AUTH", "secret"); got != "OK" {
			t.Fatalf("AUTH secret = %s, want OK", got)
		}
		if got := c.do("PING"); got != "PONG" {
			t.Fatalf("PING after AUTH = %s, want PONG", got)
		}
		if _, err := c.conn.Write(pipe); err != nil {
			t.Fatal(err)
		}
		for i := range 4 {
			if got := c.read().String(); got != "OK" {
				t.Fatalf("pipelined authed reply %d = %s, want OK", i, got)
			}
		}
		if got := c.do("GET", "p1"); got != `"v1"` {
			t.Fatalf("GET p1 = %s, want \"v1\"", got)
		}
		if got := c.do("GET", "p4"); got != `"v4"` {
			t.Fatalf("GET p4 = %s, want \"v4\"", got)
		}

		// Two-argument AUTH with "default" username also succeeds.
		c2 := dial(t, ts.addr)
		if got := c2.do("AUTH", "default", "secret"); got != "OK" {
			t.Fatalf("AUTH default secret = %s, want OK", got)
		}
		if got := c2.do("SET", "from_c2", "ok"); got != "OK" {
			t.Fatalf("SET from_c2 = %s, want OK", got)
		}
		if got := c2.do("GET", "from_c2"); got != `"ok"` {
			t.Fatalf("GET from_c2 = %s, want \"ok\"", got)
		}

		// Pipelined SET before AUTH fails, then AUTH + SET in same pipeline succeed.
		c3 := dial(t, ts.addr)
		var mixed []byte
		mixed = resp.AppendCommand(mixed, "SET", "before_auth", "no")
		mixed = resp.AppendCommand(mixed, "AUTH", "secret")
		mixed = resp.AppendCommand(mixed, "SET", "after_auth1", "yes1")
		mixed = resp.AppendCommand(mixed, "SET", "after_auth2", "yes2")
		if _, err := c3.conn.Write(mixed); err != nil {
			t.Fatal(err)
		}
		if got := c3.read().String(); got != wantNoAuth {
			t.Fatalf("mixed[0] = %s, want %s", got, wantNoAuth)
		}
		for i := 1; i < 4; i++ {
			if got := c3.read().String(); got != "OK" {
				t.Fatalf("mixed[%d] = %s, want OK", i, got)
			}
		}
		if _, err := ts.db.Get([]byte("before_auth")); !errors.Is(err, taukv.ErrNotFound) {
			t.Fatalf("before_auth should not exist, err=%v", err)
		}
		if got := c3.do("GET", "after_auth2"); got != `"yes2"` {
			t.Fatalf("GET after_auth2 = %s, want \"yes2\"", got)
		}
	})

	t.Run("NoPasswordConfigured", func(t *testing.T) {
		ts := startServer(t, Config{})
		c := dial(t, ts.addr)
		wantNoPass := "ERR(ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?)"
		if got := c.do("AUTH", "anything"); got != wantNoPass {
			t.Fatalf("AUTH anything = %s, want %s", got, wantNoPass)
		}
		if got := c.do("AUTH", "default", "anything"); got != wantNoPass {
			t.Fatalf("AUTH default anything = %s, want %s", got, wantNoPass)
		}
		if got := c.do("AUTH"); got != "ERR(ERR wrong number of arguments for 'auth' command)" {
			t.Fatalf("AUTH (0 args) = %s", got)
		}
		if got := c.do("PING"); got != "PONG" {
			t.Fatalf("PING = %s, want PONG", got)
		}
	})
}

func selfSignedTLS(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        leaf,
	}, pool
}

func TestTLS(t *testing.T) {
	cert, pool := selfSignedTLS(t)
	// Leave MinVersion unset to verify Serve defaults it to TLS 1.2.
	ts := startServer(t, Config{
		Password:  "tls-secret",
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}},
	})

	// Plain TCP client must fail cleanly without disrupting the server.
	plain, err := net.DialTimeout("tcp", ts.addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	plain.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = plain.Write(resp.AppendCommand(nil, "PING"))
	buf := make([]byte, 64)
	n, err := plain.Read(buf)
	plain.Close()
	if err == nil && strings.Contains(string(buf[:n]), "PONG") {
		t.Fatalf("plain TCP client unexpectedly received PONG over TLS listener")
	}

	// TLS client succeeds and negotiates >= TLS 1.2.
	conn, err := tls.Dial("tcp", ts.addr, &tls.Config{
		RootCAs:    pool,
		ServerName: "127.0.0.1",
	})
	if err != nil {
		t.Fatalf("tls.Dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	if v := conn.ConnectionState().Version; v < tls.VersionTLS12 {
		t.Fatalf("negotiated TLS version %x < TLS 1.2", v)
	}

	c := &client{t: t, conn: conn, r: resp.NewReader(conn)}
	if got := c.do("PING"); got != "ERR(NOAUTH Authentication required.)" {
		t.Fatalf("unauthenticated TLS PING = %s", got)
	}
	if got := c.do("AUTH", "tls-secret"); got != "OK" {
		t.Fatalf("TLS AUTH = %s, want OK", got)
	}
	if got := c.do("SET", "tlskey", "tlsval"); got != "OK" {
		t.Fatalf("TLS SET = %s, want OK", got)
	}
	if got := c.do("GET", "tlskey"); got != `"tlsval"` {
		t.Fatalf("TLS GET = %s, want \"tlsval\"", got)
	}

	// Graceful shutdown closes TLS connections cleanly.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ts.srv.Shutdown(ctx); err != nil {
		t.Fatalf("TLS Shutdown: %v", err)
	}
	if err := <-ts.done; !errors.Is(err, ErrServerClosed) {
		t.Fatalf("Serve returned %v, want ErrServerClosed", err)
	}
}

func TestClientTimeouts(t *testing.T) {
	t.Run("IdleTimeout", func(t *testing.T) {
		ts := startServer(t, Config{IdleTimeout: 80 * time.Millisecond})

		// Idle client is disconnected promptly.
		idle := dial(t, ts.addr)
		idle.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		start := time.Now()
		if rep, err := idle.r.ReadReply(); err == nil {
			t.Fatalf("expected idle connection to close, got reply %s", rep)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("idle connection took too long to close: %v", elapsed)
		}

		// Active client sending PING before IdleTimeout stays connected.
		active := dial(t, ts.addr)
		for i := range 6 {
			time.Sleep(30 * time.Millisecond)
			if got := active.do("PING"); got != "PONG" {
				t.Fatalf("active PING %d = %s, want PONG", i, got)
			}
		}
	})

	t.Run("IdleTimeoutShutdown", func(t *testing.T) {
		// Long IdleTimeout must not delay graceful Shutdown.
		ts := startServer(t, Config{IdleTimeout: 30 * time.Second})
		c := dial(t, ts.addr)
		if got := c.do("PING"); got != "PONG" {
			t.Fatalf("PING = %s", got)
		}
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := ts.srv.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown failed: %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("Shutdown blocked on IdleTimeout: %v", elapsed)
		}
	})

	t.Run("ReadTimeout", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			cfg  Config
		}{
			{"ReadOnly", Config{ReadTimeout: 80 * time.Millisecond}},
			{"WithLongerIdle", Config{IdleTimeout: 5 * time.Second, ReadTimeout: 80 * time.Millisecond}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ts := startServer(t, tc.cfg)
				c := dial(t, ts.addr)
				// Partial RESP command: array of 2 args, only first arg sent.
				if _, err := c.conn.Write([]byte("*2\r\n$3\r\nGET\r\n")); err != nil {
					t.Fatal(err)
				}
				c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				start := time.Now()
				rep, err := c.r.ReadReply()
				if err == nil {
					t.Fatalf("expected server to close stalled partial command quietly, got reply %s", rep)
				}
				if elapsed := time.Since(start); elapsed > time.Second {
					t.Fatalf("ReadTimeout took too long: %v", elapsed)
				}
			})
		}
	})

	t.Run("WriteTimeout", func(t *testing.T) {
		db, err := taukv.Open(t.TempDir(), &taukv.Options{Sync: taukv.SyncOff})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		const writeTimeout = 50 * time.Millisecond
		srv := New(db, Config{WriteTimeout: writeTimeout})
		ln := newChanListener()
		done := make(chan error, 1)
		go func() { done <- srv.Serve(ln) }()
		defer func() {
			srv.Shutdown(context.Background())
			<-done
		}()

		mc := newSlowWriteConn(resp.AppendCommand(nil, "PING"))
		ln.conns <- mc

		select {
		case <-mc.closed:
		case <-time.After(2 * time.Second):
			t.Fatal("server did not close connection after WriteTimeout")
		}
		wd := mc.lastWriteDeadline()
		if wd.IsZero() {
			t.Fatal("expected SetWriteDeadline to be called before Write")
		}
		if mc.writeStarted.IsZero() {
			t.Fatal("expected Write to be called")
		}
		delta := wd.Sub(mc.writeStarted)
		if delta < -20*time.Millisecond || delta > 500*time.Millisecond {
			t.Fatalf("unexpected write deadline delta: %v", delta)
		}
	})

	t.Run("InfoActiveExpiryStats", func(t *testing.T) {
		ts := startServer(t, Config{})
		c := dial(t, ts.addr)
		info := c.do("INFO")
		for _, want := range []string{"expiry_compactions:", "expired_keys_reclaimed:"} {
			if !strings.Contains(info, want) {
				t.Errorf("INFO missing %q in:\n%s", want, info)
			}
		}
	})
}

type chanListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newChanListener() *chanListener {
	return &chanListener{
		conns:  make(chan net.Conn, 1),
		closed: make(chan struct{}),
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *chanListener) Addr() net.Addr { return dummyAddr("chan") }

type dummyAddr string

func (a dummyAddr) Network() string { return string(a) }
func (a dummyAddr) String() string  { return string(a) }

// slowWriteConn delivers an initial request on Read and blocks Write until the
// configured write deadline expires, returning os.ErrDeadlineExceeded.
type slowWriteConn struct {
	mu            sync.Mutex
	input         []byte
	writeDeadline time.Time
	writeStarted  time.Time
	closed        chan struct{}
	closeOnce     sync.Once
}

func newSlowWriteConn(input []byte) *slowWriteConn {
	return &slowWriteConn{
		input:  append([]byte(nil), input...),
		closed: make(chan struct{}),
	}
}

func (c *slowWriteConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	if len(c.input) > 0 {
		n := copy(p, c.input)
		c.input = c.input[n:]
		c.mu.Unlock()
		return n, nil
	}
	c.mu.Unlock()
	<-c.closed
	return 0, io.EOF
}

func (c *slowWriteConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	c.writeStarted = time.Now()
	d := c.writeDeadline
	c.mu.Unlock()
	if d.IsZero() {
		<-c.closed
		return 0, net.ErrClosed
	}
	wait := time.Until(d)
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	return 0, os.ErrDeadlineExceeded
}

func (c *slowWriteConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func (c *slowWriteConn) LocalAddr() net.Addr               { return dummyAddr("local") }
func (c *slowWriteConn) RemoteAddr() net.Addr              { return dummyAddr("remote") }
func (c *slowWriteConn) SetDeadline(t time.Time) error     { return c.SetWriteDeadline(t) }
func (c *slowWriteConn) SetReadDeadline(t time.Time) error { return nil }
func (c *slowWriteConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	c.mu.Unlock()
	return nil
}

func (c *slowWriteConn) lastWriteDeadline() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeDeadline
}
