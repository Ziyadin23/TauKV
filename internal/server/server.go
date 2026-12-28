// Package server implements a Redis-compatible (RESP2) network server on top
// of a TauKV database.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

// ErrServerClosed is returned by Serve after Shutdown.
var ErrServerClosed = errors.New("server: closed")

// Config configures a Server.
type Config struct {
	// MaxClients limits concurrent connections. Default 10000.
	MaxClients int
	// Version is reported by INFO.
	Version string
	// Logger receives connection-level errors. Default slog.Default().
	Logger *slog.Logger
	// Password, when non-empty, requires clients to authenticate with AUTH
	// before executing commands other than AUTH and QUIT.
	Password string
	// TLSConfig, when non-nil, wraps the listener passed to Serve with TLS.
	// MinVersion defaults to tls.VersionTLS12 if unset.
	TLSConfig *tls.Config
	// IdleTimeout is the maximum time to wait for the first byte of the next
	// command. Zero disables the timeout.
	IdleTimeout time.Duration
	// ReadTimeout is the maximum time to read a command, from its first byte.
	// Zero disables the timeout.
	ReadTimeout time.Duration
	// WriteTimeout is the maximum time to flush replies to a client. Zero
	// disables the timeout.
	WriteTimeout time.Duration
}

// Server serves RESP clients.
type Server struct {
	db      *taukv.DB
	cfg     Config
	started time.Time
	cursors cursorTable
	// passwordSum is the SHA-256 digest of cfg.Password.
	passwordSum [sha256.Size]byte

	mu           sync.Mutex
	ln           net.Listener
	conns        map[net.Conn]struct{}
	shutdown     bool
	shuttingDown atomic.Bool
	wg           sync.WaitGroup

	totalConns atomic.Int64
	totalCmds  atomic.Int64
	rejected   atomic.Int64
}

// New returns a server for db.
func New(db *taukv.DB, cfg Config) *Server {
	if cfg.MaxClients <= 0 {
		cfg.MaxClients = 10000
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Version == "" {
		cfg.Version = "dev"
	}
	return &Server{
		db:      db,
		cfg:     cfg,
		started: time.Now(),
		conns:   make(map[net.Conn]struct{}),
		cursors: cursorTable{max: 10000},

		passwordSum: sha256.Sum256([]byte(cfg.Password)),
	}
}

// Serve accepts connections on ln until Shutdown is called, then returns
// ErrServerClosed.
func (s *Server) Serve(ln net.Listener) error {
	if s.cfg.TLSConfig != nil {
		tlsCfg := s.cfg.TLSConfig.Clone()
		if tlsCfg.MinVersion == 0 {
			tlsCfg.MinVersion = tls.VersionTLS12
		}
		ln = tls.NewListener(ln, tlsCfg)
	}
	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		ln.Close()
		return ErrServerClosed
	}
	s.ln = ln
	s.mu.Unlock()

	var delay time.Duration // backoff after a failed accept
	for {
		c, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closing := s.shutdown
			s.mu.Unlock()
			if closing {
				return ErrServerClosed
			}
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			// Errors such as EMFILE and ECONNABORTED are usually transient:
			// back off and keep serving, like net/http.
			if delay == 0 {
				delay = 5 * time.Millisecond
			} else if delay *= 2; delay > time.Second {
				delay = time.Second
			}
			s.cfg.Logger.Warn("accept failed", "err", err, "retry_in", delay)
			time.Sleep(delay)
			continue
		}
		delay = 0
		s.mu.Lock()
		switch {
		case s.shutdown:
			s.mu.Unlock()
			c.Close()
			continue
		case len(s.conns) >= s.cfg.MaxClients:
			s.mu.Unlock()
			s.rejected.Add(1)
			go reject(c)
			continue
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		s.totalConns.Add(1)
		go s.handle(c)
	}
}

func reject(c net.Conn) {
	// The deadline must cover reads too: under TLS, Write first waits for the
	// client's handshake.
	c.SetDeadline(time.Now().Add(time.Second))
	c.Write([]byte("-ERR max number of clients reached\r\n"))
	c.Close()
}

// Shutdown stops accepting connections and lets every connection finish the
// commands it has already received, then closes it. If ctx expires first,
// the remaining connections are closed forcibly and ctx's error is returned.
func (s *Server) Shutdown(ctx context.Context) error {
	s.shuttingDown.Store(true)
	s.mu.Lock()
	s.shutdown = true
	ln := s.ln
	for c := range s.conns {
		// Wake connections blocked waiting for input; buffered commands are
		// still executed before the handler sees the deadline.
		c.SetReadDeadline(time.Now())
	}
	s.mu.Unlock()
	if ln != nil {
		ln.Close()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		for c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
		<-done
		return ctx.Err()
	}
}

// connectedClients returns the number of open connections.
func (s *Server) connectedClients() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// setReadDeadline updates c's read deadline unless the server is shutting down,
// in which case Shutdown's immediate deadline is preserved.
func (s *Server) setReadDeadline(c net.Conn, d time.Time) {
	if s.shuttingDown.Load() {
		return
	}
	c.SetReadDeadline(d)
	if s.shuttingDown.Load() {
		c.SetReadDeadline(time.Now())
	}
}

// timeoutReader applies IdleTimeout and ReadTimeout to the reads of a
// connection: the idle deadline holds until the first bytes of a command
// arrive and the read deadline from then on.
type timeoutReader struct {
	c       net.Conn
	srv     *Server
	waiting bool // for the first bytes of a command
	armed   bool // a deadline is set
}

func (t *timeoutReader) Read(p []byte) (int, error) {
	n, err := t.c.Read(p)
	if n > 0 && t.waiting {
		t.waiting = false
		t.arm(t.srv.cfg.ReadTimeout)
	}
	return n, err
}

// begin starts the clock for the next command; partial says that some of it
// has already been read.
func (t *timeoutReader) begin(partial bool) {
	t.waiting = !partial
	if partial {
		t.arm(t.srv.cfg.ReadTimeout)
	} else {
		t.arm(t.srv.cfg.IdleTimeout)
	}
}

// end stops the clock once a command has been read.
func (t *timeoutReader) end() {
	t.waiting = false
	t.arm(0)
}

// arm sets the read deadline d from now, or removes it if d is zero.
func (t *timeoutReader) arm(d time.Duration) {
	switch {
	case d > 0:
		t.srv.setReadDeadline(t.c, time.Now().Add(d))
	case t.armed:
		t.srv.setReadDeadline(t.c, time.Time{})
	}
	t.armed = d > 0
}

// deadlineWriter applies WriteTimeout to every underlying write to c, so that
// both explicit flushes and mid-reply buffer overflows are bounded. It removes
// the deadline afterwards: under TLS, reading can write too (to answer a key
// update), and an old deadline would fail that write and break the connection.
type deadlineWriter struct {
	c       net.Conn
	timeout time.Duration
}

func (dw deadlineWriter) Write(p []byte) (int, error) {
	dw.c.SetWriteDeadline(time.Now().Add(dw.timeout))
	n, err := dw.c.Write(p)
	if err == nil {
		dw.c.SetWriteDeadline(time.Time{})
	}
	return n, err
}

func (s *Server) handle(c net.Conn) {
	defer func() {
		c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		s.wg.Done()
	}()
	tr := &timeoutReader{c: c, srv: s}
	r := resp.NewReader(tr)
	var rawWriter io.Writer = c
	if s.cfg.WriteTimeout > 0 {
		rawWriter = deadlineWriter{c: c, timeout: s.cfg.WriteTimeout}
	}
	w := resp.NewWriter(rawWriter)
	authed := s.cfg.Password == ""
	if !authed {
		r.SetLimits(unauthMaxArgs, unauthMaxBulk)
	}
	var pending [][]byte // a command read ahead while batching SETs
	for {
		args := pending
		pending = nil
		if args == nil {
			if !r.CommandBuffered() {
				tr.begin(r.Buffered() > 0)
			}
			var err error
			args, err = r.ReadCommand()
			if err != nil {
				s.connError(w, err)
				return
			}
			tr.end()
		}
		s.totalCmds.Add(1)
		var quit bool
		batched := false
		if authed && r.CommandBuffered() {
			if key, val, expire, ok := parseBatchableSet(args); ok {
				batched = true
				var err error
				pending, err = s.execSetRun(w, r, key, val, expire)
				if err != nil {
					s.connError(w, err)
					return
				}
			}
		}
		if !batched {
			wasAuthed := authed
			quit = s.exec(w, args, &authed)
			if authed && !wasAuthed {
				r.SetLimits(resp.MaxArgs, resp.MaxBulkLen)
			}
		}
		// Pipelining: replies are flushed only once every command already
		// received has been executed.
		if quit || (pending == nil && !r.CommandBuffered()) {
			if err := w.Flush(); err != nil {
				return
			}
		}
		if quit {
			return
		}
	}
}

// connError answers a protocol error and flushes pending replies before the
// connection is closed.
func (s *Server) connError(w *resp.Writer, err error) {
	var pe *resp.ProtocolError
	if errors.As(err, &pe) {
		w.Error("ERR " + pe.Error())
	}
	if w.Buffered() > 0 {
		w.Flush()
	}
}

// parseBatchableSet reports whether args is an unconditional write command
// that always replies OK (plain SET, SET with only EX/PX/EXAT/PXAT, SETEX, or
// PSETEX) and that the engine will accept. Invalid commands and conditional or
// reading SET forms (NX, XX, GET, KEEPTTL) return ok = false so they run alone
// via s.exec in exact command order.
func parseBatchableSet(args [][]byte) (key, val []byte, expire time.Time, ok bool) {
	if len(args) < 3 {
		return nil, nil, time.Time{}, false
	}
	switch len(args[0]) {
	case 3:
		if !strings.EqualFold(string(args[0]), "set") {
			return nil, nil, time.Time{}, false
		}
		key, val = args[1], args[2]
		if len(args) > 3 {
			o, err := parseSetOptions(args[3:])
			if err != nil || !o.blind() {
				return nil, nil, time.Time{}, false
			}
			expire = o.expire
		}
	case 5:
		if len(args) != 4 || !strings.EqualFold(string(args[0]), "setex") {
			return nil, nil, time.Time{}, false
		}
		var err error
		expire, err = expiryTime("setex", "ex", args[2])
		if err != nil {
			return nil, nil, time.Time{}, false
		}
		key, val = args[1], args[3]
	case 6:
		if len(args) != 4 || !strings.EqualFold(string(args[0]), "psetex") {
			return nil, nil, time.Time{}, false
		}
		var err error
		expire, err = expiryTime("psetex", "px", args[2])
		if err != nil {
			return nil, nil, time.Time{}, false
		}
		key, val = args[1], args[3]
	default:
		return nil, nil, time.Time{}, false
	}
	if len(key) > taukv.MaxKeySize || len(val) > taukv.MaxValueSize {
		return nil, nil, time.Time{}, false
	}
	return key, val, expire, true
}

// maxSetOverhead bounds the encoded size of an operation beyond its key and
// value: one kind byte, two uvarint lengths, and an 8-byte expiry timestamp.
const (
	batchHeaderLen = 12
	maxSetOverhead = 1 + 2*binary.MaxVarintLen64 + 8
)

// Limits for combining pipelined SETs into one batch.
const (
	maxSetRun      = 1000
	maxSetRunBytes = 1 << 20
)

// execSetRun commits a run of consecutive unconditional SET, SETEX, and PSETEX
// commands that are already buffered (pipelined) as one atomic batch: one WAL
// record and, with -sync=always, one fsync for the whole run, like Redis's
// fsync per event loop iteration. Every command in the run is answered with OK
// after the batch commits. The first command that is not batchable is returned
// so the caller runs it next, which keeps the order of effects and replies. An
// invalid command or one the engine would reject ends the run too, so it fails
// alone.
func (s *Server) execSetRun(w *resp.Writer, r *resp.Reader, key, val []byte, expire time.Time) (next [][]byte, readErr error) {
	var b taukv.Batch
	b.PutWithExpiry(key, val, expire)
	n, size := 1, len(key)+len(val)
	for r.CommandBuffered() && n < maxSetRun && size < maxSetRunBytes {
		args, err := r.ReadCommand()
		if err != nil {
			readErr = err
			break
		}
		k, v, exp, ok := parseBatchableSet(args)
		if !ok {
			next = args
			break
		}
		opSize := len(k) + len(v)
		if batchHeaderLen+size+opSize+maxSetOverhead*(n+1) > taukv.MaxBatchSize {
			next = args
			break
		}
		s.totalCmds.Add(1)
		b.PutWithExpiry(k, v, exp)
		n++
		size += opSize
	}
	err := s.db.Write(&b)
	for i := 0; i < n; i++ {
		if err != nil {
			dbError(w, err)
		} else {
			w.SimpleString("OK")
		}
	}
	return next, readErr
}
