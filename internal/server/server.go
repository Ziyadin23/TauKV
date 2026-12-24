// Package server implements a Redis-compatible (RESP2) network server on top
// of a TauKV database.
package server

import (
	"context"
	"encoding/binary"
	"errors"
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
}

// Server serves RESP clients.
type Server struct {
	db      *taukv.DB
	cfg     Config
	started time.Time
	cursors cursorTable
	locks   *keyLocks

	mu       sync.Mutex
	ln       net.Listener
	conns    map[net.Conn]struct{}
	shutdown bool
	wg       sync.WaitGroup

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
		locks:   newKeyLocks(),
	}
}

// Serve accepts connections on ln until Shutdown is called, then returns
// ErrServerClosed.
func (s *Server) Serve(ln net.Listener) error {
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
	c.SetWriteDeadline(time.Now().Add(time.Second))
	c.Write([]byte("-ERR max number of clients reached\r\n"))
	c.Close()
}

// Shutdown stops accepting connections and lets every connection finish the
// commands it has already received, then closes it. If ctx expires first,
// the remaining connections are closed forcibly and ctx's error is returned.
func (s *Server) Shutdown(ctx context.Context) error {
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

func (s *Server) handle(c net.Conn) {
	defer func() {
		c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		s.wg.Done()
	}()
	r := resp.NewReader(c)
	w := resp.NewWriter(c)
	var pending [][]byte // a command read ahead while batching SETs
	for {
		args := pending
		pending = nil
		if args == nil {
			var err error
			if args, err = r.ReadCommand(); err != nil {
				s.connError(w, err)
				return
			}
		}
		s.totalCmds.Add(1)
		var quit bool
		if batchableSet(args) && r.CommandBuffered() {
			var err error
			pending, err = s.execSetRun(w, r, args)
			if err != nil {
				s.connError(w, err)
				return
			}
		} else {
			quit = s.exec(w, args)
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
	w.Flush()
}

func isPlainSet(args [][]byte) bool {
	return len(args) == 3 && len(args[0]) == 3 && strings.EqualFold(string(args[0]), "set")
}

// batchableSet reports whether args is a plain SET the engine will accept.
// Invalid ones are run alone so that only they get an error.
func batchableSet(args [][]byte) bool {
	return isPlainSet(args) && len(args[1]) <= taukv.MaxKeySize && len(args[2]) <= taukv.MaxValueSize
}

// maxSetOverhead bounds the encoded size of an operation beyond its key and
// value: one kind byte and two uvarint lengths.
const maxSetOverhead = 1 + 2*binary.MaxVarintLen64

// Limits for combining pipelined SETs into one batch.
const (
	maxSetRun      = 1000
	maxSetRunBytes = 1 << 20
)

// execSetRun commits a run of consecutive plain SET commands that are
// already buffered (pipelined) as one atomic batch: one WAL record and, with
// -sync=always, one fsync for the whole run, like Redis's fsync per event
// loop iteration. Every SET in the run is answered with OK after the batch
// commits. The first command that is not a plain SET is returned so the
// caller runs it next, which keeps the order of effects and replies. A SET
// the engine would reject ends the run too, so it fails alone.
func (s *Server) execSetRun(w *resp.Writer, r *resp.Reader, first [][]byte) (next [][]byte, readErr error) {
	var b taukv.Batch
	var stripes stripeSet
	b.Put(first[1], first[2])
	s.locks.add(&stripes, first[1])
	n, size := 1, len(first[1])+len(first[2])
	for r.CommandBuffered() && n < maxSetRun && size < maxSetRunBytes {
		args, err := r.ReadCommand()
		if err != nil {
			readErr = err
			break
		}
		if !batchableSet(args) {
			next = args
			break
		}
		opSize := len(args[1]) + len(args[2])
		if size+opSize+maxSetOverhead*(n+1) > taukv.MaxBatchSize {
			next = args
			break
		}
		s.totalCmds.Add(1)
		b.Put(args[1], args[2])
		s.locks.add(&stripes, args[1])
		n++
		size += opSize
	}
	s.locks.rlock(&stripes)
	err := s.db.Write(&b)
	s.locks.runlock(&stripes)
	for i := 0; i < n; i++ {
		if err != nil {
			dbError(w, err)
		} else {
			w.SimpleString("OK")
		}
	}
	return next, readErr
}
