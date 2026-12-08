// Package server implements a Redis-compatible (RESP2) network server on top
// of a TauKV database.
package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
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

	for {
		c, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closing := s.shutdown
			s.mu.Unlock()
			if closing {
				return ErrServerClosed
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				time.Sleep(5 * time.Millisecond)
				continue
			}
			return err
		}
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
	for {
		args, err := r.ReadCommand()
		if err != nil {
			var pe *resp.ProtocolError
			if errors.As(err, &pe) {
				w.Error("ERR " + pe.Error())
			}
			w.Flush()
			return
		}
		s.totalCmds.Add(1)
		quit := s.exec(w, args)
		// Pipelining: replies are flushed only once every command already
		// received has been executed.
		if quit || r.Buffered() == 0 {
			if err := w.Flush(); err != nil {
				return
			}
		}
		if quit {
			return
		}
	}
}
