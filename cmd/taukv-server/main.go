// Command taukv-server serves a TauKV database over the Redis protocol
// (RESP2), so redis-cli, redis-benchmark and Redis client libraries can use
// it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/server"
)

// version is set at build time with -ldflags "-X main.version=...". For
// binaries built with "go install module@version" it is taken from the
// module's build information instead.
var version = "dev"

func init() {
	if version != "dev" {
		return
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		version = bi.Main.Version
	}
}

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func parseSync(s string) (taukv.SyncMode, error) {
	switch s {
	case "always":
		return taukv.SyncAlways, nil
	case "batch":
		return taukv.SyncBatch, nil
	case "off":
		return taukv.SyncOff, nil
	}
	return 0, fmt.Errorf("invalid -sync %q (want always, batch or off)", s)
}

func run() error {
	var (
		addr        = flag.String("addr", "127.0.0.1:6380", "address to listen on")
		dir         = flag.String("dir", "taukv-data", "database directory")
		syncMode    = flag.String("sync", "batch", "WAL fsync policy: always, batch or off")
		syncEvery   = flag.Duration("sync-interval", 100*time.Millisecond, "fsync period for -sync=batch")
		maxClients  = flag.Int("maxclients", 10000, "maximum number of concurrent connections")
		memtable    = flag.Int64("memtable-size", 4<<20, "memtable size in bytes before it is flushed")
		cacheSize   = flag.Int64("cache-size", 64<<20, "block cache size in bytes")
		bloomBits   = flag.Int("bloom-bits", 10, "Bloom filter bits per key (negative disables filters)")
		showVersion = flag.Bool("version", false, "print the version and exit")
		shutdownMax = flag.Duration("shutdown-timeout", 10*time.Second, "how long to wait for clients on shutdown")
	)
	flag.Parse()
	if *showVersion {
		fmt.Println("taukv-server", version)
		return nil
	}
	mode, err := parseSync(*syncMode)
	if err != nil {
		return err
	}

	db, err := taukv.Open(*dir, &taukv.Options{
		Sync:            mode,
		SyncInterval:    *syncEvery,
		MemtableSize:    *memtable,
		BlockCacheSize:  *cacheSize,
		BloomBitsPerKey: *bloomBits,
	})
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		db.Close()
		return err
	}
	srv := server.New(db, server.Config{MaxClients: *maxClients, Version: version})
	slog.Info("taukv-server ready", "version", version, "addr", ln.Addr().String(), "dir", *dir, "sync", mode)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case err := <-serveErr:
		db.Close()
		return err
	case <-ctx.Done():
	}
	stop()
	slog.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), *shutdownMax)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		slog.Warn("forced shutdown", "err", err)
	}
	if err := <-serveErr; err != nil && !errors.Is(err, server.ErrServerClosed) {
		slog.Warn("serve", "err", err)
	}
	if err := db.Close(); err != nil {
		return fmt.Errorf("close database: %w", err)
	}
	slog.Info("bye")
	return nil
}
