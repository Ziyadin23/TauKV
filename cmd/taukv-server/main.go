// Command taukv-server serves a TauKV database over the Redis protocol
// (RESP2), so redis-cli, redis-benchmark and Redis client libraries can use
// it.
package main

import (
	"context"
	"crypto/tls"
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

func resolvePassword(flagVal string) string {
	if flagVal != "" {
		return flagVal
	}
	return os.Getenv("TAUKV_PASSWORD")
}

func loadTLSConfig(certFile, keyFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, errors.New("both -tls-cert and -tls-key must be set to enable TLS")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load TLS key pair: %w", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}, nil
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

		blockSize                = flag.Int("block-size", 4<<10, "target SSTable data block size in bytes")
		maxFrozenMemtables       = flag.Int("max-frozen-memtables", 2, "maximum full memtables queued for flush")
		l0CompactionTrigger      = flag.Int("l0-compaction-trigger", 4, "L0 file count that triggers compaction into L1")
		l0StopTrigger            = flag.Int("l0-stop-trigger", 12, "L0 file count at which writes stall")
		levelSizeBase            = flag.Int64("level-size-base", 10<<20, "target size budget of L1 in bytes")
		targetFileSize           = flag.Int64("target-file-size", 2<<20, "target SSTable size in bytes during compaction")
		maxConcurrentCompactions = flag.Int("max-concurrent-compactions", 1, "number of background compaction workers")
		expiryCheckInterval      = flag.Duration("expiry-check-interval", time.Second, "active expiry scan interval (negative disables active expiry)")

		password     = flag.String("password", "", "require AUTH password (falls back to TAUKV_PASSWORD env var)")
		tlsCert      = flag.String("tls-cert", "", "path to PEM-encoded TLS certificate file")
		tlsKey       = flag.String("tls-key", "", "path to PEM-encoded TLS private key file")
		idleTimeout  = flag.Duration("idle-timeout", 0, "close connections that send no command for this duration (0 disables)")
		readTimeout  = flag.Duration("read-timeout", 0, "maximum duration to read a command, from its first byte (0 disables)")
		writeTimeout = flag.Duration("write-timeout", 0, "maximum duration to flush replies to a client (0 disables)")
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
	tlsCfg, err := loadTLSConfig(*tlsCert, *tlsKey)
	if err != nil {
		return err
	}
	pass := resolvePassword(*password)

	db, err := taukv.Open(*dir, &taukv.Options{
		Sync:                     mode,
		SyncInterval:             *syncEvery,
		MemtableSize:             *memtable,
		BlockSize:                *blockSize,
		BlockCacheSize:           *cacheSize,
		BloomBitsPerKey:          *bloomBits,
		MaxFrozenMemtables:       *maxFrozenMemtables,
		L0CompactionTrigger:      *l0CompactionTrigger,
		L0StopTrigger:            *l0StopTrigger,
		LevelSizeBase:            *levelSizeBase,
		TargetFileSize:           *targetFileSize,
		MaxConcurrentCompactions: *maxConcurrentCompactions,
		ExpiryCheckInterval:      *expiryCheckInterval,
	})
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		db.Close()
		return err
	}
	srv := server.New(db, server.Config{
		MaxClients:   *maxClients,
		Version:      version,
		Password:     pass,
		TLSConfig:    tlsCfg,
		IdleTimeout:  *idleTimeout,
		ReadTimeout:  *readTimeout,
		WriteTimeout: *writeTimeout,
	})
	slog.Info("taukv-server ready",
		"version", version,
		"addr", ln.Addr().String(),
		"dir", *dir,
		"sync", mode,
		"auth", pass != "",
		"tls", tlsCfg != nil,
	)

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
