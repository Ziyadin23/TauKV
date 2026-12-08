//go:build unix

package fsutil

import (
	"fmt"
	"os"
	"syscall"
)

// SyncDir fsyncs a directory so that file creations, renames and deletions in
// it are durable.
func SyncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// Lock takes an exclusive advisory lock on path, creating it if needed. The
// lock is released when the returned file is closed or the process exits.
func Lock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock %s: %w (is another process using the database?)", path, err)
	}
	return f, nil
}
