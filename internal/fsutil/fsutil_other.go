//go:build !unix

package fsutil

import "os"

// SyncDir is a no-op on platforms that cannot fsync directories.
func SyncDir(dir string) error { return nil }

// Lock opens path without locking it: file locking is only implemented on
// Unix systems.
func Lock(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
}
