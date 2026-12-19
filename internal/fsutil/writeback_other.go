//go:build !(linux && (amd64 || arm64))

package fsutil

import "os"

// StartWriteback is a no-op on platforms without sync_file_range.
func StartWriteback(f *os.File, off, n int64) {}
