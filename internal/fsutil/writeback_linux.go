//go:build linux && (amd64 || arm64)

package fsutil

import (
	"os"
	"syscall"
)

const syncFileRangeWrite = 2 // SYNC_FILE_RANGE_WRITE

// StartWriteback asks the kernel to begin writing the dirty pages of
// f[off, off+n) to disk without waiting for it. It is only a hint: errors are
// ignored, and durability still requires Sync.
func StartWriteback(f *os.File, off, n int64) {
	syscall.Syscall6(syscall.SYS_SYNC_FILE_RANGE, f.Fd(), uintptr(off), uintptr(n), syncFileRangeWrite, 0, 0)
}
