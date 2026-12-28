// Package fsutil contains small file system helpers used by TauKV.
package fsutil

import (
	"errors"
	"os"
	"path/filepath"
)

// ErrUnchanged is matched by the errors of WriteFileAtomic after which path is
// certain to be as it was. After any other error it may have been replaced.
var ErrUnchanged = errors.New("file unchanged")

type unchangedError struct{ error }

func (e unchangedError) Unwrap() error        { return e.error }
func (e unchangedError) Is(target error) bool { return target == ErrUnchanged }

// WriteFileAtomic replaces the file at path with data so that a crash leaves
// either the old or the new contents: it writes and syncs a temporary file,
// renames it over path and syncs the directory.
func WriteFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := writeSynced(tmp, data); err != nil {
		return unchangedError{err}
	}
	if err := os.Rename(tmp, path); err != nil {
		return unchangedError{err}
	}
	return SyncDir(filepath.Dir(path))
}

func writeSynced(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
