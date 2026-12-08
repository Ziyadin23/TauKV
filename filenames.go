package taukv

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
)

type fileType int

const (
	fileTypeUnknown fileType = iota
	fileTypeLog
	fileTypeTable
)

func logFileName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.log", num))
}

func tableFileName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", num))
}

const lockFileName = "LOCK"

// parseFileName returns the type and number of a log or table file name.
func parseFileName(name string) (fileType, uint64) {
	var t fileType
	var stem string
	switch {
	case strings.HasSuffix(name, ".log"):
		t, stem = fileTypeLog, strings.TrimSuffix(name, ".log")
	case strings.HasSuffix(name, ".sst"):
		t, stem = fileTypeTable, strings.TrimSuffix(name, ".sst")
	default:
		return fileTypeUnknown, 0
	}
	n, err := strconv.ParseUint(stem, 10, 64)
	if err != nil {
		return fileTypeUnknown, 0
	}
	return t, n
}
