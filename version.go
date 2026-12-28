package taukv

import (
	"bytes"
	"os"
	"slices"
	"sort"
	"sync/atomic"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/manifest"
	"github.com/Ziyadin23/TauKV/internal/sstable"
)

const numLevels = manifest.NumLevels

// fileMeta is a live SSTable. It is reference-counted by the versions that
// contain it; when the count drops to zero the file is closed and deleted.
type fileMeta struct {
	num      uint64
	size     uint64
	smallest []byte // smallest internal key
	largest  []byte // largest internal key
	reader   *sstable.Reader
	path     string
	refs     atomic.Int32
	// compacting is set while a running compaction has the file as an
	// input; guarded by DB.mu.
	compacting bool
	// expiryDueAt is the expiry time, in unix milliseconds, with whose passing
	// tableExpiryShare of the table has expired and active expiry rewrites it.
	// It is 0 if that never happens and expiryUnknown for a table loaded from
	// the manifest until active expiry has inspected it.
	expiryDueAt atomic.Int64
	// manyTombstones is set if tombstones make up tableExpiryShare of the
	// table. It is valid once expiryDueAt is known.
	manyTombstones atomic.Bool
}

func (f *fileMeta) smallestUser() []byte { return base.UserKey(f.smallest) }
func (f *fileMeta) largestUser() []byte  { return base.UserKey(f.largest) }

// overlaps reports whether the file's user key range intersects
// [start, end] (inclusive). A nil bound is unbounded.
func (f *fileMeta) overlaps(start, end []byte) bool {
	if start != nil && bytes.Compare(f.largestUser(), start) < 0 {
		return false
	}
	if end != nil && bytes.Compare(f.smallestUser(), end) > 0 {
		return false
	}
	return true
}

func (f *fileMeta) unref() {
	if f.refs.Add(-1) == 0 {
		f.reader.Close()
		os.Remove(f.path)
	}
}

// version is an immutable snapshot of the live SSTables.
//
// levels[0] is ordered by file number (oldest first); its files may overlap.
// levels[1:] are ordered by key and their files never overlap.
type version struct {
	levels [numLevels][]*fileMeta
	refs   atomic.Int32
}

func newVersion(levels [numLevels][]*fileMeta) *version {
	v := &version{levels: levels}
	for _, files := range levels {
		for _, f := range files {
			f.refs.Add(1)
		}
	}
	v.refs.Store(1)
	return v
}

func (v *version) ref() { v.refs.Add(1) }

func (v *version) unref() {
	if v.refs.Add(-1) == 0 {
		for _, files := range v.levels {
			for _, f := range files {
				f.unref()
			}
		}
	}
}

// versionEdit describes a change from one version to the next.
type versionEdit struct {
	deleted   map[uint64]bool // file numbers removed
	added     [numLevels][]*fileMeta
	logNumber uint64 // new log number, or 0 to keep the current one
}

func (e *versionEdit) addFile(level int, f *fileMeta) {
	e.added[level] = append(e.added[level], f)
}

func (e *versionEdit) deleteFile(num uint64) {
	if e.deleted == nil {
		e.deleted = make(map[uint64]bool)
	}
	e.deleted[num] = true
}

// apply returns a new version: v with the edit applied.
func (v *version) apply(e *versionEdit) *version {
	var levels [numLevels][]*fileMeta
	for level := range levels {
		var files []*fileMeta
		for _, f := range v.levels[level] {
			if !e.deleted[f.num] {
				files = append(files, f)
			}
		}
		files = append(files, e.added[level]...)
		sortLevel(level, files)
		levels[level] = files
	}
	return newVersion(levels)
}

func sortLevel(level int, files []*fileMeta) {
	if level == 0 {
		slices.SortFunc(files, func(a, b *fileMeta) int { return cmpUint(a.num, b.num) })
		return
	}
	slices.SortFunc(files, func(a, b *fileMeta) int { return base.CompareInternal(a.smallest, b.smallest) })
}

func cmpUint(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// levelBytes returns the total size of the files in a level.
func (v *version) levelBytes(level int) uint64 {
	var n uint64
	for _, f := range v.levels[level] {
		n += f.size
	}
	return n
}

// findFile returns the index of the first file in a sorted level whose
// largest user key is >= ukey.
func findFile(files []*fileMeta, ukey []byte) int {
	return sort.Search(len(files), func(i int) bool {
		return bytes.Compare(files[i].largestUser(), ukey) >= 0
	})
}

// get looks up ukey at snapshot seq in the version's tables, newest first.
func (v *version) get(ukey []byte, seq uint64) (value []byte, kind base.Kind, found bool, err error) {
	l0 := v.levels[0]
	for i := len(l0) - 1; i >= 0; i-- {
		f := l0[i]
		if !f.overlaps(ukey, ukey) {
			continue
		}
		if value, kind, found, err = f.reader.Get(ukey, seq); err != nil || found {
			return value, kind, found, err
		}
	}
	for level := 1; level < numLevels; level++ {
		files := v.levels[level]
		i := findFile(files, ukey)
		if i == len(files) || bytes.Compare(files[i].smallestUser(), ukey) > 0 {
			continue
		}
		if value, kind, found, err = files[i].reader.Get(ukey, seq); err != nil || found {
			return value, kind, found, err
		}
	}
	return nil, 0, false, nil
}

// manifestFiles lists the version's files for the manifest.
func (v *version) manifestFiles() []manifest.File {
	var out []manifest.File
	for level, files := range v.levels {
		for _, f := range files {
			out = append(out, manifest.File{Level: level, Num: f.num, Size: f.size, Smallest: f.smallest, Largest: f.largest})
		}
	}
	return out
}
