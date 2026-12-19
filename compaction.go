package taukv

import (
	"bytes"
	"errors"
	"slices"

	"github.com/Ziyadin23/TauKV/internal/base"
	"github.com/Ziyadin23/TauKV/internal/iterator"
	"github.com/Ziyadin23/TauKV/internal/sstable"
)

// errCompactionAborted stops a compaction when the database is closing.
var errCompactionAborted = errors.New("taukv: compaction aborted")

// compaction merges inputs[0] (from level) with the overlapping
// inputs[1] (from level+1) into new files in level+1.
type compaction struct {
	level  int
	inputs [2][]*fileMeta
}

// maxBytesForLevel returns the size budget of a level >= 1.
func (db *DB) maxBytesForLevel(level int) uint64 {
	n := uint64(db.opts.LevelSizeBase)
	for i := 1; i < level; i++ {
		n *= 10
	}
	return n
}

// keyRange returns the smallest and largest user keys covered by files.
func keyRange(files []*fileMeta) (smallest, largest []byte) {
	for i, f := range files {
		if i == 0 || bytes.Compare(f.smallestUser(), smallest) < 0 {
			smallest = f.smallestUser()
		}
		if i == 0 || bytes.Compare(f.largestUser(), largest) > 0 {
			largest = f.largestUser()
		}
	}
	return smallest, largest
}

// disjoint reports whether no two files cover overlapping user key ranges.
func disjoint(files []*fileMeta) bool {
	sorted := slices.Clone(files)
	slices.SortFunc(sorted, func(a, b *fileMeta) int { return bytes.Compare(a.smallestUser(), b.smallestUser()) })
	for i := 1; i < len(sorted); i++ {
		if bytes.Compare(sorted[i-1].largestUser(), sorted[i].smallestUser()) >= 0 {
			return false
		}
	}
	return true
}

func overlappingFiles(files []*fileMeta, smallest, largest []byte) []*fileMeta {
	var out []*fileMeta
	for _, f := range files {
		if f.overlaps(smallest, largest) {
			out = append(out, f)
		}
	}
	return out
}

// pickCompaction chooses the next compaction for version v, or returns nil.
// L0 is compacted when it has too many files; otherwise the level that most
// exceeds its size budget is compacted, one file at a time, round-robin by
// key. Requires db.mu.
func (db *DB) pickCompaction(v *version) *compaction {
	if len(v.levels[0]) >= db.opts.L0CompactionTrigger {
		c := &compaction{level: 0}
		c.inputs[0] = append([]*fileMeta(nil), v.levels[0]...)
		smallest, largest := keyRange(c.inputs[0])
		c.inputs[1] = overlappingFiles(v.levels[1], smallest, largest)
		return c
	}
	best, bestScore := -1, 1.0
	for level := 1; level < numLevels-1; level++ {
		score := float64(v.levelBytes(level)) / float64(db.maxBytesForLevel(level))
		if score >= bestScore {
			best, bestScore = level, score
		}
	}
	if best < 0 {
		return nil
	}
	files := v.levels[best]
	pick := files[0]
	if ptr := db.compactPointer[best]; ptr != nil {
		for _, f := range files {
			if bytes.Compare(f.smallestUser(), ptr) > 0 {
				pick = f
				break
			}
		}
	}
	c := &compaction{level: best}
	c.inputs[0] = []*fileMeta{pick}
	c.inputs[1] = overlappingFiles(v.levels[best+1], pick.smallestUser(), pick.largestUser())
	return c
}

// needsCompaction reports whether a compaction should run. Requires db.mu.
func (db *DB) needsCompaction() bool {
	return !db.opts.DisableCompaction && db.pickCompaction(db.current) != nil
}

func (db *DB) startCompactor() {
	if db.opts.DisableCompaction {
		return
	}
	db.bg.Add(1)
	go db.compactLoop()
}

// compactLoop runs compactions one at a time until the database closes.
func (db *DB) compactLoop() {
	defer db.bg.Done()
	for {
		db.mu.Lock()
		var c *compaction
		for {
			if db.closing || db.bgErr != nil {
				db.mu.Unlock()
				return
			}
			if c = db.pickCompaction(db.current); c != nil {
				break
			}
			db.bgCond.Wait()
		}
		v := db.current
		v.ref()
		db.mu.Unlock()

		err := db.runCompaction(c, v)
		v.unref()
		if errors.Is(err, errCompactionAborted) {
			return
		}
		if err != nil {
			db.setBgErr(err)
			return
		}
	}
}

// isBaseLevelForKey reports whether no level deeper than the compaction's
// output level can contain ukey, in which case a tombstone for ukey has
// nothing left to hide.
func isBaseLevelForKey(v *version, outputLevel int, ukey []byte) bool {
	for level := outputLevel + 1; level < numLevels; level++ {
		files := v.levels[level]
		i := findFile(files, ukey)
		if i < len(files) && bytes.Compare(files[i].smallestUser(), ukey) <= 0 {
			return false
		}
	}
	return true
}

// runCompaction merges the compaction inputs into new tables and installs
// the result.
func (db *DB) runCompaction(c *compaction, v *version) error {
	outputLevel := c.level + 1
	if len(c.inputs[1]) == 0 && (c.level > 0 && len(c.inputs[0]) == 1 || c.level == 0 && disjoint(c.inputs[0])) {
		// Trivial move: nothing to merge with, so the files change level
		// without being rewritten. For L0 this requires that the inputs, which
		// are all of L0, overlap neither each other nor L1, so no version
		// is left behind that the moved files could shadow incorrectly.
		var edit versionEdit
		for _, f := range c.inputs[0] {
			edit.deleteFile(f.num)
			edit.addFile(outputLevel, f)
		}
		last := c.inputs[0][len(c.inputs[0])-1]
		err := db.logAndApply(&edit, func() {
			if c.level > 0 {
				db.compactPointer[c.level] = append([]byte(nil), last.largestUser()...)
			}
		})
		if err == nil {
			db.counters.compactions.Add(1)
		}
		return err
	}
	var iters []iterator.Iterator
	for _, files := range c.inputs {
		for _, f := range files {
			iters = append(iters, f.reader.NewIterator())
		}
	}
	m := iterator.NewMerging(iters...)

	var (
		outputs  []*fileMeta
		w        *sstable.Writer
		wNum     uint64
		lastUser []byte
		hasLast  bool
		n        int
	)
	// abort discards the outputs of a compaction that failed before the
	// manifest was written.
	abort := func(err error) error {
		if w != nil {
			w.Abort()
		}
		for _, f := range outputs {
			f.reader.Close()
			removeFile(f.path)
		}
		return err
	}
	finish := func() error {
		meta, err := w.Finish()
		w = nil
		if err != nil {
			return err
		}
		f, err := db.openTable(wNum, meta.Size, meta.Smallest, meta.Largest)
		if err != nil {
			removeFile(tableFileName(db.dir, wNum))
			return err
		}
		outputs = append(outputs, f)
		db.counters.compactionBytes.Add(int64(meta.Size))
		return nil
	}

	for m.First(); m.Valid(); m.Next() {
		if n++; n%1024 == 0 {
			select {
			case <-db.stop:
				return abort(errCompactionAborted)
			default:
			}
		}
		if db.opts.testCompactionHook != nil {
			db.opts.testCompactionHook()
		}
		ikey := m.Key()
		ukey := base.UserKey(ikey)
		if hasLast && bytes.Equal(ukey, lastUser) {
			continue // an older version, shadowed by the one already kept
		}
		lastUser = append(lastUser[:0], ukey...)
		hasLast = true
		if _, kind := base.DecodeTrailer(ikey); kind == base.KindDelete && isBaseLevelForKey(v, outputLevel, ukey) {
			continue // nothing older left to hide
		}
		if w == nil {
			wNum = db.newFileNum()
			var err error
			if w, err = sstable.Create(tableFileName(db.dir, wNum), db.writerOptions()); err != nil {
				return abort(err)
			}
		}
		if err := w.Add(ikey, m.Value()); err != nil {
			return abort(err)
		}
		// Each user key appears once in the output, so any entry boundary
		// is a valid split point.
		if w.EstimatedSize() >= uint64(db.opts.TargetFileSize) {
			if err := finish(); err != nil {
				return abort(err)
			}
		}
	}
	if err := m.Err(); err != nil {
		return abort(err)
	}
	if w != nil {
		if err := finish(); err != nil {
			return abort(err)
		}
	}

	var edit versionEdit
	for _, files := range c.inputs {
		for _, f := range files {
			edit.deleteFile(f.num)
		}
	}
	for _, f := range outputs {
		edit.addFile(outputLevel, f)
	}
	err := db.logAndApply(&edit, func() {
		if c.level > 0 {
			db.compactPointer[c.level] = append([]byte(nil), c.inputs[0][0].largestUser()...)
		}
	})
	if err != nil {
		// The manifest write may have reached the disk before failing (the
		// rename succeeded, the directory sync did not), in which case it
		// lists the outputs. Deleting them would make the next Open fail, so
		// only release the readers; Open removes the files if they are
		// unreferenced.
		for _, f := range outputs {
			f.reader.Close()
		}
		return err
	}
	db.counters.compactions.Add(1)
	return nil
}
