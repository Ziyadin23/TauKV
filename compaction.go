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

// keySpan is an inclusive range of user keys.
type keySpan struct{ lo, hi []byte }

func (a keySpan) overlaps(b keySpan) bool {
	return bytes.Compare(a.lo, b.hi) <= 0 && bytes.Compare(b.lo, a.hi) <= 0
}

// compaction merges inputs[0] (from level) with the overlapping
// inputs[1] (from outputLevel, when outputLevel > level) into new files in
// outputLevel.
//
// span[0] is the key range the compaction reads from level and span[1] the
// range it reads and writes in outputLevel (the union of all its inputs). Two
// compactions that touch the same level with overlapping spans conflict and
// never run together; see conflicts.
type compaction struct {
	level       int
	outputLevel int
	expiry      bool
	inputs      [2][]*fileMeta
	span        [2]keySpan
}

// newCompaction builds a normal compaction from level into level+1 with its
// key spans.
func newCompaction(level int, in0, in1 []*fileMeta) *compaction {
	return newCompactionWithOutput(level, level+1, false, in0, in1)
}

// newCompactionWithOutput builds a compaction from level into outputLevel.
func newCompactionWithOutput(level, outputLevel int, expiry bool, in0, in1 []*fileMeta) *compaction {
	c := &compaction{
		level:       level,
		outputLevel: outputLevel,
		expiry:      expiry,
	}
	c.inputs[0], c.inputs[1] = in0, in1
	lo, hi := keyRange(in0)
	c.span[0] = keySpan{lo, hi}
	lo, hi = keyRange(slices.Concat(in0, in1))
	c.span[1] = keySpan{lo, hi}
	return c
}

// conflicts reports whether a and b cannot run at the same time: either is
// an L0 compaction while the other is too (L0 files overlap, so they must
// reach L1 in order), or they touch a common level with overlapping key
// ranges. The second case covers two compactions of one level pair, a
// compaction whose output level is the other's input level, and same-level
// in-place compactions at the bottom-most level.
func conflicts(a, b *compaction) bool {
	if a.level == 0 && b.level == 0 {
		return true
	}
	aLevels := [2]int{a.level, a.outputLevel}
	bLevels := [2]int{b.level, b.outputLevel}
	for i := 0; i < 2; i++ {
		for j := 0; j < 2; j++ {
			if aLevels[i] == bLevels[j] && a.span[i].overlaps(b.span[j]) {
				return true
			}
		}
	}
	return false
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

// conflictsRunning reports whether c conflicts with a compaction in
// progress or with the reserved one, if any. Requires db.mu.
func (db *DB) conflictsRunning(c, reserved *compaction) bool {
	if reserved != nil && conflicts(c, reserved) {
		return true
	}
	for _, r := range db.running {
		if conflicts(c, r) {
			return true
		}
	}
	for _, files := range c.inputs {
		for _, f := range files {
			if f.compacting {
				return true
			}
		}
	}
	return false
}

// pickCompaction chooses the next compaction for version v that does not
// conflict with those in progress, or returns nil.
//
// Every level that needs compaction has a score: for L0, its file count over
// L0CompactionTrigger (only while no L0 compaction is running); for deeper
// levels, their size over the budget. Levels are tried from the highest score
// down (D31). A deeper level is compacted one file at a time, round-robin by
// key; when the next file conflicts, later ones are tried. If the L0
// compaction is blocked by a running one, lower-ranked compactions that would
// conflict with it are not started either, so that L0 is not starved.
//
// When no normal compaction is selected and active expiry is enabled, tables
// whose earliest known expiry timestamp has passed are selected for expiry
// compaction (including in-place compaction at the bottom-most level).
// Requires db.mu.
func (db *DB) pickCompaction(v *version) *compaction {
	type candidate struct {
		level int
		score float64
	}
	var cands []candidate
	if n := len(v.levels[0]); n >= db.opts.L0CompactionTrigger && !db.l0Running() {
		cands = append(cands, candidate{0, float64(n) / float64(db.opts.L0CompactionTrigger)})
	}
	for level := 1; level < numLevels-1; level++ {
		score := float64(v.levelBytes(level)) / float64(db.maxBytesForLevel(level))
		if score >= 1 {
			cands = append(cands, candidate{level, score})
		}
	}
	// Highest score first; the deeper level wins a tie.
	slices.SortFunc(cands, func(a, b candidate) int {
		if a.score != b.score {
			if a.score > b.score {
				return -1
			}
			return 1
		}
		return b.level - a.level
	})
	var reserved *compaction // the L0 compaction, if it is blocked
	for _, cand := range cands {
		if cand.level == 0 {
			in0 := slices.Clone(v.levels[0])
			smallest, largest := keyRange(in0)
			c := newCompaction(0, in0, overlappingFiles(v.levels[1], smallest, largest))
			if !db.conflictsRunning(c, nil) {
				return c
			}
			reserved = c
			continue
		}
		files := v.levels[cand.level]
		start := 0
		if ptr := db.compactPointer[cand.level]; ptr != nil {
			for i, f := range files {
				if bytes.Compare(f.smallestUser(), ptr) > 0 {
					start = i
					break
				}
			}
		}
		for k := range files {
			pick := files[(start+k)%len(files)]
			c := newCompaction(cand.level, []*fileMeta{pick},
				overlappingFiles(v.levels[cand.level+1], pick.smallestUser(), pick.largestUser()))
			if !db.conflictsRunning(c, reserved) {
				return c
			}
		}
	}
	if db.opts.ExpiryCheckInterval > 0 {
		return db.pickExpiryCompaction(v, reserved)
	}
	return nil
}

// pickExpiryCompaction picks a table containing expired keys for background
// reclamation. Requires db.mu.
func (db *DB) pickExpiryCompaction(v *version, reserved *compaction) *compaction {
	now := (&clock{db: db}).millis()
	if !db.l0Running() && len(v.levels[0]) > 0 {
		hasExpired := false
		for _, f := range v.levels[0] {
			if exp := f.minExpireAt.Load(); exp > 0 && expired(exp, now) {
				hasExpired = true
				break
			}
		}
		if hasExpired {
			in0 := slices.Clone(v.levels[0])
			smallest, largest := keyRange(in0)
			c := newCompactionWithOutput(0, 1, true, in0, overlappingFiles(v.levels[1], smallest, largest))
			if !db.conflictsRunning(c, reserved) {
				return c
			}
		}
	}
	for level := 1; level < numLevels; level++ {
		for _, pick := range v.levels[level] {
			exp := pick.minExpireAt.Load()
			if exp <= 0 || !expired(exp, now) {
				continue
			}
			var in1 []*fileMeta
			outLevel := level + 1
			if level == numLevels-1 {
				outLevel = level
			} else {
				in1 = overlappingFiles(v.levels[level+1], pick.smallestUser(), pick.largestUser())
			}
			c := newCompactionWithOutput(level, outLevel, true, []*fileMeta{pick}, in1)
			if !db.conflictsRunning(c, reserved) {
				return c
			}
		}
	}
	return nil
}

// l0Running reports whether an L0 compaction is in progress. Requires db.mu.
func (db *DB) l0Running() bool {
	for _, r := range db.running {
		if r.level == 0 {
			return true
		}
	}
	return false
}

// startCompaction picks a compaction and registers it as running, or returns
// nil. The caller must call finishCompaction when it is done. Requires db.mu.
func (db *DB) startCompaction() *compaction {
	c := db.pickCompaction(db.current)
	if c == nil {
		return nil
	}
	db.running = append(db.running, c)
	for _, files := range c.inputs {
		for _, f := range files {
			f.compacting = true
		}
	}
	return c
}

// finishCompaction unregisters c, whatever its outcome, and wakes the
// workers and writers waiting for the state to change. Requires db.mu.
func (db *DB) finishCompaction(c *compaction) {
	if i := slices.Index(db.running, c); i >= 0 {
		db.running = slices.Delete(db.running, i, i+1)
	}
	for _, files := range c.inputs {
		for _, f := range files {
			f.compacting = false
		}
	}
	db.bgCond.Broadcast()
}

// needsCompaction reports whether a compaction is running or could start.
// Requires db.mu.
func (db *DB) needsCompaction() bool {
	return !db.opts.DisableCompaction && (len(db.running) > 0 || db.pickCompaction(db.current) != nil)
}

func (db *DB) startCompactor() {
	if db.opts.DisableCompaction {
		return
	}
	for i := 0; i < db.opts.MaxConcurrentCompactions; i++ {
		db.bg.Add(1)
		go db.compactLoop()
	}
}

// compactLoop is one compaction worker. It runs compactions until the
// database closes or a background error occurs.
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
			if c = db.startCompaction(); c != nil {
				break
			}
			db.bgCond.Wait()
		}
		v := db.current
		v.ref()
		db.mu.Unlock()

		err := db.runCompaction(c, v)
		v.unref()
		db.mu.Lock()
		db.finishCompaction(c)
		db.mu.Unlock()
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
	outputLevel := c.outputLevel
	if !c.expiry && len(c.inputs[1]) == 0 && (c.level > 0 && len(c.inputs[0]) == 1 || c.level == 0 && disjoint(c.inputs[0])) {
		// Trivial move: nothing to merge with, so the files change level
		// without being rewritten. For L0 this requires that the inputs, which
		// are all of L0, overlap neither each other nor L1, so no version
		// is left behind that the moved files could shadow incorrectly.
		var edit versionEdit
		for _, f := range c.inputs[0] {
			edit.deleteFile(f.num)
			edit.addFile(outputLevel, f)
		}
		if h := db.opts.testBeforeInstall; h != nil {
			h(c)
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
	at := clock{db: db}
	now := at.millis()

	var (
		outputs      []*fileMeta
		w            *sstable.Writer
		wNum         uint64
		curMinExpire int64
		reclaimed    int64
		lastUser     []byte
		hasLast      bool
		n            int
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
		minExp := curMinExpire
		curMinExpire = 0
		if err != nil {
			return err
		}
		f, err := db.openTable(wNum, meta.Size, meta.Smallest, meta.Largest)
		if err != nil {
			removeFile(tableFileName(db.dir, wNum))
			return err
		}
		f.minExpireAt.Store(minExp)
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
			db.opts.testCompactionHook(c)
		}
		ikey := m.Key()
		ukey := base.UserKey(ikey)
		if hasLast && bytes.Equal(ukey, lastUser) {
			continue // an older version, shadowed by the one already kept
		}
		lastUser = append(lastUser[:0], ukey...)
		hasLast = true
		value := m.Value()
		seq, kind := base.DecodeTrailer(ikey)
		var entryExpireAt int64
		if kind == base.KindSetWithExpiry {
			// An expired entry still hides older versions of its key, so it
			// is replaced by a tombstone, which frees the value and can go
			// only where any tombstone can.
			expireAt, _, ok := base.SplitExpiry(value)
			if !ok {
				return abort(base.Corruptf("compaction: expiring value of %d bytes", len(value)))
			}
			if expired(expireAt, now) {
				kind, value = base.KindDelete, nil
				ikey = base.MakeInternalKey(nil, ukey, seq, kind)
				reclaimed++
			} else {
				entryExpireAt = expireAt
			}
		}
		if kind == base.KindDelete && isBaseLevelForKey(v, outputLevel, ukey) {
			continue // nothing older left to hide
		}
		if w == nil {
			wNum = db.newFileNum()
			var err error
			if w, err = sstable.Create(tableFileName(db.dir, wNum), db.writerOptions()); err != nil {
				return abort(err)
			}
		}
		if err := w.Add(ikey, value); err != nil {
			return abort(err)
		}
		if entryExpireAt > 0 {
			curMinExpire = updateMinExpire(curMinExpire, entryExpireAt)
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

	if h := db.opts.testBeforeInstall; h != nil {
		h(c)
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
		if !c.expiry && c.level > 0 {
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
	if c.expiry {
		db.counters.expiryCompactions.Add(1)
	}
	if reclaimed > 0 {
		db.counters.expiredReclaimed.Add(reclaimed)
	}
	return nil
}
