package taukv

import (
	"math"
	"slices"

	"github.com/Ziyadin23/TauKV/internal/base"
)

// maxExpiryPoints bounds the memory of an expiryProfile.
const maxExpiryPoints = 2048

// expiryPoint says that bytes of entries expire at or before at, and after the
// point before it.
type expiryPoint struct{ at, bytes int64 }

// expiryProfile records how many bytes of a table or memtable expire when, to
// tell from which moment rewriting it is worth the I/O. It keeps a bounded
// number of points: entries that expire close together are merged under the
// latest of their times, so a profile may report expired data slightly late
// but never early. The zero value is ready to use.
type expiryProfile struct {
	total      int64 // bytes of all entries
	expiring   int64 // bytes of entries with an expiry time
	tombstones int64 // bytes of tombstones
	points     []expiryPoint
}

// add records an entry with its value as stored (see base.Kind).
func (p *expiryProfile) add(ikey, stored []byte) {
	n := int64(len(ikey) + len(stored))
	p.total += n
	switch _, kind := base.DecodeTrailer(ikey); kind {
	case base.KindDelete:
		p.tombstones += n
		return
	case base.KindSet:
		return
	}
	at, _, ok := base.SplitExpiry(stored)
	if !ok {
		return
	}
	p.expiring += n
	p.points = append(p.points, expiryPoint{at, n})
	if len(p.points) >= maxExpiryPoints {
		p.compress()
	}
}

// compress sorts the points by time and merges neighbours, leaving at most
// about half of maxExpiryPoints. No merged point holds more than
// 4/maxExpiryPoints of the expiring bytes.
func (p *expiryProfile) compress() {
	p.sort()
	limit := p.expiring / (maxExpiryPoints / 4)
	out := p.points[:0]
	for _, q := range p.points {
		if n := len(out); n > 0 && (out[n-1].at == q.at || out[n-1].bytes+q.bytes <= limit) {
			out[n-1].at = q.at
			out[n-1].bytes += q.bytes
			continue
		}
		out = append(out, q)
	}
	p.points = out
}

func (p *expiryProfile) sort() {
	slices.SortFunc(p.points, func(a, b expiryPoint) int {
		switch {
		case a.at < b.at:
			return -1
		case a.at > b.at:
			return 1
		}
		return 0
	})
}

// setTable records in f, the table of the profile, when active expiry should
// rewrite it.
func (p *expiryProfile) setTable(f *fileMeta) {
	f.manyTombstones.Store(p.total > 0 && float64(p.tombstones) >= tableExpiryShare*float64(p.total))
	f.expiryDueAt.Store(p.dueAt(tableExpiryShare))
}

// dueAt returns the expiry time with whose passing at least share of all bytes
// have expired, or 0 if that never happens.
func (p *expiryProfile) dueAt(share float64) int64 {
	need := max(int64(math.Ceil(share*float64(p.total))), 1)
	if p.expiring < need {
		return 0
	}
	p.sort()
	var sum int64
	for _, q := range p.points {
		if sum += q.bytes; sum >= need {
			return q.at
		}
	}
	return 0
}
