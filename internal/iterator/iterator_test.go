package iterator

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/Ziyadin23/TauKV/internal/base"
)

func ik(k string, seq uint64) []byte { return base.MakeInternalKey(nil, []byte(k), seq, base.KindSet) }

func TestMergingOrder(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	var all [][]byte
	var children []Iterator
	seq := uint64(1)
	for c := 0; c < 5; c++ {
		s := &Slice{}
		for i := 0; i < 200; i++ {
			k := ik(fmt.Sprintf("k%04d", r.IntN(500)), seq)
			seq++
			s.Keys = append(s.Keys, k)
			s.Values = append(s.Values, k)
		}
		slices.SortFunc(s.Keys, base.CompareInternal)
		s.Values = s.Keys
		all = append(all, s.Keys...)
		children = append(children, s)
	}
	children = append(children, &Slice{}) // an empty child
	slices.SortFunc(all, base.CompareInternal)

	m := NewMerging(children...)
	var got [][]byte
	for m.First(); m.Valid(); m.Next() {
		got = append(got, m.Key())
	}
	if m.Err() != nil || len(got) != len(all) {
		t.Fatalf("got %d entries, want %d (err %v)", len(got), len(all), m.Err())
	}
	for i := range got {
		if base.CompareInternal(got[i], all[i]) != 0 {
			t.Fatalf("entry %d out of order", i)
		}
	}

	// SeekGE lands on the first entry >= target.
	for i := 0; i < 100; i++ {
		target := ik(fmt.Sprintf("k%04d", r.IntN(520)), base.MaxSeq)
		m.SeekGE(target)
		idx, _ := slices.BinarySearchFunc(all, target, base.CompareInternal)
		if idx == len(all) {
			if m.Valid() {
				t.Fatal("seek past end must be invalid")
			}
			continue
		}
		if !m.Valid() || base.CompareInternal(m.Key(), all[idx]) != 0 {
			t.Fatalf("seek %q wrong position", target)
		}
	}
}

func TestMergingPropagatesErrors(t *testing.T) {
	boom := errors.New("boom")
	good := &Slice{Keys: [][]byte{ik("a", 1), ik("c", 1), ik("e", 1)}}
	good.Values = good.Keys
	bad := &Slice{Keys: [][]byte{ik("b", 2), ik("d", 2), ik("f", 2)}, FailAt: 1, Error: boom}
	bad.Values = bad.Keys
	m := NewMerging(good, bad)
	n := 0
	for m.First(); m.Valid(); m.Next() {
		n++
	}
	if !errors.Is(m.Err(), boom) {
		t.Fatalf("error not propagated, got %v after %d entries", m.Err(), n)
	}
	if n >= 6 {
		t.Fatal("iteration must stop at the failure")
	}
}
