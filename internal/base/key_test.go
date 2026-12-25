package base

import (
	"errors"
	"testing"
)

func TestInternalKeyRoundTrip(t *testing.T) {
	k := MakeInternalKey(nil, []byte("hello"), 42, KindSet)
	if string(UserKey(k)) != "hello" {
		t.Fatalf("user key = %q", UserKey(k))
	}
	seq, kind := DecodeTrailer(k)
	if seq != 42 || kind != KindSet {
		t.Fatalf("trailer = %d,%d", seq, kind)
	}
	if !ValidInternalKey(k) {
		t.Fatal("expected valid")
	}
	if ValidInternalKey([]byte("short")) {
		t.Fatal("expected invalid")
	}
}

func TestCompareInternal(t *testing.T) {
	a5 := MakeInternalKey(nil, []byte("a"), 5, KindSet)
	a7 := MakeInternalKey(nil, []byte("a"), 7, KindDelete)
	b1 := MakeInternalKey(nil, []byte("b"), 1, KindSet)
	if CompareInternal(a7, a5) >= 0 {
		t.Error("newer version must sort first")
	}
	if CompareInternal(a5, b1) >= 0 {
		t.Error("a must sort before b")
	}
	if CompareInternal(a5, a5) != 0 {
		t.Error("equal keys must compare equal")
	}
	// The search key for snapshot 6 sorts after a7 and before a5.
	s := SearchKey([]byte("a"), 6)
	if CompareInternal(a7, s) >= 0 || CompareInternal(s, a5) > 0 {
		t.Error("search key misplaced")
	}
}

func TestCorruptf(t *testing.T) {
	err := Corruptf("bad block at %d", 10)
	if !errors.Is(err, ErrCorruption) {
		t.Fatal("must wrap ErrCorruption")
	}
}

// TestSearchKeyKinds checks that a search finds an entry of every kind
// written at the snapshot's own sequence number.
func TestSearchKeyKinds(t *testing.T) {
	for _, kind := range []Kind{KindDelete, KindSet, KindSetWithExpiry} {
		ikey := MakeInternalKey(nil, []byte("k"), 7, kind)
		if !ValidInternalKey(ikey) {
			t.Errorf("kind %d is not valid", kind)
		}
		if CompareInternal(SearchKey([]byte("k"), 7), ikey) > 0 {
			t.Errorf("a search at sequence 7 skips kind %d", kind)
		}
		if CompareInternal(SearchKey([]byte("k"), 6), ikey) <= 0 {
			t.Errorf("a search at sequence 6 sees kind %d written at 7", kind)
		}
	}
}
