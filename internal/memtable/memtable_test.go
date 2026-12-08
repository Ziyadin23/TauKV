package memtable

import (
	"testing"

	"github.com/Ziyadin23/TauKV/internal/base"
)

func TestMemtableVersions(t *testing.T) {
	m := New()
	m.Add(1, base.KindSet, []byte("a"), []byte("v1"))
	m.Add(2, base.KindSet, []byte("b"), []byte("b1"))
	m.Add(3, base.KindSet, []byte("a"), []byte("v3"))
	m.Add(4, base.KindDelete, []byte("a"), nil)

	cases := []struct {
		key   string
		seq   uint64
		found bool
		kind  base.Kind
		value string
	}{
		{"a", 0, false, 0, ""},
		{"a", 1, true, base.KindSet, "v1"},
		{"a", 2, true, base.KindSet, "v1"},
		{"a", 3, true, base.KindSet, "v3"},
		{"a", 4, true, base.KindDelete, ""},
		{"a", base.MaxSeq, true, base.KindDelete, ""},
		{"b", base.MaxSeq, true, base.KindSet, "b1"},
		{"b", 1, false, 0, ""},
		{"c", base.MaxSeq, false, 0, ""},
		{"", base.MaxSeq, false, 0, ""},
	}
	for _, c := range cases {
		v, kind, found := m.Get([]byte(c.key), c.seq)
		if found != c.found || (found && (kind != c.kind || string(v) != c.value)) {
			t.Errorf("Get(%q,%d) = %q,%d,%v; want %q,%d,%v", c.key, c.seq, v, kind, found, c.value, c.kind, c.found)
		}
	}
	if m.Len() != 4 || m.Empty() || m.ApproximateSize() <= 0 {
		t.Fatal("bad size accounting")
	}
}

func TestMemtableCopiesInput(t *testing.T) {
	m := New()
	k, v := []byte("key"), []byte("val")
	m.Add(1, base.KindSet, k, v)
	k[0], v[0] = 'X', 'X'
	got, _, found := m.Get([]byte("key"), 1)
	if !found || string(got) != "val" {
		t.Fatalf("memtable must copy inputs, got %q %v", got, found)
	}
}
