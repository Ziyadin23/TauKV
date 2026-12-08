package taukv

import (
	"errors"
	"testing"

	"github.com/Ziyadin23/TauKV/internal/base"
)

func TestBatchEncodeDecode(t *testing.T) {
	var b Batch
	b.Put([]byte("k1"), []byte("v1"))
	b.Delete([]byte("k2"))
	b.Put(nil, nil)
	data := b.encode(100)
	type op struct {
		seq        uint64
		kind       base.Kind
		key, value string
	}
	var got []op
	first, count, err := decodeBatch(data, func(seq uint64, kind base.Kind, k, v []byte) {
		got = append(got, op{seq, kind, string(k), string(v)})
	})
	if err != nil || first != 100 || count != 3 {
		t.Fatalf("first=%d count=%d err=%v", first, count, err)
	}
	want := []op{{100, base.KindSet, "k1", "v1"}, {101, base.KindDelete, "k2", ""}, {102, base.KindSet, "", ""}}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("op %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	// Truncations of a valid batch must be rejected.
	for cut := 0; cut < len(data); cut++ {
		if _, _, err := decodeBatch(data[:cut], nil); !errors.Is(err, base.ErrCorruption) {
			t.Fatalf("cut %d: want corruption, got %v", cut, err)
		}
	}
}

// FuzzDecodeBatch checks that decoding arbitrary bytes never panics and that
// accepted batches survive a re-encode: decoding the re-encoded batch gives
// the same operations. (Bytes may differ because the decoder accepts
// non-canonical varints; the WAL checksum protects the original bytes.)
func FuzzDecodeBatch(f *testing.F) {
	var b Batch
	b.Put([]byte("key"), []byte("value"))
	b.Delete([]byte("other"))
	f.Add(append([]byte(nil), b.encode(1)...))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		decode := func(data []byte) (uint64, *Batch, error) {
			re := new(Batch)
			first, _, err := decodeBatch(data, func(_ uint64, kind base.Kind, k, v []byte) {
				if kind == base.KindSet {
					re.Put(k, v)
				} else {
					re.Delete(k)
				}
			})
			return first, re, err
		}
		first, re, err := decode(data)
		if err != nil {
			if !errors.Is(err, base.ErrCorruption) {
				t.Fatalf("unexpected error %v", err)
			}
			return
		}
		enc := append([]byte(nil), re.encode(first)...)
		first2, re2, err := decode(enc)
		if err != nil || first2 != first {
			t.Fatalf("re-encoded batch rejected: %v", err)
		}
		if string(re2.encode(first2)) != string(enc) {
			t.Fatal("re-encoding is not stable")
		}
	})
}
