package manifest

import (
	"errors"
	"reflect"
	"testing"

	"github.com/Ziyadin23/TauKV/internal/base"
)

func sample() *Manifest {
	ik := func(s string, seq uint64) []byte { return base.MakeInternalKey(nil, []byte(s), seq, base.KindSet) }
	return &Manifest{
		NextFileNum: 42,
		LogNumber:   40,
		LastSeq:     1000,
		Files: []File{
			{Level: 0, Num: 7, Size: 1234, Smallest: ik("a", 5), Largest: ik("m", 9)},
			{Level: 3, Num: 12, Size: 99, Smallest: ik("", 1), Largest: ik("zz", 2)},
		},
	}
}

func TestRoundTrip(t *testing.T) {
	m := sample()
	got, err := Decode(Encode(m))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, m) {
		t.Fatalf("got %+v\nwant %+v", got, m)
	}
}

func TestWriteRead(t *testing.T) {
	dir := t.TempDir()
	if m, err := Read(dir); m != nil || err != nil {
		t.Fatalf("missing manifest: %v %v", m, err)
	}
	m := sample()
	if err := Write(dir, m); err != nil {
		t.Fatal(err)
	}
	m.LastSeq = 2000
	if err := Write(dir, m); err != nil {
		t.Fatal(err)
	}
	got, err := Read(dir)
	if err != nil || got.LastSeq != 2000 {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestCorruptionDetected(t *testing.T) {
	enc := Encode(sample())
	for i := range enc {
		b := append([]byte(nil), enc...)
		b[i] ^= 0x10
		if _, err := Decode(b); !errors.Is(err, base.ErrCorruption) {
			t.Fatalf("flip at %d not detected: %v", i, err)
		}
	}
	for n := 0; n < len(enc); n++ {
		if _, err := Decode(enc[:n]); !errors.Is(err, base.ErrCorruption) {
			t.Fatalf("truncation to %d not detected", n)
		}
	}
}
