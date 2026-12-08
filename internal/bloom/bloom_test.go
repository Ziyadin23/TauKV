package bloom

import (
	"fmt"
	"testing"
)

func TestNoFalseNegatives(t *testing.T) {
	for _, n := range []int{0, 1, 10, 1000, 20000} {
		b := NewBuilder(10)
		for i := 0; i < n; i++ {
			b.Add(fmt.Appendf(nil, "key-%d", i))
		}
		f := b.Finish()
		for i := 0; i < n; i++ {
			if !MayContain(f, fmt.Appendf(nil, "key-%d", i)) {
				t.Fatalf("n=%d: false negative for key-%d", n, i)
			}
		}
	}
}

func TestFalsePositiveRate(t *testing.T) {
	cases := []struct {
		bitsPerKey int
		maxRate    float64
	}{{5, 0.12}, {10, 0.02}, {16, 0.002}}
	for _, c := range cases {
		const n = 10000
		b := NewBuilder(c.bitsPerKey)
		for i := 0; i < n; i++ {
			b.Add(fmt.Appendf(nil, "present-%d", i))
		}
		f := b.Finish()
		fp := 0
		const probes = 100000
		for i := 0; i < probes; i++ {
			if MayContain(f, fmt.Appendf(nil, "absent-%d", i)) {
				fp++
			}
		}
		rate := float64(fp) / probes
		t.Logf("bits/key=%d: false positive rate %.4f", c.bitsPerKey, rate)
		if rate > c.maxRate {
			t.Errorf("bits/key=%d: rate %.4f above %.4f", c.bitsPerKey, rate, c.maxRate)
		}
	}
}

func TestMalformedFilterIsPermissive(t *testing.T) {
	for _, f := range [][]byte{nil, {1}, {0, 0, 0, 0}, {0, 0, 0, 99}} {
		if !MayContain(f, []byte("x")) {
			t.Fatalf("malformed filter %v must answer true", f)
		}
	}
}

func BenchmarkMayContain(b *testing.B) {
	bl := NewBuilder(10)
	for i := 0; i < 10000; i++ {
		bl.Add(fmt.Appendf(nil, "key-%d", i))
	}
	f := bl.Finish()
	key := []byte("key-12345678")
	for b.Loop() {
		MayContain(f, key)
	}
}
