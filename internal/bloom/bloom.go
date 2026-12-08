// Package bloom implements a Bloom filter: a compact set that answers
// "definitely not present" or "maybe present".
//
// Encoded filter layout: bit array (m bits) | k uint8 (number of probes).
// Probes use double hashing (Kirsch–Mitzenmacher): bit_i = h1 + i*h2 mod m,
// where h1 and h2 are the halves of a 64-bit hash.
package bloom

// Hash returns a 64-bit hash of key: FNV-1a followed by a final mixing step
// (from MurmurHash3) so that both 32-bit halves are well distributed.
func Hash(key []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range key {
		h ^= uint64(c)
		h *= 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

// Builder accumulates key hashes and produces a filter.
type Builder struct {
	bitsPerKey int
	hashes     []uint64
}

// NewBuilder returns a builder that allocates bitsPerKey bits per key.
func NewBuilder(bitsPerKey int) *Builder {
	return &Builder{bitsPerKey: max(bitsPerKey, 1)}
}

// Add adds a key to the filter being built.
func (b *Builder) Add(key []byte) { b.hashes = append(b.hashes, Hash(key)) }

// Len returns the number of keys added.
func (b *Builder) Len() int { return len(b.hashes) }

// Finish returns the encoded filter.
func (b *Builder) Finish() []byte {
	// k = bitsPerKey * ln(2) minimises the false positive rate.
	k := min(max(b.bitsPerKey*69/100, 1), 30)
	nbits := max(len(b.hashes)*b.bitsPerKey, 64)
	nbytes := (nbits + 7) / 8
	nbits = nbytes * 8

	filter := make([]byte, nbytes+1)
	for _, h := range b.hashes {
		h1, h2 := uint32(h), uint32(h>>32)
		for i := 0; i < k; i++ {
			bit := (uint64(h1) + uint64(i)*uint64(h2)) % uint64(nbits)
			filter[bit/8] |= 1 << (bit % 8)
		}
	}
	filter[nbytes] = byte(k)
	return filter
}

// MayContain reports whether key may be in the set encoded by filter. A
// malformed filter answers true, which is always safe.
func MayContain(filter, key []byte) bool {
	if len(filter) < 2 {
		return true
	}
	k := int(filter[len(filter)-1])
	if k < 1 || k > 30 {
		return true
	}
	bits := filter[:len(filter)-1]
	nbits := uint64(len(bits)) * 8
	h := Hash(key)
	h1, h2 := uint32(h), uint32(h>>32)
	for i := 0; i < k; i++ {
		bit := (uint64(h1) + uint64(i)*uint64(h2)) % nbits
		if bits[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}
