package server

// matchGlob reports whether s matches the Redis-style glob pattern p:
// '*' matches any sequence, '?' any single byte, '[abc]', '[^abc]' and
// '[a-z]' match byte classes, and '\' escapes the next byte.
//
// Every token other than '*' matches exactly one byte, so it is enough to
// backtrack to the most recent '*'. That keeps the cost at
// O(len(p)·len(s)) even for hostile patterns such as "*a*a*a*b".
func matchGlob(p, s []byte) bool {
	pi, si := 0, 0
	starP, starS := -1, 0
	for si < len(s) {
		if pi < len(p) {
			if p[pi] == '*' {
				starP, starS = pi, si
				pi++
				continue
			}
			if n, ok := matchOne(p[pi:], s[si]); ok {
				pi += n
				si++
				continue
			}
		}
		if starP < 0 {
			return false
		}
		// Let the last '*' absorb one more byte and retry.
		starS++
		pi, si = starP+1, starS
	}
	for pi < len(p) && p[pi] == '*' {
		pi++
	}
	return pi == len(p)
}

// matchOne matches the single-byte token at the start of p against c and
// returns the token's length in p.
func matchOne(p []byte, c byte) (n int, ok bool) {
	switch p[0] {
	case '?':
		return 1, true
	case '\\':
		if len(p) > 1 {
			return 2, p[1] == c
		}
		return 1, c == '\\'
	case '[':
		i := 1
		negate := i < len(p) && p[i] == '^'
		if negate {
			i++
		}
		matched := false
		for i < len(p) && p[i] != ']' {
			switch {
			case p[i] == '\\' && i+1 < len(p):
				i++
				matched = matched || p[i] == c
			case i+2 < len(p) && p[i+1] == '-' && p[i+2] != ']':
				lo, hi := p[i], p[i+2]
				if lo > hi {
					lo, hi = hi, lo
				}
				matched = matched || (c >= lo && c <= hi)
				i += 2
			default:
				matched = matched || p[i] == c
			}
			i++
		}
		if i == len(p) { // unterminated class: '[' is a literal
			return 1, c == '['
		}
		return i + 1, matched != negate
	default:
		return 1, p[0] == c
	}
}
