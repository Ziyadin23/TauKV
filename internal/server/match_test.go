package server

import "testing"

func TestMatchGlob(t *testing.T) {
	cases := []struct {
		pattern, s string
		want       bool
	}{
		{"*", "", true},
		{"*", "anything", true},
		{"user:*", "user:42", true},
		{"user:*", "users", false},
		{"h?llo", "hello", true},
		{"h?llo", "hllo", false},
		{"h[ae]llo", "hallo", true},
		{"h[ae]llo", "hillo", false},
		{"h[^e]llo", "hallo", true},
		{"h[^e]llo", "hello", false},
		{"h[a-c]llo", "hbllo", true},
		{"h[a-c]llo", "hdllo", false},
		{`h\*llo`, "h*llo", true},
		{`h\*llo`, "hello", false},
		{"*a*b*c*", "xxaxxbxxcxx", true},
		{"*a*b*c*", "xxaxxcxxbxx", false},
		{"[abc", "[abc", true},
		{"key", "key", true},
		{"key", "keys", false},
		{"", "", true},
		{"", "a", false},
		{"a*", "a", true},
		{"*?", "", false},
		{"[a-]", "-", true},
	}
	for _, c := range cases {
		if got := matchGlob([]byte(c.pattern), []byte(c.s)); got != c.want {
			t.Errorf("match(%q, %q) = %v, want %v", c.pattern, c.s, got, c.want)
		}
	}
}

func FuzzMatchGlob(f *testing.F) {
	f.Add([]byte("a*b?[c-e]\\x"), []byte("aXXbYdx"))
	f.Fuzz(func(t *testing.T, p, s []byte) {
		matchGlob(p, s)
		if !matchGlob([]byte("*"), s) {
			t.Fatal("'*' must match everything")
		}
	})
}

// TestMatchGlobHostilePattern must finish quickly: a naive backtracking
// matcher takes exponential time on this input.
func TestMatchGlobHostilePattern(t *testing.T) {
	p := []byte("*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*b")
	s := make([]byte, 5000)
	for i := range s {
		s[i] = 'a'
	}
	if matchGlob(p, s) {
		t.Fatal("unexpected match")
	}
}
