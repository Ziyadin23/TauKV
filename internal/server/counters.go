package server

import (
	"errors"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

var (
	errNotInteger   = errors.New("value is not an integer or out of range")
	errOverflow     = errors.New("increment or decrement would overflow")
	errDecrOverflow = errors.New("decrement would overflow")
	errNotFloat     = errors.New("value is not a valid float")
	errNaNOrInf     = errors.New("increment would produce NaN or Infinity")
)

// parseInt parses an integer as strictly as Redis does: an optional minus
// sign and digits, with no leading zeros, plus sign or spaces.
func parseInt(b []byte) (int64, error) {
	digits := b
	if len(digits) > 0 && digits[0] == '-' {
		digits = digits[1:]
	}
	if len(digits) == 0 || digits[0] == '+' || (digits[0] == '0' && len(b) > 1) {
		return 0, errNotInteger
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, errNotInteger
	}
	return n, nil
}

// incrBy adds delta to the integer stored at key, a missing key counting as
// zero, and replies with the result.
func (s *Server) incrBy(w *resp.Writer, key []byte, delta int64) {
	var sum int64
	err := s.modify(key, func(cur current, tx *taukv.Tx) error {
		var n int64
		if cur.found {
			var err error
			if n, err = parseInt(cur.value); err != nil {
				return err
			}
		}
		if (delta > 0 && n > math.MaxInt64-delta) || (delta < 0 && n < math.MinInt64-delta) {
			return errOverflow
		}
		sum = n + delta
		tx.PutWithExpiry(key, strconv.AppendInt(nil, sum, 10), cur.expireAt)
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(sum)
}

func cmdIncr(s *Server, w *resp.Writer, args [][]byte) { s.incrBy(w, args[1], 1) }

func cmdDecr(s *Server, w *resp.Writer, args [][]byte) { s.incrBy(w, args[1], -1) }

func cmdIncrBy(s *Server, w *resp.Writer, args [][]byte) {
	delta, err := parseInt(args[2])
	if err != nil {
		dbError(w, err)
		return
	}
	s.incrBy(w, args[1], delta)
}

func cmdDecrBy(s *Server, w *resp.Writer, args [][]byte) {
	delta, err := parseInt(args[2])
	if err == nil && delta == math.MinInt64 {
		err = errDecrOverflow // it cannot be negated
	}
	if err != nil {
		dbError(w, err)
		return
	}
	s.incrBy(w, args[1], -delta)
}

// Redis does INCRBYFLOAT in the C long double type, which on x86-64 is the
// x87 extended format. big.Float with the same 64-bit mantissa gives the same
// results to the last digit, which float64 would not: 0.1 plus 0.2 is 0.3.
const (
	floatPrec   = 64
	floatMaxExp = 16384  // binary exponent at which a long double overflows
	floatMinExp = -16444 // and below which it underflows to zero
	maxFloatLen = 5 * 1024
)

var floatSyntax = regexp.MustCompile(`^[+-]?(?:` +
	`(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|` +
	`0[xX](?:[0-9a-fA-F]+(?:\.[0-9a-fA-F]*)?|\.[0-9a-fA-F]+)(?:[pP][+-]?[0-9]+)?|` +
	`(?i:inf|infinity))$`)

// parseFloat parses what C's strtold accepts, except NaN. Numbers outside
// the range of a long double are rejected.
func parseFloat(b []byte) (*big.Float, error) {
	if len(b) >= maxFloatLen || !floatSyntax.Match(b) {
		return nil, errNotFloat
	}
	s := string(b)
	digits := strings.TrimLeft(s, "+-")
	if len(digits) >= 3 && strings.EqualFold(digits[:3], "inf") {
		return new(big.Float).SetInf(s[0] == '-'), nil
	}
	base, expMarks := 10, "eE"
	if len(digits) > 1 && (digits[1] == 'x' || digits[1] == 'X') {
		base, expMarks, digits = 0, "pP", digits[2:]
	}
	f, _, err := big.ParseFloat(s, base, floatPrec, big.ToNearestEven)
	if err != nil || f.IsInf() {
		return nil, errNotFloat
	}
	if f.Sign() == 0 {
		if i := strings.IndexAny(digits, expMarks); i >= 0 {
			digits = digits[:i]
		}
		if strings.Trim(digits, "0.") != "" {
			return nil, errNotFloat // underflow
		}
	} else if e := f.MantExp(nil); e > floatMaxExp || e < floatMinExp {
		return nil, errNotFloat
	}
	return f, nil
}

// formatFloat renders f as Redis does: 17 decimals with the trailing zeros
// removed, and no exponent.
func formatFloat(f *big.Float) string {
	s := f.Text('f', 17)
	s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	if s == "-0" {
		return "0"
	}
	return s
}

func cmdIncrByFloat(s *Server, w *resp.Writer, args [][]byte) {
	// Parse the argument before the update, which holds up every writer.
	delta, err := parseFloat(args[2])
	if err != nil {
		dbError(w, err)
		return
	}
	var result []byte
	err = s.modify(args[1], func(cur current, tx *taukv.Tx) error {
		value := new(big.Float)
		var err error
		if cur.found {
			if value, err = parseFloat(cur.value); err != nil {
				return err
			}
		}
		if value.IsInf() || delta.IsInf() {
			return errNaNOrInf
		}
		sum := new(big.Float).SetPrec(floatPrec).Add(value, delta)
		if sum.MantExp(nil) > floatMaxExp {
			return errNaNOrInf
		}
		result = []byte(formatFloat(sum))
		tx.PutWithExpiry(args[1], result, cur.expireAt)
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	w.Bulk(result)
}
