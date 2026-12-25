package server

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"
)

// TestRedisCompat sends the same commands to TauKV and to a real Redis and
// requires identical replies. It runs only when TAUKV_REDIS_ADDR names a
// scratch Redis, whose database it flushes:
//
//	TAUKV_REDIS_ADDR=127.0.0.1:6379 go test -run RedisCompat ./internal/server
func TestRedisCompat(t *testing.T) {
	addr := os.Getenv("TAUKV_REDIS_ADDR")
	if addr == "" {
		t.Skip("TAUKV_REDIS_ADDR is not set")
	}
	redis := dial(t, addr)
	flush := func() {
		if got := redis.do("FLUSHALL"); got != "OK" {
			t.Fatalf("FLUSHALL = %s", got)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(commandTables)) {
		t.Run(name, func(t *testing.T) {
			flush()
			for _, s := range commandTables[name] {
				if got := redis.do(s.args...); got != s.want {
					t.Errorf("%q: Redis replies %s, the table says %s", s.args, got, s.want)
				}
			}
		})
	}
	t.Run("random", func(t *testing.T) {
		flush()
		ts := startServer(t, Config{})
		c := dial(t, ts.addr)
		const n = 20000
		rng := rand.New(rand.NewPCG(1, 2))
		diffs := 0
		for i := 0; i < n && diffs < 10; i++ {
			args := randomCommand(rng)
			if got, want := c.do(args...), redis.do(args...); !sameReply(args[0], got, want) {
				t.Errorf("command %d %q = %s, Redis replies %s", i, args, got, want)
				diffs++
			}
		}
	})
}

// sameReply compares the replies to one command. A reply that tells how long
// a key has to live, or when it expires, may differ a little: the two servers
// run the command at slightly different moments.
func sameReply(name, got, want string) bool {
	var slack int64
	switch name {
	case "TTL", "EXPIRETIME":
		slack = 1
	case "PTTL", "PEXPIRETIME":
		slack = 2000
	}
	if got == want {
		return true
	}
	a, errA := strconv.ParseInt(got, 10, 64)
	b, errB := strconv.ParseInt(want, 10, 64)
	return errA == nil && errB == nil && a >= 0 && b >= 0 && max(a-b, b-a) <= slack
}

// randomExpiryCommand returns a command about expiry. No lifetime it gives
// can run out during a test, so that which keys exist does not depend on
// timing: relative lifetimes are long, and absolute times far ahead or long
// past. GT and LT come only with absolute times, as whether a relative one is
// later than the key's depends on the milliseconds between the two commands.
func randomExpiryCommand(rng *rand.Rand, key, value string) []string {
	seconds := func() string { return strconv.Itoa(1000 + rng.IntN(1000)) }
	absolute := func() string { return strconv.Itoa(4_000_000_000 + rng.IntN(5)) }
	past := func() string { return strconv.Itoa(-rng.IntN(4)) }
	pick := func(s ...string) string { return s[rng.IntN(len(s))] }
	option := func() []string {
		switch rng.IntN(8) {
		case 0:
			return []string{"EX", seconds()}
		case 1:
			return []string{"PX", seconds() + "000"}
		case 2:
			return []string{"EXAT", absolute()}
		case 3:
			return []string{"PXAT", absolute() + "000"}
		case 4:
			return []string{"KEEPTTL"}
		case 5:
			return []string{"EX", past()}
		case 6:
			return []string{"PERSIST"}
		default:
			return []string{"PXAT", "1"}
		}
	}
	switch rng.IntN(10) {
	case 0:
		args := append([]string{"SET", key, value}, option()...)
		if rng.IntN(2) == 0 {
			args = append(args, pick("NX", "XX", "GET"))
		}
		return args
	case 1:
		return append([]string{"GETEX", key}, option()...)
	case 2:
		if rng.IntN(5) == 0 {
			return []string{pick("SETEX", "PSETEX"), key, past(), value}
		}
		if rng.IntN(2) == 0 {
			return []string{"SETEX", key, seconds(), value}
		}
		return []string{"PSETEX", key, seconds() + "000", value}
	case 3:
		args := []string{pick("EXPIREAT", "PEXPIREAT"), key, absolute()}
		if args[0] == "PEXPIREAT" {
			args[2] += "000"
		}
		for range rng.IntN(3) {
			args = append(args, pick("NX", "XX", "GT", "LT"))
		}
		return args
	case 4:
		args := []string{"EXPIRE", key, seconds()}
		if rng.IntN(3) == 0 {
			args[2] = past()
		}
		for range rng.IntN(2) {
			args = append(args, pick("NX", "XX"))
		}
		return args
	case 5:
		return []string{"PERSIST", key}
	default:
		return []string{pick("TTL", "PTTL", "EXPIRETIME", "PEXPIRETIME"), key}
	}
}

// randomNumber returns an integer or decimal, often one that is awkward to
// parse, add or print.
func randomNumber(rng *rand.Rand) string {
	switch rng.IntN(8) {
	case 0:
		return strconv.FormatInt(rng.Int64N(201)-100, 10)
	case 1:
		return strconv.FormatInt(int64(rng.Uint64()), 10)
	case 2:
		return fmt.Sprintf("%.*f", rng.IntN(25), rng.NormFloat64()*1000)
	case 3:
		return fmt.Sprintf("%.*e", rng.IntN(22), rng.NormFloat64())
	case 4:
		return fmt.Sprintf("%de%d", rng.IntN(1000)-500, rng.IntN(80)-40)
	case 5:
		return fmt.Sprintf("0.%d", rng.IntN(1000))
	case 6:
		edge := []string{"9223372036854775807", "-9223372036854775808", "18446744073709551616",
			"0", "-0", "+1", "01", "1.", ".5", " 1", "1 ", "", "x", "nan", "inf", "-inf",
			"1e4000", "-1e4932", "1e4933", "1e-4940", "1e-5000", "0x1A", "0x1.8p1", "3.0"}
		return edge[rng.IntN(len(edge))]
	default:
		return strconv.Itoa(rng.IntN(10))
	}
}

func randomCommand(rng *rand.Rand) []string {
	key := "k" + strconv.Itoa(rng.IntN(6))
	other := "k" + strconv.Itoa(rng.IntN(6))
	small := func() string { return strconv.Itoa(rng.IntN(41) - 20) }
	value := func() string {
		if rng.IntN(2) == 0 {
			return randomNumber(rng)
		}
		return "abcdefgh"[:rng.IntN(9)]
	}
	switch rng.IntN(24) {
	case 18, 19, 20, 21, 22, 23:
		return randomExpiryCommand(rng, key, value())
	case 0:
		args := []string{"SET", key, value()}
		for range rng.IntN(3) {
			args = append(args, []string{"NX", "XX", "GET", "BAD"}[rng.IntN(4)])
		}
		return args
	case 1:
		return []string{"SETNX", key, value()}
	case 2:
		return []string{"GETSET", key, value()}
	case 3:
		return []string{"GETDEL", key}
	case 4:
		return []string{[]string{"INCR", "DECR"}[rng.IntN(2)], key}
	case 5:
		return []string{[]string{"INCRBY", "DECRBY"}[rng.IntN(2)], key, randomNumber(rng)}
	case 6, 7, 8:
		return []string{"INCRBYFLOAT", key, randomNumber(rng)}
	case 9:
		return []string{"APPEND", key, value()}
	case 10:
		return []string{"STRLEN", key}
	case 11:
		return []string{"GETRANGE", key, small(), small()}
	case 12:
		return []string{"SETRANGE", key, small(), value()}
	case 13:
		return []string{"MSETNX", key, value(), other, value()}
	case 14:
		return []string{"DEL", key, other}
	case 15:
		return []string{"SET", key, randomNumber(rng)}
	default:
		return []string{"GET", key}
	}
}
