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
			if got, want := c.do(args...), redis.do(args...); got != want {
				t.Errorf("command %d %q = %s, Redis replies %s", i, args, got, want)
				diffs++
			}
		}
	})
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
	switch rng.IntN(18) {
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
