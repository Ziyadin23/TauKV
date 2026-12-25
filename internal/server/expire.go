package server

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

// Expiry times are computed as Redis does: in unix milliseconds, rejecting
// whatever does not fit in an int64.

// expiryUnit says what the number given with an expiry option or command
// means.
type expiryUnit struct {
	seconds  bool // it counts seconds, not milliseconds
	relative bool // it counts from now, not from the epoch
}

var expiryUnits = map[string]expiryUnit{
	"ex":   {seconds: true, relative: true},
	"px":   {relative: true},
	"exat": {seconds: true},
	"pxat": {},
}

func invalidExpiry(name string) error {
	return fmt.Errorf("invalid expire time in '%s' command", name)
}

// millis converts n to a time in unix milliseconds, which is not positive if
// it lies at or before the epoch.
func (u expiryUnit) millis(name string, n int64) (int64, error) {
	if u.seconds {
		if n > math.MaxInt64/1000 || n < math.MinInt64/1000 {
			return 0, invalidExpiry(name)
		}
		n *= 1000
	}
	if u.relative {
		now := time.Now().UnixMilli()
		if n > math.MaxInt64-now {
			return 0, invalidExpiry(name)
		}
		n += now
	}
	return n, nil
}

// expiryTime parses the time given to a command that sets a value or changes
// it, which must be positive. option is ex, px, exat or pxat.
func expiryTime(name, option string, arg []byte) (time.Time, error) {
	n, err := parseInt(arg)
	if err != nil {
		return time.Time{}, err
	}
	if n <= 0 {
		return time.Time{}, invalidExpiry(name)
	}
	ms, err := expiryUnits[option].millis(name, n)
	if err != nil {
		return time.Time{}, err
	}
	return time.UnixMilli(ms), nil
}

func cmdSetEx(s *Server, w *resp.Writer, args [][]byte) { s.setEx(w, args, "setex", "ex") }

func cmdPSetEx(s *Server, w *resp.Writer, args [][]byte) { s.setEx(w, args, "psetex", "px") }

// setEx implements SETEX and PSETEX key time value.
func (s *Server) setEx(w *resp.Writer, args [][]byte, name, option string) {
	at, err := expiryTime(name, option, args[2])
	if err != nil {
		dbError(w, err)
		return
	}
	s.setExpiring(w, args[1], args[3], at)
}

// cmdGetEx implements GETEX key [EX seconds | PX milliseconds | EXAT time |
// PXAT time-ms | PERSIST].
func cmdGetEx(s *Server, w *resp.Writer, args [][]byte) {
	var option string
	var arg []byte
	for i := 2; i < len(args); i++ {
		opt := strings.ToLower(string(args[i]))
		if option != "" && option != opt {
			dbError(w, errSyntax)
			return
		}
		switch _, timed := expiryUnits[opt]; {
		case opt == "persist":
		case timed && i+1 < len(args):
			i++
			arg = args[i]
		default:
			dbError(w, errSyntax)
			return
		}
		option = opt
	}
	if option == "" {
		cmdGet(s, w, args)
		return
	}
	key := args[1]
	var value []byte
	var found bool
	err := s.modify(key, func(cur current, tx *taukv.Tx) error {
		value, found = cur.value, cur.found
		if !found {
			return nil // the time is not even looked at
		}
		if option == "persist" {
			if !cur.expireAt.IsZero() {
				tx.Put(key, cur.value)
			}
			return nil
		}
		at, err := expiryTime("getex", option, arg)
		if err != nil {
			return err
		}
		expireOrDelete(tx, key, cur.value, at.UnixMilli())
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	replyValue(w, value, found)
}

// expireOrDelete makes key, which holds value, expire at ms, deleting it at
// once if that time has come.
func expireOrDelete(tx *taukv.Tx, key, value []byte, ms int64) {
	if ms <= tx.Now().UnixMilli() {
		tx.Delete(key)
		return
	}
	tx.PutWithExpiry(key, value, time.UnixMilli(ms))
}

func cmdExpire(s *Server, w *resp.Writer, args [][]byte) {
	s.expire(w, args, "expire", expiryUnits["ex"])
}

func cmdPExpire(s *Server, w *resp.Writer, args [][]byte) {
	s.expire(w, args, "pexpire", expiryUnits["px"])
}

func cmdExpireAt(s *Server, w *resp.Writer, args [][]byte) {
	s.expire(w, args, "expireat", expiryUnits["exat"])
}

func cmdPExpireAt(s *Server, w *resp.Writer, args [][]byte) {
	s.expire(w, args, "pexpireat", expiryUnits["pxat"])
}

type expireOptions struct {
	nx, xx bool // only if the key has no expiry, or has one
	gt, lt bool // only if the new time is later, or earlier
}

func parseExpireOptions(args [][]byte) (o expireOptions, err error) {
	for _, a := range args {
		switch strings.ToLower(string(a)) {
		case "nx":
			o.nx = true
		case "xx":
			o.xx = true
		case "gt":
			o.gt = true
		case "lt":
			o.lt = true
		default:
			//lint:ignore ST1005 the message is Redis's
			return o, fmt.Errorf("Unsupported option %s", a)
		}
	}
	switch {
	case o.nx && (o.xx || o.gt || o.lt):
		err = errors.New("NX and XX, GT or LT options at the same time are not compatible")
	case o.gt && o.lt:
		err = errors.New("GT and LT options at the same time are not compatible")
	}
	return o, err
}

// allows reports whether the expiry of a key may change from old to ms. A key
// with no expiry counts as living forever.
func (o expireOptions) allows(old time.Time, ms int64) bool {
	if old.IsZero() {
		return !o.xx && !o.gt
	}
	return !o.nx && (!o.gt || ms > old.UnixMilli()) && (!o.lt || ms < old.UnixMilli())
}

// expire implements EXPIRE and its variants: key time [NX | XX | GT | LT].
// The engine stores the expiry with the value, so the value is rewritten.
func (s *Server) expire(w *resp.Writer, args [][]byte, name string, unit expiryUnit) {
	o, err := parseExpireOptions(args[3:])
	if err != nil {
		dbError(w, err)
		return
	}
	n, err := parseInt(args[2])
	if err == nil {
		n, err = unit.millis(name, n)
	}
	if err != nil {
		dbError(w, err)
		return
	}
	key := args[1]
	var set bool
	err = s.modify(key, func(cur current, tx *taukv.Tx) error {
		if cur.found && o.allows(cur.expireAt, n) {
			expireOrDelete(tx, key, cur.value, n)
			set = true
		}
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(int64(boolInt(set)))
}

func cmdPersist(s *Server, w *resp.Writer, args [][]byte) {
	var removed bool
	err := s.modify(args[1], func(cur current, tx *taukv.Tx) error {
		if !cur.expireAt.IsZero() {
			tx.Put(args[1], cur.value)
			removed = true
		}
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(int64(boolInt(removed)))
}

// Replies of TTL and its variants for a key that is missing, or does not
// expire.
const (
	ttlMissing = -2
	ttlNone    = -1
)

// replyExpiry replies with what of makes of the time at which key expires.
func (s *Server) replyExpiry(w *resp.Writer, key []byte, of func(ms int64) int64) {
	_, at, err := s.db.GetWithExpiry(key)
	switch {
	case errors.Is(err, taukv.ErrNotFound):
		w.Int(ttlMissing)
	case err != nil:
		dbError(w, err)
	case at.IsZero():
		w.Int(ttlNone)
	default:
		w.Int(of(at.UnixMilli()))
	}
}

// remaining returns how many milliseconds are left until ms.
func remaining(ms int64) int64 { return max(ms-time.Now().UnixMilli(), 0) }

// roundSeconds converts milliseconds to the nearest number of seconds.
func roundSeconds(ms int64) int64 { return ms/1000 + (ms%1000+500)/1000 }

func cmdTTL(s *Server, w *resp.Writer, args [][]byte) {
	s.replyExpiry(w, args[1], func(ms int64) int64 { return roundSeconds(remaining(ms)) })
}

func cmdPTTL(s *Server, w *resp.Writer, args [][]byte) {
	s.replyExpiry(w, args[1], remaining)
}

func cmdExpireTime(s *Server, w *resp.Writer, args [][]byte) {
	s.replyExpiry(w, args[1], roundSeconds)
}

func cmdPExpireTime(s *Server, w *resp.Writer, args [][]byte) {
	s.replyExpiry(w, args[1], func(ms int64) int64 { return ms })
}
