package server

import (
	"errors"
	"strings"
	"time"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

var errSyntax = errors.New("syntax error")

// getter is the read side of a database or of a transaction on it.
type getter interface {
	Get(key []byte) ([]byte, error)
}

// lookup returns the value of key and whether it exists.
func lookup(g getter, key []byte) ([]byte, bool, error) {
	v, err := g.Get(key)
	if errors.Is(err, taukv.ErrNotFound) {
		return nil, false, nil
	}
	return v, err == nil, err
}

// current is what a key holds when a command changes it.
type current struct {
	value    []byte
	expireAt time.Time // zero for none
	found    bool
}

// modify makes a read-modify-write of one key atomic: fn inspects the current
// value and writes through tx, inside one engine update (D34). An error from
// fn abandons the writes. A write that is to keep the expiry of the key must
// pass cur.expireAt to tx.PutWithExpiry: tx.Put clears it.
func (s *Server) modify(key []byte, fn func(cur current, tx *taukv.Tx) error) error {
	return s.db.Update(func(tx *taukv.Tx) error {
		v, at, err := tx.GetWithExpiry(key)
		if errors.Is(err, taukv.ErrNotFound) {
			return fn(current{}, tx)
		}
		if err != nil {
			return err
		}
		return fn(current{v, at, true}, tx)
	})
}

// replyValue writes v, or the null reply if the key did not exist.
func replyValue(w *resp.Writer, v []byte, found bool) {
	if found {
		w.Bulk(v)
	} else {
		w.Null()
	}
}

type setOptions struct {
	nx, xx  bool      // set only if the key is absent, or present
	get     bool      // reply with the previous value
	keepTTL bool      // keep the expiry of the previous value
	expire  time.Time // when the new value expires, zero for never
}

// blind reports whether o is an unconditional write that replies OK without
// reading the key first.
func (o setOptions) blind() bool {
	return !o.nx && !o.xx && !o.get && !o.keepTTL
}

// parseSetOptions parses the arguments after SET key value. As in Redis, a
// syntax error is reported before a bad expiry time, and of a repeated expiry
// option only the last counts.
func parseSetOptions(args [][]byte) (o setOptions, err error) {
	var unit string // the expiry option given, if any
	var expiry []byte
	for i := 0; i < len(args); i++ {
		switch opt := strings.ToLower(string(args[i])); opt {
		case "nx":
			if o.xx {
				return o, errSyntax
			}
			o.nx = true
		case "xx":
			if o.nx {
				return o, errSyntax
			}
			o.xx = true
		case "get":
			o.get = true
		case "keepttl":
			if unit != "" {
				return o, errSyntax
			}
			o.keepTTL = true
		case "ex", "px", "exat", "pxat":
			if i++; i == len(args) || o.keepTTL || (unit != "" && unit != opt) {
				return o, errSyntax
			}
			unit, expiry = opt, args[i]
		default:
			return o, errSyntax
		}
	}
	if unit != "" {
		o.expire, err = expiryTime("set", unit, expiry)
	}
	return o, err
}

// setWithOptions writes value unless o forbids it. It returns the previous
// value, whether there was one and whether value was written.
func (s *Server) setWithOptions(key, value []byte, o setOptions) (old []byte, found, written bool, err error) {
	err = s.modify(key, func(cur current, tx *taukv.Tx) error {
		old, found = cur.value, cur.found
		if (o.nx && cur.found) || (o.xx && !cur.found) {
			return nil
		}
		expire := o.expire
		if o.keepTTL {
			expire = cur.expireAt
		}
		tx.PutWithExpiry(key, value, expire)
		written = true
		return nil
	})
	return old, found, written, err
}

// cmdSet implements SET key value [NX | XX] [GET]
// [EX seconds | PX milliseconds | EXAT time | PXAT time-ms | KEEPTTL].
func cmdSet(s *Server, w *resp.Writer, args [][]byte) {
	if len(args) == 3 {
		if err := s.db.Put(args[1], args[2]); err != nil {
			dbError(w, err)
			return
		}
		w.SimpleString("OK")
		return
	}
	o, err := parseSetOptions(args[3:])
	if err != nil {
		dbError(w, err)
		return
	}
	if o.blind() {
		// Nothing to read first.
		s.setExpiring(w, args[1], args[2], o.expire)
		return
	}
	old, found, written, err := s.setWithOptions(args[1], args[2], o)
	switch {
	case err != nil:
		dbError(w, err)
	case o.get:
		replyValue(w, old, found)
	case written:
		w.SimpleString("OK")
	default:
		w.Null()
	}
}

// setExpiring writes value to expire at expire and replies OK.
func (s *Server) setExpiring(w *resp.Writer, key, value []byte, expire time.Time) {
	if err := s.db.PutWithExpiry(key, value, expire); err != nil {
		dbError(w, err)
		return
	}
	w.SimpleString("OK")
}

func cmdSetNX(s *Server, w *resp.Writer, args [][]byte) {
	_, _, written, err := s.setWithOptions(args[1], args[2], setOptions{nx: true})
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(int64(boolInt(written)))
}

func cmdGetSet(s *Server, w *resp.Writer, args [][]byte) {
	old, found, _, err := s.setWithOptions(args[1], args[2], setOptions{})
	if err != nil {
		dbError(w, err)
		return
	}
	replyValue(w, old, found)
}

func cmdGetDel(s *Server, w *resp.Writer, args [][]byte) {
	var old []byte
	var found bool
	err := s.modify(args[1], func(cur current, tx *taukv.Tx) error {
		old, found = cur.value, cur.found
		if cur.found {
			tx.Delete(args[1])
		}
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	replyValue(w, old, found)
}
