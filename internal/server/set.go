package server

import (
	"errors"
	"strings"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

var (
	errSyntax = errors.New("syntax error")
	errExpiry = errors.New("expiry options are not supported")
)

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

// modify makes a read-modify-write of one key atomic: fn inspects the current
// value and writes through tx, inside one engine update (D34). An error from
// fn abandons the writes.
func (s *Server) modify(key []byte, fn func(old []byte, found bool, tx *taukv.Tx) error) error {
	return s.db.Update(func(tx *taukv.Tx) error {
		old, found, err := lookup(tx, key)
		if err != nil {
			return err
		}
		return fn(old, found, tx)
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
	nx, xx bool // set only if the key is absent, or present
	get    bool // reply with the previous value
}

// parseSetOptions parses the arguments after SET key value. The expiry
// options are recognised so that they get an error of their own.
func parseSetOptions(args [][]byte) (o setOptions, err error) {
	expiry := false
	for i := 0; i < len(args); i++ {
		switch strings.ToLower(string(args[i])) {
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
			expiry = true
		case "ex", "px", "exat", "pxat":
			if i++; i == len(args) {
				return o, errSyntax
			}
			expiry = true
		default:
			return o, errSyntax
		}
	}
	if expiry {
		return o, errExpiry
	}
	return o, nil
}

// setWithOptions writes value unless o forbids it. It returns the previous
// value, whether there was one and whether value was written.
func (s *Server) setWithOptions(key, value []byte, o setOptions) (old []byte, found, written bool, err error) {
	err = s.modify(key, func(cur []byte, ok bool, tx *taukv.Tx) error {
		old, found = cur, ok
		if (o.nx && ok) || (o.xx && !ok) {
			return nil
		}
		tx.Put(key, value)
		written = true
		return nil
	})
	return old, found, written, err
}

// cmdSet implements SET key value [NX | XX] [GET].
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
	err := s.modify(args[1], func(cur []byte, ok bool, tx *taukv.Tx) error {
		old, found = cur, ok
		if ok {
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
