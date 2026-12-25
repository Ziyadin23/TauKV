package server

import (
	"errors"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

var (
	// The message is Redis's; here the limit is taukv.MaxValueSize.
	errTooLong = errors.New("string exceeds maximum allowed size (proto-max-bulk-len)")
	errOffset  = errors.New("offset is out of range")
)

func cmdAppend(s *Server, w *resp.Writer, args [][]byte) {
	var length int
	err := s.modify(args[1], func(cur current, tx *taukv.Tx) error {
		if len(args[2]) > taukv.MaxValueSize-len(cur.value) {
			return errTooLong
		}
		value := append(cur.value, args[2]...) // cur.value is our own copy
		tx.PutWithExpiry(args[1], value, cur.expireAt)
		length = len(value)
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(int64(length))
}

func cmdStrlen(s *Server, w *resp.Writer, args [][]byte) {
	v, _, err := lookup(s.db, args[1])
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(int64(len(v)))
}

// cmdGetRange implements GETRANGE key start end. Both ends are inclusive and
// negative offsets count from the end of the value.
func cmdGetRange(s *Server, w *resp.Writer, args [][]byte) {
	start, err := parseInt(args[2])
	if err != nil {
		dbError(w, err)
		return
	}
	end, err := parseInt(args[3])
	if err != nil {
		dbError(w, err)
		return
	}
	v, _, err := lookup(s.db, args[1])
	if err != nil {
		dbError(w, err)
		return
	}
	n := int64(len(v))
	if start < 0 && end < 0 && start > end {
		w.BulkString("")
		return
	}
	if start < 0 {
		start = max(n+start, 0)
	}
	if end < 0 {
		end = max(n+end, 0)
	}
	end = min(end, n-1)
	if start > end {
		w.BulkString("")
		return
	}
	w.Bulk(v[start : end+1])
}

// cmdSetRange implements SETRANGE key offset value, padding the value with
// zero bytes up to offset.
func cmdSetRange(s *Server, w *resp.Writer, args [][]byte) {
	offset, err := parseInt(args[2])
	if err == nil && offset < 0 {
		err = errOffset
	}
	if err != nil {
		dbError(w, err)
		return
	}
	patch := args[3]
	var length int
	err = s.modify(args[1], func(cur current, tx *taukv.Tx) error {
		length = len(cur.value)
		if len(patch) == 0 {
			return nil // nothing is written, not even the padding
		}
		if offset > int64(taukv.MaxValueSize-len(patch)) {
			return errTooLong
		}
		length = max(length, int(offset)+len(patch))
		value := make([]byte, length)
		copy(value, cur.value)
		copy(value[offset:], patch)
		tx.PutWithExpiry(args[1], value, cur.expireAt)
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(int64(length))
}

// cmdMSetNX sets all the pairs, or none of them if any key exists.
func cmdMSetNX(s *Server, w *resp.Writer, args [][]byte) {
	if len(args)%2 != 1 {
		w.Error("ERR wrong number of arguments for 'msetnx' command")
		return
	}
	written, err := s.msetNX(args[1:])
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(int64(boolInt(written)))
}

func (s *Server) msetNX(pairs [][]byte) (written bool, err error) {
	err = s.db.Update(func(tx *taukv.Tx) error {
		for i := 0; i < len(pairs); i += 2 {
			if _, found, err := lookup(tx, pairs[i]); found || err != nil {
				return err
			}
		}
		for i := 0; i < len(pairs); i += 2 {
			tx.Put(pairs[i], pairs[i+1])
		}
		written = true
		return nil
	})
	return written && err == nil, err
}
