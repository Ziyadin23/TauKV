package server

import (
	"bytes"
	"errors"
	"strings"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

var errNoSuchKey = errors.New("no such key")

// cmdUnlink implements UNLINK key [key ...].
func cmdUnlink(s *Server, w *resp.Writer, args [][]byte) {
	n, err := s.del(args[1:])
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(n)
}

// cmdRename implements RENAME key newkey.
func cmdRename(s *Server, w *resp.Writer, args [][]byte) {
	key, newkey := args[1], args[2]
	err := s.db.Update(func(tx *taukv.Tx) error {
		val, expireAt, err := tx.GetWithExpiry(key)
		if errors.Is(err, taukv.ErrNotFound) {
			return errNoSuchKey
		}
		if err != nil {
			return err
		}
		if bytes.Equal(key, newkey) {
			return nil
		}
		tx.PutWithExpiry(newkey, val, expireAt)
		tx.Delete(key)
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	w.SimpleString("OK")
}

// cmdRenameNX implements RENAMENX key newkey.
func cmdRenameNX(s *Server, w *resp.Writer, args [][]byte) {
	key, newkey := args[1], args[2]
	var renamed bool
	err := s.db.Update(func(tx *taukv.Tx) error {
		val, expireAt, err := tx.GetWithExpiry(key)
		if errors.Is(err, taukv.ErrNotFound) {
			return errNoSuchKey
		}
		if err != nil {
			return err
		}
		if bytes.Equal(key, newkey) {
			return nil
		}
		_, exists, err := lookup(tx, newkey)
		if err != nil {
			return err
		}
		if exists {
			return nil
		}
		tx.PutWithExpiry(newkey, val, expireAt)
		tx.Delete(key)
		renamed = true
		return nil
	})
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(int64(boolInt(renamed)))
}

// cmdKeys implements KEYS pattern. Keys are returned in ascending sorted order
// from a consistent snapshot.
func cmdKeys(s *Server, w *resp.Writer, args [][]byte) {
	pattern := args[1]
	it := s.db.Scan(nil, nil)
	defer it.Close()

	var keys [][]byte
	for it.Next() {
		if matchGlob(pattern, it.Key()) {
			keys = append(keys, bytes.Clone(it.Key()))
		}
	}
	if err := it.Err(); err != nil {
		dbError(w, err)
		return
	}
	w.ArrayHeader(len(keys))
	for _, k := range keys {
		w.Bulk(k)
	}
}

// cmdType implements TYPE key. TauKV stores string values only, so existing
// keys report "string" and missing or expired keys report "none".
func cmdType(s *Server, w *resp.Writer, args [][]byte) {
	_, err := s.db.Get(args[1])
	switch {
	case errors.Is(err, taukv.ErrNotFound):
		w.SimpleString("none")
	case err != nil:
		dbError(w, err)
	default:
		w.SimpleString("string")
	}
}

// cmdFlushDB implements FLUSHDB [ASYNC | SYNC] and FLUSHALL [ASYNC | SYNC].
// TauKV has a single database, so both commands delete all keys, and both wait
// until they are gone, whatever the mode.
func cmdFlushDB(s *Server, w *resp.Writer, args [][]byte) {
	switch len(args) {
	case 1:
	case 2:
		mode := strings.ToLower(string(args[1]))
		if mode != "async" && mode != "sync" {
			dbError(w, errSyntax)
			return
		}
	default:
		dbError(w, errSyntax)
		return
	}

	if err := s.db.Clear(); err != nil {
		dbError(w, err)
		return
	}
	w.SimpleString("OK")
}
