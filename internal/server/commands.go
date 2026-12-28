package server

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	taukv "github.com/Ziyadin23/TauKV"
	"github.com/Ziyadin23/TauKV/internal/resp"
)

type handlerFunc func(s *Server, w *resp.Writer, args [][]byte)

type command struct {
	// arity follows Redis: n > 0 means exactly n arguments (including the
	// command name), n < 0 means at least -n.
	arity int
	fn    handlerFunc
}

var commands map[string]command

func init() {
	commands = map[string]command{
		"ping":   {-1, cmdPing},
		"echo":   {2, cmdEcho},
		"get":    {2, cmdGet},
		"set":    {-3, cmdSet},
		"setnx":  {3, cmdSetNX},
		"getset": {3, cmdGetSet},
		"getdel": {2, cmdGetDel},
		"incr":   {2, cmdIncr},
		"decr":   {2, cmdDecr},
		"incrby": {3, cmdIncrBy},
		"decrby": {3, cmdDecrBy},

		"incrbyfloat": {3, cmdIncrByFloat},
		"append":      {3, cmdAppend},
		"strlen":      {2, cmdStrlen},
		"getrange":    {4, cmdGetRange},
		"setrange":    {4, cmdSetRange},
		"msetnx":      {-3, cmdMSetNX},
		"setex":       {4, cmdSetEx},
		"psetex":      {4, cmdPSetEx},
		"getex":       {-2, cmdGetEx},
		"expire":      {-3, cmdExpire},
		"pexpire":     {-3, cmdPExpire},
		"expireat":    {-3, cmdExpireAt},
		"pexpireat":   {-3, cmdPExpireAt},
		"ttl":         {2, cmdTTL},
		"pttl":        {2, cmdPTTL},
		"expiretime":  {2, cmdExpireTime},
		"pexpiretime": {2, cmdPExpireTime},
		"persist":     {2, cmdPersist},
		"del":         {-2, cmdDel},
		"unlink":      {-2, cmdUnlink},
		"exists":      {-2, cmdExists},
		"rename":      {3, cmdRename},
		"renamenx":    {3, cmdRenameNX},
		"keys":        {2, cmdKeys},
		"type":        {2, cmdType},
		"flushdb":     {-1, cmdFlushDB},
		"flushall":    {-1, cmdFlushDB},
		"mget":        {-2, cmdMGet},
		"mset":        {-3, cmdMSet},
		"dbsize":      {1, cmdDBSize},
		"info":        {-1, cmdInfo},
		"scan":        {-2, cmdScan},
		"select":      {2, cmdSelect},
		"command":     {-1, cmdCommand},
		"config":      {-2, cmdConfig},
		"auth":        {-2, cmdAuth},
	}
}

// exec runs one command and reports whether the connection should close.
func (s *Server) exec(w *resp.Writer, args [][]byte, authed *bool) (quit bool) {
	name := strings.ToLower(string(args[0]))
	if name == "quit" {
		w.SimpleString("OK")
		return true
	}
	cmd, ok := commands[name]
	if !ok {
		w.Error(fmt.Sprintf("ERR unknown command '%.64s', with args beginning with: %s", args[0], argPreview(args[1:])))
		return false
	}
	if (cmd.arity > 0 && len(args) != cmd.arity) || (cmd.arity < 0 && len(args) < -cmd.arity) {
		w.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", name))
		return false
	}
	// As in Redis, unknown commands and wrong arities are reported before
	// missing authentication: clients that open with HELLO rely on it to fall
	// back to AUTH.
	if !*authed && name != "auth" {
		w.Error(errNoAuth)
		return false
	}
	if name == "auth" {
		if s.authenticate(w, args) {
			*authed = true
		}
		return false
	}
	cmd.fn(s, w, args)
	return false
}

func argPreview(args [][]byte) string {
	var sb strings.Builder
	for i, a := range args {
		if i == 4 {
			break
		}
		fmt.Fprintf(&sb, "'%.32s' ", a)
	}
	return sb.String()
}

func dbError(w *resp.Writer, err error) {
	w.Error("ERR " + err.Error())
}

func cmdPing(s *Server, w *resp.Writer, args [][]byte) {
	switch len(args) {
	case 1:
		w.SimpleString("PONG")
	case 2:
		w.Bulk(args[1])
	default:
		w.Error("ERR wrong number of arguments for 'ping' command")
	}
}

func cmdEcho(s *Server, w *resp.Writer, args [][]byte) { w.Bulk(args[1]) }

func cmdGet(s *Server, w *resp.Writer, args [][]byte) {
	v, err := s.db.Get(args[1])
	switch {
	case errors.Is(err, taukv.ErrNotFound):
		w.Null()
	case err != nil:
		dbError(w, err)
	default:
		w.Bulk(v)
	}
}

// countExisting returns how many of keys exist; duplicates count each time.
func (s *Server) countExisting(keys [][]byte) (int64, error) {
	snap, err := s.db.NewSnapshot()
	if err != nil {
		return 0, err
	}
	defer snap.Close()
	var n int64
	for _, k := range keys {
		_, err := snap.Get(k)
		if err == nil {
			n++
		} else if !errors.Is(err, taukv.ErrNotFound) {
			return 0, err
		}
	}
	return n, nil
}

func cmdDel(s *Server, w *resp.Writer, args [][]byte) {
	n, err := s.del(args[1:])
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(n)
}

// del removes keys and returns how many of them existed.
func (s *Server) del(keys [][]byte) (n int64, err error) {
	err = s.db.Update(func(tx *taukv.Tx) error {
		for _, k := range keys {
			// A repeated key is found only once: tx sees its own deletes.
			_, found, err := lookup(tx, k)
			if err != nil {
				return err
			}
			if found {
				tx.Delete(k)
				n++
			}
		}
		return nil
	})
	return n, err
}

func cmdExists(s *Server, w *resp.Writer, args [][]byte) {
	n, err := s.countExisting(args[1:])
	if err != nil {
		dbError(w, err)
		return
	}
	w.Int(n)
}

func cmdMGet(s *Server, w *resp.Writer, args [][]byte) {
	snap, err := s.db.NewSnapshot()
	if err != nil {
		dbError(w, err)
		return
	}
	defer snap.Close()
	values := make([][]byte, len(args)-1)
	found := make([]bool, len(args)-1)
	for i, k := range args[1:] {
		v, err := snap.Get(k)
		if err != nil && !errors.Is(err, taukv.ErrNotFound) {
			dbError(w, err)
			return
		}
		values[i], found[i] = v, err == nil
	}
	w.ArrayHeader(len(values))
	for i, v := range values {
		if found[i] {
			w.Bulk(v)
		} else {
			w.Null()
		}
	}
}

func cmdMSet(s *Server, w *resp.Writer, args [][]byte) {
	if len(args)%2 != 1 {
		w.Error("ERR wrong number of arguments for 'mset' command")
		return
	}
	if err := s.mset(args[1:]); err != nil {
		dbError(w, err)
		return
	}
	w.SimpleString("OK")
}

// mset writes the key-value pairs as one batch.
func (s *Server) mset(pairs [][]byte) error {
	var b taukv.Batch
	for i := 0; i < len(pairs); i += 2 {
		b.Put(pairs[i], pairs[i+1])
	}
	return s.db.Write(&b)
}

// cmdDBSize counts keys with a full scan: an LSM tree does not know its
// exact key count without reading every key.
func cmdDBSize(s *Server, w *resp.Writer, args [][]byte) {
	it := s.db.Scan(nil, nil)
	defer it.Close()
	var n int64
	for it.Next() {
		n++
	}
	if err := it.Err(); err != nil {
		dbError(w, err)
		return
	}
	w.Int(n)
}

func cmdSelect(s *Server, w *resp.Writer, args [][]byte) {
	if string(args[1]) != "0" {
		w.Error("ERR DB index is out of range (TauKV has a single database)")
		return
	}
	w.SimpleString("OK")
}

// cmdCommand answers COMMAND and its subcommands with an empty list;
// redis-cli asks for command docs on startup and copes with no answer.
func cmdCommand(s *Server, w *resp.Writer, args [][]byte) {
	if len(args) > 1 && strings.EqualFold(string(args[1]), "count") {
		w.Int(int64(len(commands) + 1))
		return
	}
	w.ArrayHeader(0)
}

// configValues are the settings CONFIG GET reports; redis-benchmark asks
// for these two on startup. TauKV always writes a log, so "appendonly" is
// "yes", and it has no snapshotting, so "save" is empty.
var configValues = [][2]string{{"save", ""}, {"appendonly", "yes"}}

// cmdConfig implements CONFIG GET pattern [pattern ...]. Other subcommands
// are not supported.
func cmdConfig(s *Server, w *resp.Writer, args [][]byte) {
	if !strings.EqualFold(string(args[1]), "get") || len(args) < 3 {
		w.Error("ERR CONFIG subcommand not supported")
		return
	}
	var out []string
	for _, kv := range configValues {
		for _, p := range args[2:] {
			if matchGlob(bytes.ToLower(p), []byte(kv[0])) {
				out = append(out, kv[0], kv[1])
				break
			}
		}
	}
	w.ArrayHeader(len(out))
	for _, v := range out {
		w.BulkString(v)
	}
}

func cmdInfo(s *Server, w *resp.Writer, args [][]byte) {
	st := s.db.Stats()
	var sb strings.Builder
	line := func(k string, v any) { fmt.Fprintf(&sb, "%s:%v\r\n", k, v) }
	sb.WriteString("# Server\r\n")
	line("redis_version", "7.0.0")
	line("taukv_version", s.cfg.Version)
	line("process_id", os.Getpid())
	line("uptime_in_seconds", int64(time.Since(s.started).Seconds()))
	sb.WriteString("\r\n# Clients\r\n")
	line("connected_clients", s.connectedClients())
	line("maxclients", s.cfg.MaxClients)
	sb.WriteString("\r\n# Stats\r\n")
	line("total_connections_received", s.totalConns.Load())
	line("total_commands_processed", s.totalCmds.Load())
	line("rejected_connections", s.rejected.Load())
	sb.WriteString("\r\n# Storage\r\n")
	line("last_seq", st.LastSeq)
	line("memtable_bytes", st.MemtableBytes)
	line("flush_pending", boolInt(st.FlushPending))
	line("flushes", st.Flushes)
	line("compactions", st.Compactions)
	line("expiry_compactions", st.ExpiryCompactions)
	line("expired_keys_reclaimed", st.ExpiredKeysReclaimed)
	line("write_stalls", st.WriteStalls)
	line("user_bytes_written", st.UserBytes)
	line("wal_bytes_written", st.WALBytes)
	line("flush_bytes_written", st.FlushBytes)
	line("compaction_bytes_written", st.CompactionBytes)
	line("write_amplification", fmt.Sprintf("%.2f", st.WriteAmplification()))
	line("block_reads", st.BlockReads)
	line("block_cache_hits", st.CacheHits)
	line("block_cache_misses", st.CacheMisses)
	line("bloom_negatives", st.BloomNegatives)
	line("bloom_positives", st.BloomPositives)
	for level, ls := range st.Levels {
		line(fmt.Sprintf("level%d", level), fmt.Sprintf("files=%d,bytes=%d", ls.Files, ls.Bytes))
	}
	w.BulkString(sb.String())
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// cmdScan implements SCAN cursor [MATCH pattern] [COUNT count] [START key]
// [END key]. Keys are returned in sorted order. COUNT bounds the number of
// keys examined per call (default 10). START and END (TauKV extensions)
// restrict the scan to [START, END) and are honoured on the first call
// (cursor 0); later calls continue within the same range.
//
// Cursors are numeric, as clients such as redis-cli expect: the server keeps
// the resume position of each cursor it hands out (the 10000 most recent).
func cmdScan(s *Server, w *resp.Writer, args [][]byte) {
	cursor, err := strconv.ParseUint(string(args[1]), 10, 64)
	if err != nil {
		w.Error("ERR invalid cursor")
		return
	}
	var pattern, start, end []byte
	count := 10
	for i := 2; i < len(args); i += 2 {
		if i+1 >= len(args) {
			w.Error("ERR syntax error")
			return
		}
		val := args[i+1]
		switch strings.ToLower(string(args[i])) {
		case "match":
			pattern = val
		case "count":
			n, err := strconv.Atoi(string(val))
			if err != nil || n < 1 {
				w.Error("ERR value is not an integer or out of range")
				return
			}
			count = min(n, 100000)
		case "start":
			start = val
		case "end":
			end = val
		default:
			w.Error("ERR syntax error")
			return
		}
	}
	if cursor != 0 {
		st, ok := s.cursors.get(cursor)
		if !ok {
			w.Error("ERR invalid or expired cursor")
			return
		}
		start, end = st.next, st.end
	}

	it := s.db.Scan(start, end)
	defer it.Close()
	var keys [][]byte
	examined := 0
	for examined < count && it.Next() {
		examined++
		if pattern == nil || matchGlob(pattern, it.Key()) {
			keys = append(keys, bytes.Clone(it.Key()))
		}
	}
	var next uint64
	if examined == count && it.Next() {
		next = s.cursors.put(cursorState{next: bytes.Clone(it.Key()), end: bytes.Clone(end)})
	}
	if err := it.Err(); err != nil {
		dbError(w, err)
		return
	}
	w.ArrayHeader(2)
	w.BulkString(strconv.FormatUint(next, 10))
	w.ArrayHeader(len(keys))
	for _, k := range keys {
		w.Bulk(k)
	}
}

type cursorState struct {
	next []byte // first key not yet returned
	end  []byte // exclusive upper bound, nil for none
}

// cursorTable maps cursor ids to resume positions. A cursor stays valid
// (and may be reused) until it is evicted: the table holds at most max
// cursors and evicts the oldest first.
type cursorTable struct {
	mu    sync.Mutex
	max   int
	last  uint64
	m     map[uint64]cursorState
	order []uint64
}

func (t *cursorTable) put(st cursorState) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.m == nil {
		t.m = make(map[uint64]cursorState)
	}
	t.last++
	t.m[t.last] = st
	t.order = append(t.order, t.last)
	if len(t.order) > t.max {
		delete(t.m, t.order[0])
		t.order = t.order[1:]
	}
	return t.last
}

func (t *cursorTable) get(id uint64) (cursorState, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.m[id]
	return st, ok
}
