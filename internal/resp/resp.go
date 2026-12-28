// Package resp implements the Redis serialization protocol, version 2.
//
// Requests are arrays of bulk strings (or inline commands, as typed in
// telnet); replies are simple strings, errors, integers, bulk strings and
// arrays.
package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
)

// Limits on request size.
const (
	MaxArgs      = 1 << 20   // arguments per command
	MaxBulkLen   = 512 << 20 // bytes per argument
	MaxInlineLen = 64 << 10  // bytes per inline command line

	// MaxCommandBytes limits the combined size of all arguments of one
	// command. It equals MaxBulkLen: no single argument may exceed it, and
	// the server's own value limit is far lower.
	MaxCommandBytes = MaxBulkLen
)

// Sizes used when reading arguments whose declared length may be a lie.
const (
	maxArgsPrealloc = 1024     // argument slots allocated before any arrive
	smallBulkLen    = 64 << 10 // bulks up to this size are read in one piece
	bulkChunk       = 1 << 20  // larger bulks grow by at most this much per read
)

// ProtocolError reports malformed input. The connection should be closed
// after replying with it.
type ProtocolError struct{ Msg string }

func (e *ProtocolError) Error() string { return "Protocol error: " + e.Msg }

func protoErr(format string, args ...any) error {
	return &ProtocolError{Msg: fmt.Sprintf(format, args...)}
}

// Reader reads commands from a connection.
type Reader struct {
	br      *bufio.Reader
	maxArgs int64 // arguments per command
	maxBulk int64 // bytes per argument
}

// NewReader returns a Reader with a 64 KiB buffer.
func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, 64<<10), maxArgs: MaxArgs, maxBulk: MaxBulkLen}
}

// SetLimits changes how many arguments a command may have, and how long each
// may be, from MaxArgs and MaxBulkLen. They apply to the commands not yet read.
// Inline commands are limited by MaxInlineLen only.
func (r *Reader) SetLimits(maxArgs, maxBulk int64) {
	r.maxArgs, r.maxBulk = maxArgs, maxBulk
}

// Buffered returns the number of bytes already read from the connection but
// not yet parsed. Zero means the client is waiting for replies.
func (r *Reader) Buffered() int { return r.br.Buffered() }

// CommandBuffered reports whether the bytes already read from the connection
// contain a complete command, so that ReadCommand would return without
// waiting for the network. Blank lines and empty arrays carry no command and
// are looked past. Malformed input counts as complete, since ReadCommand
// reports its error at once. Zero buffered bytes, a blank line or a partial
// command mean the client is waiting for replies.
func (r *Reader) CommandBuffered() bool {
	buf, _ := r.br.Peek(r.br.Buffered())
	budget := int64(MaxCommandBytes)
	for len(buf) > 0 {
		nl := bytes.IndexByte(buf, '\n')
		if buf[0] != '*' {
			// Inline command.
			if nl < 0 {
				return len(buf) >= MaxInlineLen
			}
			if nl+1 > MaxInlineLen || len(bytes.Trim(buf[:nl], " \t\r")) > 0 {
				return true
			}
			buf = buf[nl+1:] // blank line
			continue
		}
		n, rest, ok, done := bufferedHeader(buf, nl, '*')
		if !done {
			return false
		}
		if !ok || n > r.maxArgs {
			return true
		}
		buf = rest
		if n <= 0 {
			continue // "*0" and "*-1" carry no command
		}
		for ; n > 0; n-- {
			nl := bytes.IndexByte(buf, '\n')
			size, rest, ok, done := bufferedHeader(buf, nl, '$')
			if !done {
				return false
			}
			if !ok || size > r.maxBulk || size > budget {
				return true
			}
			if int64(len(rest)) < size+2 {
				return false
			}
			if rest[size] != '\r' || rest[size+1] != '\n' {
				return true
			}
			budget -= size
			buf = rest[size+2:]
		}
		return true
	}
	return false
}

// bufferedHeader parses an array or bulk header at the start of buf, whose
// first newline is at nl. done is false if the line is incomplete; ok is
// false if it is malformed.
func bufferedHeader(buf []byte, nl int, prefix byte) (n int64, rest []byte, ok, done bool) {
	if nl < 0 {
		return 0, nil, false, false
	}
	if nl > 33 || nl == 0 || buf[nl-1] != '\r' || buf[0] != prefix {
		return 0, nil, false, true
	}
	n, ok = parseInt(buf[1 : nl-1])
	if prefix == '$' && n < 0 {
		ok = false
	}
	return n, buf[nl+1:], ok, true
}

// readLine reads a line terminated by \r\n and returns it without the
// terminator. Lines longer than max are rejected.
func (r *Reader) readLine(max int) ([]byte, error) {
	line, err := r.br.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return nil, protoErr("line too long")
	}
	if err != nil {
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if len(line) > max+2 {
		return nil, protoErr("line too long")
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return nil, protoErr("expected CRLF line terminator")
	}
	return line[:len(line)-2], nil
}

// parseInt parses a decimal integer as used in RESP headers.
func parseInt(b []byte) (int64, bool) {
	if len(b) == 0 || len(b) > 20 {
		return 0, false
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	return n, err == nil
}

// ReadCommand reads one command and returns its arguments. Empty inline
// lines are skipped. The returned slices are owned by the caller.
func (r *Reader) ReadCommand() ([][]byte, error) {
	for {
		b, err := r.br.Peek(1)
		if err != nil {
			return nil, err
		}
		if b[0] != '*' {
			args, err := r.readInline()
			if err != nil || len(args) > 0 {
				return args, err
			}
			continue // blank line
		}
		line, err := r.readLine(32)
		if err != nil {
			return nil, err
		}
		n, ok := parseInt(line[1:])
		if !ok || n > r.maxArgs {
			return nil, protoErr("invalid multibulk length")
		}
		if n <= 0 {
			continue // "*0" and "*-1" carry no command
		}
		// The declared count is untrusted: grow args as arguments arrive.
		args := make([][]byte, 0, min(n, maxArgsPrealloc))
		budget := int64(MaxCommandBytes)
		for i := int64(0); i < n; i++ {
			arg, err := r.readBulk(budget)
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = io.ErrUnexpectedEOF // the command was cut short
				}
				return nil, err
			}
			budget -= int64(len(arg))
			args = append(args, arg)
		}
		return args, nil
	}
}

// readBulk reads one bulk string of at most budget bytes.
func (r *Reader) readBulk(budget int64) ([]byte, error) {
	line, err := r.readLine(32)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '$' {
		return nil, protoErr("expected '$', got '%s'", printable(line))
	}
	n, ok := parseInt(line[1:])
	if !ok || n < 0 || n > r.maxBulk {
		return nil, protoErr("invalid bulk length")
	}
	if n > budget {
		return nil, protoErr("command too large")
	}
	buf, err := r.readFull(int(n) + 2)
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if buf[n] != '\r' || buf[n+1] != '\n' {
		return nil, protoErr("bulk string not terminated by CRLF")
	}
	return buf[:n:n], nil
}

// readFull reads exactly n bytes. For large n it grows the buffer as data
// arrives, so a client that declares a huge size and sends nothing cannot
// make the server allocate it.
func (r *Reader) readFull(n int) ([]byte, error) {
	if n <= smallBulkLen {
		buf := make([]byte, n)
		_, err := io.ReadFull(r.br, buf)
		return buf, err
	}
	buf := make([]byte, 0, smallBulkLen)
	for len(buf) < n {
		step := min(n-len(buf), bulkChunk)
		buf = slices.Grow(buf, step)
		old := len(buf)
		got, err := io.ReadFull(r.br, buf[old:old+step])
		buf = buf[:old+got]
		if err != nil {
			return nil, err
		}
	}
	return buf, nil
}

// readInline parses a space-separated command line. Double-quoted arguments
// with backslash escapes are supported, like redis-cli input.
func (r *Reader) readInline() ([][]byte, error) {
	line, err := r.br.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) || len(line) > MaxInlineLen {
		return nil, protoErr("too big inline request")
	}
	if err != nil {
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	line = bytes.TrimRight(line, "\r\n")
	return splitInline(line)
}

func splitInline(line []byte) ([][]byte, error) {
	var args [][]byte
	i := 0
	for {
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i == len(line) {
			return args, nil
		}
		var arg []byte
		switch line[i] {
		case '"', '\'':
			quote := line[i]
			i++
			closed := false
			for i < len(line) {
				c := line[i]
				if c == '\\' && quote == '"' && i+1 < len(line) {
					i++
					switch e := line[i]; e {
					case 'n':
						arg = append(arg, '\n')
					case 'r':
						arg = append(arg, '\r')
					case 't':
						arg = append(arg, '\t')
					case 'x':
						if i+2 < len(line) {
							if v, err := strconv.ParseUint(string(line[i+1:i+3]), 16, 8); err == nil {
								arg = append(arg, byte(v))
								i += 2
								break
							}
						}
						arg = append(arg, 'x')
					default:
						arg = append(arg, e)
					}
					i++
					continue
				}
				if c == quote {
					closed = true
					i++
					break
				}
				arg = append(arg, c)
				i++
			}
			if !closed || (i < len(line) && line[i] != ' ' && line[i] != '\t') {
				return nil, protoErr("unbalanced quotes in request")
			}
		default:
			start := i
			for i < len(line) && line[i] != ' ' && line[i] != '\t' {
				i++
			}
			arg = append([]byte(nil), line[start:i]...)
		}
		if arg == nil {
			arg = []byte{}
		}
		args = append(args, arg)
	}
}

func printable(b []byte) string {
	if len(b) > 16 {
		b = b[:16]
	}
	return strconv.Quote(string(b))
}

// Writer buffers replies. Call Flush to send them.
type Writer struct {
	bw  *bufio.Writer
	num []byte
}

// NewWriter returns a Writer with a 64 KiB buffer.
func NewWriter(w io.Writer) *Writer {
	return &Writer{bw: bufio.NewWriterSize(w, 64<<10)}
}

func (w *Writer) line(prefix byte, s string) {
	w.bw.WriteByte(prefix)
	w.bw.WriteString(s)
	w.bw.WriteString("\r\n")
}

func (w *Writer) header(prefix byte, n int64) {
	w.num = strconv.AppendInt(append(w.num[:0], prefix), n, 10)
	w.num = append(w.num, '\r', '\n')
	w.bw.Write(w.num)
}

// SimpleString writes +s. s must not contain CR or LF.
func (w *Writer) SimpleString(s string) { w.line('+', s) }

// Error writes -msg. CR and LF in msg are replaced by spaces.
func (w *Writer) Error(msg string) {
	w.line('-', string(bytes.Map(func(r rune) rune {
		if r == '\r' || r == '\n' {
			return ' '
		}
		return r
	}, []byte(msg))))
}

// Int writes :n.
func (w *Writer) Int(n int64) { w.header(':', n) }

// Bulk writes a bulk string.
func (w *Writer) Bulk(b []byte) {
	w.header('$', int64(len(b)))
	w.bw.Write(b)
	w.bw.WriteString("\r\n")
}

// BulkString writes a bulk string.
func (w *Writer) BulkString(s string) {
	w.header('$', int64(len(s)))
	w.bw.WriteString(s)
	w.bw.WriteString("\r\n")
}

// Null writes the null bulk string ($-1).
func (w *Writer) Null() { w.bw.WriteString("$-1\r\n") }

// ArrayHeader starts an array of n elements.
func (w *Writer) ArrayHeader(n int) { w.header('*', int64(n)) }

// Flush sends buffered replies.
func (w *Writer) Flush() error { return w.bw.Flush() }

// Buffered returns the number of bytes waiting to be flushed.
func (w *Writer) Buffered() int { return w.bw.Buffered() }
