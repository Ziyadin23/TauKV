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
	"strconv"
)

// Limits on request size.
const (
	MaxArgs      = 1 << 20   // arguments per command
	MaxBulkLen   = 512 << 20 // bytes per argument
	MaxInlineLen = 64 << 10  // bytes per inline command line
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
	br *bufio.Reader
}

// NewReader returns a Reader with a 64 KiB buffer.
func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, 64<<10)}
}

// Buffered returns the number of bytes already read from the connection but
// not yet parsed. Zero means the client is waiting for replies.
func (r *Reader) Buffered() int { return r.br.Buffered() }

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
		if !ok || n > MaxArgs {
			return nil, protoErr("invalid multibulk length")
		}
		if n <= 0 {
			continue // "*0" and "*-1" carry no command
		}
		args := make([][]byte, n)
		for i := range args {
			if args[i], err = r.readBulk(); err != nil {
				if errors.Is(err, io.EOF) {
					err = io.ErrUnexpectedEOF // the command was cut short
				}
				return nil, err
			}
		}
		return args, nil
	}
}

func (r *Reader) readBulk() ([]byte, error) {
	line, err := r.readLine(32)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '$' {
		return nil, protoErr("expected '$', got '%s'", printable(line))
	}
	n, ok := parseInt(line[1:])
	if !ok || n < 0 || n > MaxBulkLen {
		return nil, protoErr("invalid bulk length")
	}
	buf := make([]byte, n+2)
	if _, err := io.ReadFull(r.br, buf); err != nil {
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
