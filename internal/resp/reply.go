package resp

import (
	"errors"
	"fmt"
	"io"
)

// Reply is a decoded server reply, used by clients and tests.
type Reply struct {
	Type  byte // '+', '-', ':', '$' or '*'
	Str   string
	Int   int64
	Null  bool
	Array []Reply
}

func (r Reply) String() string {
	switch r.Type {
	case '+':
		return r.Str
	case '-':
		return "ERR(" + r.Str + ")"
	case ':':
		return fmt.Sprint(r.Int)
	case '$':
		if r.Null {
			return "(nil)"
		}
		return fmt.Sprintf("%q", r.Str)
	case '*':
		if r.Null {
			return "(nil array)"
		}
		return fmt.Sprint(r.Array)
	}
	return "?"
}

// ReadReply reads one reply.
func (r *Reader) ReadReply() (Reply, error) {
	line, err := r.readLine(MaxInlineLen)
	if err != nil {
		return Reply{}, err
	}
	if len(line) == 0 {
		return Reply{}, protoErr("empty reply line")
	}
	rep := Reply{Type: line[0]}
	switch line[0] {
	case '+', '-':
		rep.Str = string(line[1:])
	case ':':
		n, ok := parseInt(line[1:])
		if !ok {
			return Reply{}, protoErr("bad integer reply")
		}
		rep.Int = n
	case '$':
		n, ok := parseInt(line[1:])
		if !ok || n < -1 || n > MaxBulkLen {
			return Reply{}, protoErr("bad bulk length")
		}
		if n == -1 {
			rep.Null = true
			break
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r.br, buf); err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return Reply{}, err
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			return Reply{}, protoErr("bulk reply not terminated by CRLF")
		}
		rep.Str = string(buf[:n])
	case '*':
		n, ok := parseInt(line[1:])
		if !ok || n < -1 || n > MaxArgs {
			return Reply{}, protoErr("bad array length")
		}
		if n == -1 {
			rep.Null = true
			break
		}
		rep.Array = make([]Reply, n)
		for i := range rep.Array {
			if rep.Array[i], err = r.ReadReply(); err != nil {
				return Reply{}, err
			}
		}
	default:
		return Reply{}, protoErr("unknown reply type %q", line[0])
	}
	return rep, nil
}

// AppendCommand appends args encoded as a RESP array of bulk strings.
func AppendCommand(dst []byte, args ...string) []byte {
	dst = fmt.Appendf(dst, "*%d\r\n", len(args))
	for _, a := range args {
		dst = fmt.Appendf(dst, "$%d\r\n%s\r\n", len(a), a)
	}
	return dst
}
