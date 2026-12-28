package resp

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func readAll(t *testing.T, input string) ([][]string, error) {
	t.Helper()
	r := NewReader(strings.NewReader(input))
	var out [][]string
	for {
		args, err := r.ReadCommand()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		var s []string
		for _, a := range args {
			s = append(s, string(a))
		}
		out = append(out, s)
	}
}

func TestReadCommand(t *testing.T) {
	cases := []struct {
		in   string
		want [][]string
	}{
		{"*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}}},
		{"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n", [][]string{{"SET", "k", ""}}},
		{"*2\r\n$3\r\nGET\r\n$3\r\na\r\n\r\n", [][]string{{"GET", "a\r\n"}}}, // binary-safe
		{"PING\r\nSET a b\r\n", [][]string{{"PING"}, {"SET", "a", "b"}}},
		{"\r\n\r\nPING\n", [][]string{{"PING"}}},
		{`SET "hello world" 'it''` + "\r\n", nil}, // unbalanced quotes: error below
		{`SET "a\x41\n" b` + "\r\n", [][]string{{"SET", "aA\n", "b"}}},
		{"*0\r\n*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}}},
	}
	for _, c := range cases {
		got, err := readAll(t, c.in)
		if c.want == nil {
			if err == nil {
				t.Errorf("%q: expected error", c.in)
			}
			continue
		}
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%q: got %q, %v; want %q", c.in, got, err, c.want)
		}
	}
}

func TestReadCommandErrors(t *testing.T) {
	bad := []string{
		"*x\r\n",
		"*1\r\n:4\r\n",
		"*1\r\n$-1\r\n",
		"*1\r\n$4\r\nPINGxx",
		"*1\r\n$999999999999\r\n",
		"*1\n",
		"*2\r\n$1\r\na\r\n", // truncated
	}
	for _, in := range bad {
		if _, err := readAll(t, in); err == nil {
			t.Errorf("%q: expected an error", in)
		}
	}
	var pe *ProtocolError
	if _, err := readAll(t, "*1\r\n:4\r\n"); !errors.As(err, &pe) {
		t.Errorf("want ProtocolError, got %v", err)
	}
}

func TestWriterAndReplyRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	w.SimpleString("OK")
	w.Error("ERR bad\r\nthing")
	w.Int(-42)
	w.Bulk([]byte("bin\x00ary"))
	w.Null()
	w.ArrayHeader(2)
	w.BulkString("a")
	w.Int(7)
	w.Flush()

	r := NewReader(&buf)
	var got []string
	for i := 0; i < 6; i++ {
		rep, err := r.ReadReply()
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, rep.String())
	}
	want := []string{"OK", "ERR(ERR bad  thing)", "-42", `"bin\x00ary"`, "(nil)", `["a" 7]`}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

func TestAppendCommand(t *testing.T) {
	enc := AppendCommand(nil, "SET", "k", "v v")
	got, err := readAll(t, string(enc))
	if err != nil || !reflect.DeepEqual(got, [][]string{{"SET", "k", "v v"}}) {
		t.Fatalf("got %q %v", got, err)
	}
}

// FuzzReadCommand checks that the parser never panics or hangs on arbitrary
// input, and that commands it accepts in RESP form re-encode losslessly.
func FuzzReadCommand(f *testing.F) {
	f.Add([]byte("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"))
	f.Add([]byte("SET a \"b c\"\r\n"))
	f.Add([]byte("*1\r\n$-1\r\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data))
		for i := 0; i < 100; i++ {
			args, err := r.ReadCommand()
			if err != nil {
				return
			}
			if len(args) == 0 {
				t.Fatal("empty command returned")
			}
			var s []string
			for _, a := range args {
				s = append(s, string(a))
			}
			again, err := NewReader(bytes.NewReader(AppendCommand(nil, s...))).ReadCommand()
			if err != nil || len(again) != len(args) {
				t.Fatalf("re-encoded command rejected: %v", err)
			}
			for j := range args {
				if !bytes.Equal(again[j], args[j]) {
					t.Fatal("re-encoded command differs")
				}
			}
		}
	})
}

// peakReader serves data, then records the heap size when the parser asks
// for more: that is when everything it allocated for the command is live.
type peakReader struct {
	data   *strings.Reader
	before uint64
	peak   uint64
}

func (p *peakReader) Read(b []byte) (int, error) {
	n, err := p.data.Read(b)
	if err == io.EOF {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		if m.HeapAlloc > p.before {
			p.peak = m.HeapAlloc - p.before
		}
	}
	return n, err
}

func TestDeclaredSizesDoNotAllocate(t *testing.T) {
	cases := map[string]string{
		"bulk":            "*1\r\n$536870911\r\nabc",
		"array":           "*1048576\r\n",
		"array with args": "*1048576\r\n$1\r\na\r\n$1\r\nb\r\n",
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			runtime.GC()
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			src := &peakReader{data: strings.NewReader(in), before: m.HeapAlloc}
			_, err := NewReader(src).ReadCommand()
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
			}
			if src.peak > 16<<20 {
				t.Fatalf("heap grew by %d MiB before the data arrived", src.peak>>20)
			}
		})
	}
}

func TestLargeBulkReadInChunks(t *testing.T) {
	payload := strings.Repeat("x", 3<<20+17)
	in := "*2\r\n$3\r\nSET\r\n$" + strconv.Itoa(len(payload)) + "\r\n" + payload + "\r\n"
	got, err := readAll(t, in)
	if err != nil || len(got) != 1 || got[0][1] != payload {
		t.Fatalf("large bulk not read intact: err=%v", err)
	}
}

func TestCommandSizeCap(t *testing.T) {
	// Two arguments that each fit MaxBulkLen but together exceed
	// MaxCommandBytes; the second is rejected from its header alone.
	in := "*2\r\n$1\r\na\r\n$" + strconv.Itoa(MaxCommandBytes) + "\r\n"
	_, err := readAll(t, in)
	var pe *ProtocolError
	if !errors.As(err, &pe) {
		t.Fatalf("err = %v, want protocol error", err)
	}
}

func TestCommandBuffered(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want bool
	}{
		{"empty", "", false},
		{"complete array", "*1\r\n$4\r\nPING\r\n", true},
		{"complete after blank line", "\r\n*1\r\n$4\r\nPING\r\n", true},
		{"inline", "PING\r\n", true},
		{"inline without newline", "PING", false},
		{"blank only", "\r\n", false},
		{"blanks and spaces", "\r\n  \t\r\n\n", false},
		{"empty array", "*0\r\n", false},
		{"null array", "*-1\r\n", false},
		{"empty arrays then inline", "*0\r\n*-1\r\nGET x\r\n", true},
		{"set then blank", "\r\n", false},
		{"header only", "*1\r\n", false},
		{"partial header", "*1", false},
		{"partial bulk header", "*1\r\n$4", false},
		{"partial bulk", "*1\r\n$4\r\nPI", false},
		{"missing final CRLF", "*1\r\n$4\r\nPING", false},
		{"two args, second missing", "*2\r\n$3\r\nGET\r\n", false},
		{"bad array length", "*x\r\n", true},
		{"too many args", "*2000000\r\n", true},
		{"bad bulk header", "*1\r\nfoo\r\n", true},
		{"bad bulk length", "*1\r\n$-5\r\n", true},
		{"bad bulk terminator", "*1\r\n$1\r\nabc\r\n", true},
		{"bad inline quotes", "GET \"x\r\n", true},
		{"command too large", "*2\r\n$1\r\na\r\n$536870912\r\n", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := NewReader(strings.NewReader(c.in))
			r.br.Peek(len(c.in)) // fill the buffer
			if c.in == "" {
				r.br.Peek(1)
			}
			if got := r.CommandBuffered(); got != c.want {
				t.Fatalf("CommandBuffered(%q) = %v, want %v", c.in, got, c.want)
			}
			if r.br.Buffered() != len(c.in) {
				t.Fatalf("CommandBuffered consumed input")
			}
		})
	}
}

// TestSetLimits checks that ReadCommand and CommandBuffered agree on changed
// limits, and that both can be raised again.
func TestSetLimits(t *testing.T) {
	small := "*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n"
	for _, input := range []string{
		"*3\r\n",                     // too many arguments
		"*2\r\n$4\r\nECHO\r\n$6\r\n", // too long an argument
	} {
		r := NewReader(strings.NewReader(small + input))
		r.SetLimits(2, 5)
		if _, err := r.ReadCommand(); err != nil {
			t.Fatalf("command within the limits: %v", err)
		}
		if !r.CommandBuffered() {
			t.Errorf("%q: CommandBuffered waits for a command that will be refused", input)
		}
		var pe *ProtocolError
		if _, err := r.ReadCommand(); !errors.As(err, &pe) {
			t.Errorf("%q: err = %v, want a ProtocolError", input, err)
		}
	}
	r := NewReader(strings.NewReader(small + "*3\r\n$4\r\nMGET\r\n$6\r\nabcdef\r\n$1\r\nb\r\n"))
	r.SetLimits(2, 5)
	r.ReadCommand()
	r.SetLimits(MaxArgs, MaxBulkLen)
	if args, err := r.ReadCommand(); err != nil || len(args) != 3 {
		t.Fatalf("after raising the limits: %q, %v", args, err)
	}
}

func TestCommandBufferedDoesNotAllocate(t *testing.T) {
	in := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$100\r\n" + strings.Repeat("v", 100) + "\r\n"
	r := NewReader(strings.NewReader(in))
	r.br.Peek(len(in))
	if n := testing.AllocsPerRun(100, func() { r.CommandBuffered() }); n != 0 {
		t.Fatalf("CommandBuffered allocates %v times", n)
	}
}

// FuzzCommandBuffered checks that when CommandBuffered reports a command,
// ReadCommand does not run out of input looking for it.
func FuzzCommandBuffered(f *testing.F) {
	f.Add([]byte("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"))
	f.Add([]byte("\r\n*0\r\nPING\r\n"))
	f.Add([]byte("*1\r\n$4\r\nPI"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 60<<10 {
			return
		}
		r := NewReader(bytes.NewReader(data))
		r.br.Peek(len(data))
		if !r.CommandBuffered() {
			return
		}
		if _, err := r.ReadCommand(); errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("CommandBuffered true but ReadCommand = %v", err)
		}
	})
}
