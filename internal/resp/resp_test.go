package resp

import (
	"bytes"
	"errors"
	"io"
	"reflect"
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
