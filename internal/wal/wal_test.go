package wal

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Ziyadin23/TauKV/internal/base"
)

func decodeAll(t *testing.T, data []byte, tail bool) ([][]byte, int, error) {
	t.Helper()
	var out [][]byte
	n, err := Decode(data, tail, func(p []byte) error {
		out = append(out, append([]byte(nil), p...))
		return nil
	})
	return out, n, err
}

func makeLog(payloads [][]byte) []byte {
	var data []byte
	for _, p := range payloads {
		data = AppendRecord(data, p)
	}
	return data
}

func samplePayloads(n int) [][]byte {
	r := rand.New(rand.NewPCG(7, 8))
	var ps [][]byte
	for i := 0; i < n; i++ {
		p := make([]byte, r.IntN(200))
		for j := range p {
			p[j] = byte(r.Uint32())
		}
		ps = append(ps, p)
	}
	return ps
}

func TestWriterAndReadFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "000001.log")
	w, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	ps := samplePayloads(100)
	for _, p := range ps {
		if err := w.Append(p); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal("Sync after Close must be a no-op")
	}
	if _, err := Create(path); err == nil {
		t.Fatal("Create must not overwrite an existing log")
	}
	var got [][]byte
	n, err := ReadFile(path, false, func(p []byte) error {
		got = append(got, append([]byte(nil), p...))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != int(w.Size()) || len(got) != len(ps) {
		t.Fatalf("read %d records (%d bytes), want %d (%d bytes)", len(got), n, len(ps), w.Size())
	}
	for i := range ps {
		if !bytes.Equal(got[i], ps[i]) {
			t.Fatalf("record %d differs", i)
		}
	}
}

func TestTornTail(t *testing.T) {
	ps := samplePayloads(5)
	ps[4] = bytes.Repeat([]byte("x"), 100)
	full := makeLog(ps)
	lastStart := len(makeLog(ps[:4]))

	// Every truncation inside the last record is a torn tail.
	for cut := lastStart; cut < len(full); cut++ {
		got, n, err := decodeAll(t, full[:cut], true)
		if err != nil {
			t.Fatalf("cut %d: unexpected error %v", cut, err)
		}
		if len(got) != 4 || n != lastStart {
			t.Fatalf("cut %d: got %d records, n=%d", cut, len(got), n)
		}
		// The same truncation in an older log is corruption.
		if cut > lastStart {
			if _, _, err := decodeAll(t, full[:cut], false); !errors.Is(err, base.ErrCorruption) {
				t.Fatalf("cut %d: want corruption in non-tail log, got %v", cut, err)
			}
		}
	}

	// Zero-filled space after the last record (e.g. preallocated) is the end.
	zeros := append(append([]byte(nil), full...), make([]byte, 64)...)
	if got, _, err := decodeAll(t, zeros, true); err != nil || len(got) != 5 {
		t.Fatalf("zero padding: %d records, err %v", len(got), err)
	}

	// A garbage payload in the final record is a torn write.
	garbled := append([]byte(nil), full...)
	garbled[len(garbled)-1] ^= 0xff
	if got, _, err := decodeAll(t, garbled, true); err != nil || len(got) != 4 {
		t.Fatalf("garbled tail: %d records, err %v", len(got), err)
	}
}

// TestCorruptionDetected flips every byte of a log in turn. The decoder must
// either report corruption or return an exact prefix of the records (only
// when the damage is in the final record's payload); it must never return a
// damaged payload.
func TestCorruptionDetected(t *testing.T) {
	ps := samplePayloads(6)
	full := makeLog(ps)
	lastStart := len(makeLog(ps[:5]))
	for i := range full {
		data := append([]byte(nil), full...)
		data[i] ^= 1 << (i % 8)
		got, _, err := decodeAll(t, data, true)
		for j := range got {
			if !bytes.Equal(got[j], ps[j]) {
				t.Fatalf("flip at %d: record %d returned damaged", i, j)
			}
		}
		if err == nil {
			// Damage to the last record's payload checksum field or payload
			// looks like a torn write; anything earlier must be reported.
			if i < lastStart+8 {
				t.Fatalf("flip at %d (before last record payload checksum) not reported", i)
			}
			if len(got) != 5 {
				t.Fatalf("flip at %d: got %d records", i, len(got))
			}
		} else if !errors.Is(err, base.ErrCorruption) {
			t.Fatalf("flip at %d: error %v does not wrap ErrCorruption", i, err)
		}
	}
}

func TestCallbackErrorStops(t *testing.T) {
	data := makeLog(samplePayloads(3))
	stop := fmt.Errorf("stop")
	calls := 0
	_, err := Decode(data, true, func([]byte) error { calls++; return stop })
	if err != stop || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestReadFileMissing(t *testing.T) {
	_, err := ReadFile(filepath.Join(t.TempDir(), "nope.log"), true, func([]byte) error { return nil })
	if !os.IsNotExist(err) {
		t.Fatalf("want not-exist error, got %v", err)
	}
}

// FuzzDecode checks that the decoder never panics, that the bytes it accepts
// re-encode to exactly the same bytes, and that non-tail decoding is never
// more permissive than tail decoding.
func FuzzDecode(f *testing.F) {
	f.Add(makeLog(samplePayloads(3)), true)
	f.Add([]byte{}, false)
	f.Add(make([]byte, 20), true)
	f.Fuzz(func(t *testing.T, data []byte, tail bool) {
		var re []byte
		n, err := Decode(data, tail, func(p []byte) error {
			re = AppendRecord(re, p)
			return nil
		})
		if n < 0 || n > len(data) {
			t.Fatalf("bad length %d", n)
		}
		if !bytes.Equal(re, data[:n]) {
			t.Fatal("accepted bytes do not re-encode identically")
		}
		if err != nil && !errors.Is(err, base.ErrCorruption) {
			t.Fatalf("unexpected error type %v", err)
		}
		if !tail && err == nil && n != len(data) {
			t.Fatal("non-tail decode must consume everything or fail")
		}
	})
}

func TestDirectorySyncedOnFirstSync(t *testing.T) {
	var dirs []string
	old := syncDir
	syncDir = func(dir string) error { dirs = append(dirs, dir); return nil }
	defer func() { syncDir = old }()

	dir := t.TempDir()
	w, err := Create(filepath.Join(dir, "000001.log"))
	if err != nil {
		t.Fatal(err)
	}
	if len(dirs) != 0 {
		t.Fatalf("Create synced the directory: %v", dirs)
	}
	if err := w.Append([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if len(dirs) != 0 {
		t.Fatalf("Append synced the directory: %v", dirs)
	}
	for i := 0; i < 3; i++ {
		if err := w.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if len(dirs) != 1 || dirs[0] != dir {
		t.Fatalf("directory syncs after Sync: %v, want exactly one of %s", dirs, dir)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if len(dirs) != 1 {
		t.Fatalf("Close synced the directory again: %v", dirs)
	}

	// A log that is never synced still gets its entry synced on Close.
	dirs = nil
	w, err = Create(filepath.Join(dir, "000002.log"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if len(dirs) != 1 {
		t.Fatalf("directory syncs after Close: %v", dirs)
	}
}

func TestFailedDirectorySyncIsRetried(t *testing.T) {
	calls := 0
	old := syncDir
	syncDir = func(string) error {
		calls++
		if calls == 1 {
			return os.ErrDeadlineExceeded
		}
		return nil
	}
	defer func() { syncDir = old }()
	w, err := Create(filepath.Join(t.TempDir(), "000001.log"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err == nil {
		t.Fatal("expected the directory sync error")
	}
	if err := w.Sync(); err != nil || calls != 2 {
		t.Fatalf("second Sync: err=%v calls=%d", err, calls)
	}
	w.Close()
}

func TestSyncWaitsForPredecessor(t *testing.T) {
	w, err := Create(filepath.Join(t.TempDir(), "000002.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	release := make(chan struct{})
	w.SetPredecessor(func() error { <-release; return nil })
	if err := w.Append([]byte("x")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Sync() }()
	select {
	case err := <-done:
		t.Fatalf("Sync returned before the predecessor finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestSyncReportsPredecessorFailure(t *testing.T) {
	w, err := Create(filepath.Join(t.TempDir(), "000002.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	boom := errors.New("predecessor failed")
	w.SetPredecessor(func() error { return boom })
	for i := 0; i < 2; i++ { // the failure is sticky
		if err := w.Sync(); !errors.Is(err, boom) {
			t.Fatalf("Sync %d: got %v, want %v", i, err, boom)
		}
	}
}
