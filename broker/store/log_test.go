package store_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"kafka2/broker/store"
)

func open(t *testing.T, path string) *store.Log {
	t.Helper()
	l, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func closeLog(t *testing.T, l *store.Log) {
	t.Helper()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

func appendAt(t *testing.T, l *store.Log, offset uint64, body []byte) {
	t.Helper()
	n, err := l.Append(body)
	if err != nil {
		t.Fatal(err)
	}
	if n != offset {
		t.Fatalf("invariant: expected offset %d, received %d", offset, n)
	}
}

func expect(t *testing.T, l *store.Log, offset uint64, body []byte) {
	t.Helper()
	data, err := l.Read(offset)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, body) {
		t.Fatalf("invariant: wrong payload at offset %d", offset)
	}
}

func eof(t *testing.T, l *store.Log, offset uint64) {
	t.Helper()
	if _, err := l.Read(offset); !errors.Is(err, io.EOF) {
		t.Fatalf("invariant: expected EOF at %d, got %v", offset, err)
	}
}

func TestAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.log")
	l := open(t, path)
	eof(t, l, 1)
	payload := []byte{0, 255, 1}
	appendAt(t, l, 1, payload)
	payload[0] = 99
	expect(t, l, 1, []byte{0, 255, 1})
	appendAt(t, l, 2, payload)
	appendAt(t, l, 3, payload)
	closeLog(t, l)
	if _, err := l.Append(payload); err == nil {
		t.Fatal("invariant: append after close")
	}
	l = open(t, path)
	expect(t, l, 1, []byte{0, 255, 1})
	expect(t, l, 2, payload)
	expect(t, l, 3, payload)
	eof(t, l, 4)
	eof(t, l, ^uint64(0))
	appendAt(t, l, 4, payload)
}

func TestLimits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.log")
	l := open(t, path)
	for _, bad := range [][]byte{nil, {}, make([]byte, (1<<20)+1)} {
		if _, err := l.Append(bad); err == nil {
			t.Fatal("invariant: invalid payload accepted")
		}
	}
	good := bytes.Repeat([]byte{0xaa}, 1<<20)
	appendAt(t, l, 1, good)
	closeLog(t, l)
	expect(t, open(t, path), 1, good)
}

func TestConcurrent(t *testing.T) {
	const count = 16
	type result struct {
		n   uint64
		key byte
		err error
	}
	path := filepath.Join(t.TempDir(), "events.log")
	l := open(t, path)
	results := make(chan result, count)
	for i := range count {
		go func() { n, err := l.Append([]byte{byte(i)}); results <- result{n, byte(i), err} }()
	}
	byOffset := make(map[uint64]byte)
	for range count {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		byOffset[r.n] = r.key
	}
	closeLog(t, l)
	l = open(t, path)
	for n := uint64(1); n <= count; n++ {
		b, ok := byOffset[n]
		if !ok {
			t.Fatal("invariant: duplicate or skipped offset")
		}
		expect(t, l, n, []byte{b})
	}
}

func TestExclusive(t *testing.T) {
	if path := os.Getenv("K2_STORE_CHILD_PATH"); path != "" {
		l, err := store.Open(path)
		if err != nil {
			os.Exit(11)
		}
		if n, err := l.Append([]byte("ack")); err != nil || n != 1 {
			os.Exit(12)
		}
		os.Exit(13) // Simulate abrupt exit without Close after the append returned.
	}
	path := filepath.Join(t.TempDir(), "events.log")
	child := func() int {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestExclusive$")
		cmd.Env = append(os.Environ(), "K2_STORE_CHILD_PATH="+path)
		err := cmd.Run()
		var exit *exec.ExitError
		if ctx.Err() != nil || !errors.As(err, &exit) {
			t.Fatalf("child failed: %v %v", err, ctx.Err())
		}
		return exit.ExitCode()
	}
	l := open(t, path)
	if code := child(); code == 13 {
		t.Fatal("invariant: concurrent writer admitted")
	} else if code != 11 {
		t.Fatalf("unexpected child status %d", code)
	}
	closeLog(t, l)
	if code := child(); code != 13 {
		t.Fatalf("unexpected child status %d", code)
	}
	l = open(t, path)
	expect(t, l, 1, []byte("ack"))
	appendAt(t, l, 2, []byte("next"))
}

func readAll(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fixture(t *testing.T) ([]byte, int) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.log")
	l := open(t, path)
	appendAt(t, l, 1, []byte("first"))
	appendAt(t, l, 2, []byte("second"))
	closeLog(t, l)
	data := readAll(t, path)
	if len(data) != 59 {
		t.Fatal("invariant: unexpected record length")
	}
	return data, 29
}

func TestTail(t *testing.T) {
	data, boundary := fixture(t)
	for cut := boundary + 1; cut < len(data); cut++ {
		path := filepath.Join(t.TempDir(), "partial.log")
		if err := os.WriteFile(path, data[:cut], 0600); err != nil {
			t.Fatal(err)
		}
		l := open(t, path)
		eof(t, l, 2)
		expect(t, l, 1, []byte("first"))
		closeLog(t, l)
		if !bytes.Equal(data[:boundary], readAll(t, path)) {
			t.Fatalf("invariant: wrong truncation after %d bytes", cut)
		}
		l = open(t, path)
		appendAt(t, l, 2, []byte("replacement"))
		closeLog(t, l)
		expect(t, open(t, path), 2, []byte("replacement"))
	}
}

func TestCorruption(t *testing.T) {
	data, boundary := fixture(t)
	path := filepath.Join(t.TempDir(), "damaged.log")
	reject := func(payload []byte, label string, index int) {
		t.Helper()
		if err := os.WriteFile(path, payload, 0600); err != nil {
			t.Fatal(err)
		}
		if l, err := store.Open(path); err == nil {
			closeLog(t, l)
			t.Fatalf("invariant: accepted corrupt %s at %d", label, index)
		}
		if !bytes.Equal(payload, readAll(t, path)) {
			t.Fatal("invariant: modified corrupted file")
		}
	}
	for i := range data {
		damaged := bytes.Clone(data)
		damaged[i] ^= 1
		reject(damaged, "byte", i)
	}
	reject(append(bytes.Clone(data), 0xff), "suffix", len(data))
	duplicate := bytes.Clone(data)
	binary.BigEndian.PutUint64(duplicate[boundary+4:], 1)
	binary.BigEndian.PutUint32(duplicate[boundary+20:], crc32.Checksum(duplicate[boundary:boundary+20], crc32.MakeTable(crc32.Castagnoli)))
	reject(duplicate, "offset with valid checksum", boundary)
}
