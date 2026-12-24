package store_test

import (
	"bytes"
	"path/filepath"
	"testing"
)

func TestAppendBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.log")
	l := open(t, path)
	appendAt(t, l, 1, []byte("start"))
	first, err := l.AppendBatch([][]byte{[]byte("a"), []byte("b"), []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	if first != 2 {
		t.Fatal("invariant: wrong first offset")
	}
	closeLog(t, l)
	l = open(t, path)
	for i, s := range []string{"start", "a", "b", "b"} {
		expect(t, l, uint64(i+1), []byte(s))
	}
	eof(t, l, 5)
	appendAt(t, l, 5, []byte("next"))
}

func TestBatchLimits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.log")
	l := open(t, path)
	many := make([][]byte, 1001)
	for i := range many {
		many[i] = []byte{byte(i)}
	}
	half := bytes.Repeat([]byte{1}, 1<<19)
	for _, invalid := range [][][]byte{nil, {}, many, {half, nil}, {half, {}, half}, {half, half, {1}}} {
		if n, err := l.AppendBatch(invalid); err == nil || n != 0 {
			t.Fatal("invariant: invalid batch accepted")
		}
	}
	eof(t, l, 1)
	closeLog(t, l)
	if len(readAll(t, path)) != 0 {
		t.Fatal("invariant: partial write for invalid batch")
	}
	l = open(t, path)
	if n, err := l.AppendBatch(many[:1000]); err != nil || n != 1 {
		t.Fatal("invariant: rejected 1000 events")
	}
	if n, err := l.AppendBatch([][]byte{half, half}); err != nil || n != 1001 {
		t.Fatal("invariant: rejected 1 MiB")
	}
	closeLog(t, l)
	l = open(t, path)
	expect(t, l, 1000, many[999])
	expect(t, l, 1002, half)
	eof(t, l, 1003)
}

func TestBatchConcurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.log")
	l := open(t, path)
	const count = 20
	type result struct {
		n   uint64
		id  byte
		err error
	}
	done := make(chan result, count)
	for i := range count {
		go func(id byte) {
			n, err := l.AppendBatch([][]byte{{id, 0}, {id, 1}, {id, 2}})
			done <- result{n, id, err}
		}(byte(i))
	}
	byOffset := make(map[uint64]byte)
	for range count {
		r := <-done
		if r.err != nil {
			t.Fatal(r.err)
		}
		byOffset[r.n] = r.id
	}
	closeLog(t, l)
	l = open(t, path)
	for n := uint64(1); n <= count*3; n += 3 {
		id, ok := byOffset[n]
		if !ok {
			t.Fatal("invariant: overlap in concurrent batches")
		}
		for j := range 3 {
			expect(t, l, n+uint64(j), []byte{id, byte(j)})
		}
	}
	eof(t, l, count*3+1)
}
