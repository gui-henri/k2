// Package store implements a single local, synchronously committed event log.
package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

const (
	headerSize = 24
	MaxPayload = 1 << 20
	MaxBatch   = 1000
)

var (
	ErrCorrupt     = errors.New("LOG_CORRUPT")
	ErrUnavailable = errors.New("LOG_UNAVAILABLE")
	ErrSize        = errors.New("INVALID_PAYLOAD_SIZE")
	ErrOffset      = errors.New("INVALID_OFFSET")
	castagnoli     = crc32.MakeTable(crc32.Castagnoli)
)

type logFile interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	Stat() (os.FileInfo, error)
	Truncate(int64) error
	Sync() error
}

type commitGroup struct {
	payloads [][]byte
	size     int
	started  chan struct{}
	done     chan struct{}
	first    uint64
	err      error
}

// Log offsets start at one. Only one writer may open a file at a time.
type Log struct {
	mu        sync.Mutex
	file      logFile
	positions []int64
	end       int64

	// Only one group may wait behind the active disk operation. Admission
	// stays serialized when full so a smaller batch cannot jump the queue.
	admit   sync.Mutex
	queueMu sync.Mutex
	pending *commitGroup
}

func Open(path string) (*Log, error) {
	f, err := openExclusive(path)
	if err != nil {
		return nil, ErrUnavailable
	}
	l := &Log{file: f}
	if err := l.recover(); err != nil {
		f.Close()
		return nil, err
	}
	return l, nil
}

func header(offset uint64, size, checksum uint32) [headerSize]byte {
	var h [headerSize]byte
	putHeader(h[:], offset, size, checksum)
	return h
}

func putHeader(h []byte, offset uint64, size, checksum uint32) {
	copy(h[:4], "K2L1")
	binary.BigEndian.PutUint64(h[4:12], offset)
	binary.BigEndian.PutUint32(h[12:16], size)
	binary.BigEndian.PutUint32(h[16:20], checksum)
	binary.BigEndian.PutUint32(h[20:], crc32.Checksum(h[:20], castagnoli))
}

// A partial header must still match every known byte. A missing suffix of
// the big-endian length is zero-filled, giving the smallest possible size.
func decode(h [headerSize]byte, n int, offset uint64) (int, uint32, error) {
	size := binary.BigEndian.Uint32(h[12:16])
	checksum := binary.BigEndian.Uint32(h[16:20])
	want := header(offset, size, checksum)
	if !bytes.Equal(h[:n], want[:n]) || size > MaxPayload || (n >= 16 && size == 0) {
		return 0, 0, ErrCorrupt
	}
	return int(size), checksum, nil
}

func (l *Log) recover() error {
	info, err := l.file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return ErrUnavailable
	}
	var buf []byte
	for l.end < info.Size() {
		left := info.Size() - l.end
		n := int(min(left, headerSize))
		var h [headerSize]byte
		if _, err := l.file.ReadAt(h[:n], l.end); err != nil {
			return ErrUnavailable
		}
		size, checksum, err := decode(h, n, uint64(len(l.positions))+1)
		if err != nil {
			return err
		}
		// Never interpret a failed read or a bad checksum as a torn write.
		if left < int64(headerSize+size) {
			if l.file.Truncate(l.end) != nil || l.file.Sync() != nil {
				return ErrUnavailable
			}
			break
		}
		if cap(buf) < size {
			buf = make([]byte, size)
		}
		if _, err := l.file.ReadAt(buf[:size], l.end+headerSize); err != nil {
			return ErrUnavailable
		}
		if crc32.Checksum(buf[:size], castagnoli) != checksum {
			return ErrCorrupt
		}
		l.positions = append(l.positions, l.end)
		l.end += int64(headerSize + size)
	}
	return nil
}

// Append returns success only after Sync. On I/O failure the outcome is
// uncertain. The caller must reopen before attempting any further writes.
func (l *Log) Append(payload []byte) (uint64, error) {
	return l.AppendBatch([][]byte{payload})
}

// AppendBatch assigns contiguous offsets and returns the first. Concurrent
// calls can share a single Sync. An interrupted write may leave a complete
// prefix on recovery: this is group commit, not a transactional record type.
func (l *Log) AppendBatch(payloads [][]byte) (uint64, error) {
	if len(payloads) == 0 || len(payloads) > MaxBatch {
		return 0, ErrSize
	}
	total := 0
	for _, p := range payloads {
		if len(p) == 0 || len(p) > MaxPayload {
			return 0, ErrSize
		}
		total += len(p)
		if total > MaxPayload {
			return 0, ErrSize
		}
	}
	g, delta := l.enqueue(payloads, total)
	if g == nil {
		first, err := l.commit(payloads, total)
		l.mu.Unlock()
		return first, err
	}
	if delta == 0 {
		// The first request leads only its own group. No batching timer.
		l.mu.Lock()
		l.queueMu.Lock()
		l.pending = nil
		close(g.started)
		l.queueMu.Unlock()
		g.first, g.err = l.commit(g.payloads, g.size)
		close(g.done)
		l.mu.Unlock()
	} else {
		<-g.done
	}
	if g.err != nil {
		return 0, g.err
	}
	return g.first + delta, nil
}

// A nil group means the caller holds mu and can commit directly. Never
// wait for mu while holding queueMu, or bypass an already queued leader.
func (l *Log) enqueue(payloads [][]byte, size int) (*commitGroup, uint64) {
	l.admit.Lock()
	defer l.admit.Unlock()
	l.queueMu.Lock()
	defer l.queueMu.Unlock()
	g := l.pending
	if g == nil && l.mu.TryLock() {
		return nil, 0
	}
	if g != nil && (g.size+size > MaxPayload || len(g.payloads)+len(payloads) > MaxBatch) {
		// The leader needs queueMu but never admit to detach this group.
		l.queueMu.Unlock()
		<-g.started
		l.queueMu.Lock()
		g = nil
	}
	if g == nil {
		g = &commitGroup{started: make(chan struct{}), done: make(chan struct{})}
		l.pending = g
	}
	delta := uint64(len(g.payloads))
	g.payloads = append(g.payloads, payloads...)
	g.size += size
	return g, delta
}

// Called with mu held. No reader sees the new positions before Sync.
func (l *Log) commit(payloads [][]byte, total int) (uint64, error) {
	if l.file == nil {
		return 0, ErrUnavailable
	}
	offset := uint64(len(l.positions)) + 1
	record := make([]byte, headerSize*len(payloads)+total)
	pos := 0
	for i, payload := range payloads {
		putHeader(record[pos:pos+headerSize], offset+uint64(i), uint32(len(payload)), crc32.Checksum(payload, castagnoli))
		pos += headerSize
		pos += copy(record[pos:], payload)
	}
	n, err := l.file.WriteAt(record, l.end)
	if err != nil || n != len(record) || l.file.Sync() != nil {
		l.closeFile()
		return 0, ErrUnavailable
	}
	for _, payload := range payloads {
		l.positions = append(l.positions, l.end)
		l.end += int64(headerSize + len(payload))
	}
	return offset, nil
}

func (l *Log) Read(offset uint64) ([]byte, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil, ErrUnavailable
	}
	if offset == 0 {
		return nil, ErrOffset
	}
	if offset > uint64(len(l.positions)) {
		return nil, io.EOF
	}
	pos := l.positions[offset-1]
	var h [headerSize]byte
	if _, err := l.file.ReadAt(h[:], pos); err != nil {
		return nil, ErrUnavailable
	}
	size, checksum, err := decode(h, headerSize, offset)
	if err != nil {
		return nil, err
	}
	body := make([]byte, size)
	if _, err := l.file.ReadAt(body, pos+headerSize); err != nil {
		return nil, ErrUnavailable
	}
	if crc32.Checksum(body, castagnoli) != checksum {
		return nil, ErrCorrupt
	}
	return body, nil
}

func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closeFile()
}

func (l *Log) closeFile() error {
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	if err != nil {
		return ErrUnavailable
	}
	return nil
}
