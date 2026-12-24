package store

import (
	"errors"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// File boundary fault injection for guarantees that receipt counts cannot observe.
type probeFile struct {
	logFile
	writes, syncs atomic.Int32
	gate          chan struct{}
	entered       chan struct{}
	failAt        int32
	short         bool
}

func (f *probeFile) WriteAt(p []byte, off int64) (int, error) {
	f.writes.Add(1)
	if f.short {
		// Keep one complete 1-byte record plus a torn header of its successor.
		n, err := f.logFile.WriteAt(p[:min(26, len(p))], off)
		if err != nil {
			return n, err
		}
		return n, io.ErrShortWrite
	}
	return f.logFile.WriteAt(p, off)
}

func (f *probeFile) Sync() error {
	n := f.syncs.Add(1)
	if n == 1 && f.gate != nil {
		close(f.entered)
		<-f.gate
	}
	if n == f.failAt {
		return errors.New("simulated sync failure")
	}
	return f.logFile.Sync()
}

func instrument(t *testing.T) (*Log, *probeFile, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.log")
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	f := &probeFile{logFile: l.file}
	l.file = f
	return l, f, path
}

func TestBatchSync(t *testing.T) {
	l, f, _ := instrument(t)
	if _, err := l.AppendBatch([][]byte{{1}, nil}); err == nil {
		t.Fatal("invariant: invalid batch accepted")
	}
	if f.writes.Load() != 0 || f.syncs.Load() != 0 {
		t.Fatal("invariant: I/O before validation")
	}
	if _, err := l.AppendBatch([][]byte{{1}, {2}, {3}}); err != nil {
		t.Fatal(err)
	}
	if f.syncs.Load() != 1 {
		t.Fatal("invariant: wrong sync count")
	}
	if f.writes.Load() != 1 {
		t.Fatal("invariant: wrong write count")
	}
}

func TestSyncFailure(t *testing.T) {
	l, f, _ := instrument(t)
	f.failAt = 1
	if n, err := l.AppendBatch([][]byte{{1}, {2}}); n != 0 || !errors.Is(err, ErrUnavailable) {
		t.Fatal("invariant: acknowledged failed sync")
	}
	if _, err := l.Read(1); !errors.Is(err, ErrUnavailable) {
		t.Fatal("invariant: read after failed sync")
	}
	if _, err := l.Append([]byte{3}); !errors.Is(err, ErrUnavailable) {
		t.Fatal("invariant: append after failed sync")
	}
}

func TestShortBatch(t *testing.T) {
	l, f, path := instrument(t)
	f.short = true
	if n, err := l.AppendBatch([][]byte{{1}, {2}}); n != 0 || !errors.Is(err, ErrUnavailable) {
		t.Fatal("invariant: acknowledged interrupted write")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	p, err := reopened.Read(1)
	if err != nil || len(p) != 1 || p[0] != 1 {
		t.Fatal("invariant: lost complete prefix")
	}
	if _, err := reopened.Read(2); !errors.Is(err, io.EOF) {
		t.Fatal("invariant: exposed torn suffix")
	}
	if n, err := reopened.Append([]byte{3}); err != nil || n != 2 {
		t.Fatal("invariant: restart skipped offset")
	}
}

type appendResult struct {
	n   uint64
	err error
}

func holdSync(t *testing.T, l *Log, f *probeFile) (chan appendResult, func()) {
	t.Helper()
	f.entered = make(chan struct{})
	f.gate = make(chan struct{})
	release := sync.OnceFunc(func() { close(f.gate) })
	t.Cleanup(release)
	done := make(chan appendResult, 1)
	go func() { n, err := l.Append([]byte{1}); done <- appendResult{n, err} }()
	select {
	case <-f.entered:
	case <-done:
		t.Fatal("invariant: append completed before Sync")
	case <-time.After(5 * time.Second):
		t.Fatal("Sync start timeout")
	}
	return done, release
}

func TestGroupCommit(t *testing.T) {
	checkGroup(t, false)
}

func TestGroupSyncFailure(t *testing.T) {
	checkGroup(t, true)
}

func checkGroup(t *testing.T, fail bool) {
	t.Helper()
	l, f, _ := instrument(t)
	if fail {
		f.failAt = 2
	}
	first, release := holdSync(t, l, f)
	const count = 4
	queued := make(chan appendResult, count)
	for i := range count {
		go func() { n, err := l.Append([]byte{byte(2 + i)}); queued <- appendResult{n, err} }()
	}
	waitQueued(t, l, count)
	select {
	case <-first:
		t.Fatal("invariant: first acknowledged before sync")
	case <-queued:
		t.Fatal("invariant: group acknowledged before sync")
	default:
	}
	release()
	if r := <-first; r.err != nil || r.n != 1 {
		t.Fatal("invariant: invalid first append")
	}
	seen := map[uint64]bool{}
	for range count {
		select {
		case r := <-queued:
			if fail {
				if r.n != 0 || !errors.Is(r.err, ErrUnavailable) {
					t.Fatal("invariant: follower acknowledged failed group")
				}
				continue
			}
			if r.err != nil || r.n < 2 || r.n > count+1 || seen[r.n] {
				t.Fatal("invariant: wrong queued offset")
			}
			seen[r.n] = true
		case <-time.After(5 * time.Second):
			t.Fatal("group completion timeout")
		}
	}
	if f.syncs.Load() != 2 || f.writes.Load() != 2 {
		t.Fatal("invariant: queued appends not coalesced")
	}
}

func waitQueued(t *testing.T, l *Log, count int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		l.queueMu.Lock()
		ready := l.pending != nil && len(l.pending.payloads) == count
		l.queueMu.Unlock()
		if ready {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("queue timeout")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestGroupPressure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		count, size int
	}{
		{"count", 1000, 1}, {"bytes", 2, 1 << 19},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, f, _ := instrument(t)
			first, release := holdSync(t, l, f)
			const groups = 4
			done := make(chan appendResult, groups)
			batch := make([][]byte, tc.count)
			for i := range batch {
				batch[i] = make([]byte, tc.size)
			}
			for i := range groups {
				go func() { n, err := l.AppendBatch(batch); done <- appendResult{n, err} }()
				if i == 0 {
					waitQueued(t, l, tc.count)
				}
			}
			// Wait until a second leader is blocked on admission, or catch an oversized group.
			deadline := time.Now().Add(5 * time.Second)
			for {
				if !l.admit.TryLock() {
					break
				}
				l.admit.Unlock()
				l.queueMu.Lock()
				over := len(l.pending.payloads) > tc.count
				l.queueMu.Unlock()
				if over {
					t.Fatal("invariant: merged full batches")
				}
				if time.Now().After(deadline) {
					t.Fatal("admission timeout")
				}
				time.Sleep(time.Millisecond)
			}
			release()
			select {
			case r := <-first:
				if r.n != 1 || r.err != nil {
					t.Fatal("invariant: invalid first append")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("first append timeout")
			}
			seen := map[uint64]bool{}
			for range groups {
				select {
				case r := <-done:
					if r.err != nil {
						t.Fatal(r.err)
					}
					seen[r.n] = true
				case <-time.After(5 * time.Second):
					t.Fatal("admission stalled under pressure")
				}
			}
			for i := range groups {
				if !seen[uint64(2+i*tc.count)] {
					t.Fatal("invariant: wrong full batch offset")
				}
			}
			if f.syncs.Load() != groups+1 || f.writes.Load() != groups+1 {
				t.Fatal("invariant: merged full batches")
			}
		})
	}
}

func TestCloseDuringSync(t *testing.T) {
	l, f, _ := instrument(t)
	first, release := holdSync(t, l, f)
	read := make(chan error, 1)
	closed := make(chan error, 1)
	go func() { _, err := l.Read(1); read <- err }()
	go func() { closed <- l.Close() }()
	select {
	case <-first:
		t.Fatal("invariant: append successful before Sync returned")
	case err := <-read:
		if err == nil {
			t.Fatal("invariant: read before Sync returned")
		}
		read = nil
	case <-time.After(10 * time.Millisecond):
	}
	release()
	select {
	case r := <-first:
		if r.n != 1 || r.err != nil {
			t.Fatal("invariant: interrupted active sync")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("append completion timeout")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close timeout")
	}
	if read != nil {
		select {
		case <-read:
		case <-time.After(5 * time.Second):
			t.Fatal("read timeout")
		}
	}
}
