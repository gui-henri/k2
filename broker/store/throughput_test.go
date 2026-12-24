package store

import (
	"bytes"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

// The buffered control exists only in tests. Flush before closing, outside
// the measured interval. Count successful durable calls under the log mutex.
type measuredFile struct {
	logFile
	buffered bool
	syncs    int
}

func (f *measuredFile) Sync() error {
	if f.buffered {
		return nil
	}
	if err := f.logFile.Sync(); err != nil {
		return err
	}
	f.syncs++
	return nil
}

// b.N counts calls. Payload preparation, waiting to fill a batch, opening
// the log and verification on restart are excluded. Quantiles are per call.
func BenchmarkCommit(b *testing.B) {
	for _, mode := range []struct {
		name          string
		size, workers int
		buffered      bool
	}{
		{"SingleSync", 1, 1, false},
		{"SingleBuffered", 1, 1, true},
		{"Batch100Sync", 100, 1, false},
		{"Batch100Buffered", 100, 1, true},
		{"Group16Sync", 1, 16, false},
	} {
		b.Run(mode.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "events.k2")
			l, err := Open(path)
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()
			f := &measuredFile{logFile: l.file, buffered: mode.buffered}
			l.file = f
			payload := bytes.Repeat([]byte{42}, 256)
			block := make([][]byte, mode.size)
			for i := range block {
				block[i] = payload
			}
			times := make([]time.Duration, b.N)
			offsets := make([]uint64, b.N)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for w := 0; w < mode.workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for i := w; i < b.N; i += mode.workers {
						t := time.Now()
						var e error
						if mode.size == 1 {
							offsets[i], e = l.Append(payload)
						} else {
							offsets[i], e = l.AppendBatch(block)
						}
						times[i] = time.Since(t)
						if e != nil {
							b.Error(e)
							return
						}
					}
				}()
			}
			b.ReportAllocs()
			b.ResetTimer()
			close(start)
			wg.Wait()
			b.StopTimer()
			if b.Failed() {
				return
			}
			if f.buffered {
				if err := f.logFile.Sync(); err != nil {
					b.Fatal(err)
				}
			}
			if err := l.Close(); err != nil {
				b.Fatal(err)
			}
			slices.Sort(offsets)
			for i, offset := range offsets {
				if offset != uint64(i*mode.size+1) {
					b.Fatal("invalid sequence")
				}
			}
			count := b.N * mode.size
			reopened, err := Open(path)
			if err != nil {
				b.Fatal(err)
			}
			defer reopened.Close()
			if len(reopened.positions) != count {
				b.Fatal("record count mismatch")
			}
			slices.Sort(times)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(times[(p*b.N+99)/100-1])/1e3, map[int]string{50: "p50-us", 95: "p95-us", 99: "p99-us"}[p])
			}
			b.ReportMetric(float64(count)/b.Elapsed().Seconds(), "msg/s")
			b.ReportMetric(float64(f.syncs), "syncs")
		})
	}
}
