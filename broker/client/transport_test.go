package client_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"kafka2/broker/client"
	"kafka2/broker/server"
	"kafka2/broker/store"
)

// b.N counts PublishBatch calls on one persistent TCP connection. Each worker
// waits for its own reply. The window bounds concurrency, not the batch size.
func BenchmarkTransport(b *testing.B) {
	for _, size := range []int{1, 100} {
		for _, window := range []int{1, 8} {
			b.Run(fmt.Sprintf("Batch%d/Window%d/Ready", size, window), func(b *testing.B) {
				benchmarkTransport(b, size, window, 0)
			})
		}
	}
	// The first event arrives at t=0, the last after 99 intervals. This
	// closed-loop simulation does not overlap formation with a previous send.
	b.Run("Batch100/Window1/Form20k", func(b *testing.B) {
		benchmarkTransport(b, 100, 1, 99*time.Second/20000)
	})
}

func benchmarkTransport(b *testing.B, size, window int, formation time.Duration) {
	log, err := store.Open(filepath.Join(b.TempDir(), "transport.k2"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := log.Close(); err != nil {
			b.Error(err)
		}
	})
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener, log) }()
	b.Cleanup(func() {
		listener.Close()
		if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
			b.Error(err)
		}
	})
	c, err := client.DialWithWindow(listener.Addr().String(), window)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { c.Close() })
	if _, err := c.Fetch(1); err != io.EOF {
		b.Fatalf("expected empty log, got %v", err)
	}

	endToEnd := make([]time.Duration, b.N)
	publish := make([]time.Duration, b.N)
	offsets := make([]uint64, b.N)
	failures := make([]error, window)
	start := make(chan struct{})
	var ready, finished sync.WaitGroup
	ready.Add(window)
	finished.Add(window)
	for worker := 0; worker < window; worker++ {
		batch := make([][]byte, size)
		for i := range batch {
			batch[i] = bytes.Repeat([]byte{byte(i)}, 256)
			batch[i][0] = byte(worker)
		}
		go func() {
			defer finished.Done()
			ready.Done()
			<-start
			for j := worker; j < b.N; j += window {
				first := time.Now()
				sent := first
				if formation > 0 {
					time.Sleep(formation)
					sent = time.Now()
				}
				offset, err := c.PublishBatch(batch)
				ack := time.Now()
				endToEnd[j] = ack.Sub(first)
				publish[j] = ack.Sub(sent)
				if err != nil {
					failures[worker] = err
					return
				}
				offsets[j] = offset
			}
		}()
	}
	ready.Wait()
	b.ReportAllocs()
	b.ResetTimer()
	close(start)
	finished.Wait()
	b.StopTimer()

	for _, err := range failures {
		if err != nil {
			b.Fatal(err)
		}
	}
	// Worker indices do not imply send order. Check all batch starts
	// and read back the last record of the call that got the highest offset.
	lastWorker := slices.Index(offsets, slices.Max(offsets)) % window
	slices.Sort(offsets)
	for i, off := range offsets {
		if want := uint64(i*size + 1); off != want {
			b.Fatalf("expected first offset %d, got %d", want, off)
		}
	}
	last := uint64(b.N * size)
	want := bytes.Repeat([]byte{byte(size - 1)}, 256)
	want[0] = byte(lastWorker)
	if got, err := c.Fetch(last); err != nil || !bytes.Equal(got, want) {
		b.Fatalf("failed readback at offset %d, err=%v", last, err)
	}
	if _, err := c.Fetch(last + 1); err != io.EOF {
		b.Fatalf("expected end of log after %d, got %v", last, err)
	}
	slices.Sort(endToEnd)
	slices.Sort(publish)
	for _, p := range []int{50, 95, 99} {
		sample := endToEnd[(p*b.N+99)/100-1]
		b.ReportMetric(float64(sample)/float64(time.Microsecond), fmt.Sprintf("p%d-e2e-us", p))
	}
	b.ReportMetric(float64(publish[(95*b.N+99)/100-1])/float64(time.Microsecond), "p95-publish-us")
	b.ReportMetric(float64(last)/b.Elapsed().Seconds(), "msg/s")
}
