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

// b.N is the total number of publishes across persistent TCP connections.
// Each client waits for its reply before sending its next event.
func BenchmarkLoopback(b *testing.B) {
	for _, n := range []int{1, 16} {
		b.Run(fmt.Sprintf("Clients%d", n), func(b *testing.B) {
			log, err := store.Open(filepath.Join(b.TempDir(), "events.k2"))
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
			clients := make([]*client.Client, n)
			for i := range clients {
				c, err := client.Dial(listener.Addr().String())
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { c.Close() })
				// Ensure the server accepted every connection before timing.
				if _, err := c.Fetch(1); err != io.EOF {
					b.Fatalf("empty log expected, got %v", err)
				}
				clients[i] = c
			}
			payload := bytes.Repeat([]byte{42}, 256)
			samples := make([]time.Duration, b.N)
			offsets := make([]uint64, b.N)
			failures := make([]error, n)
			start := make(chan struct{})
			var ready, donePublishing sync.WaitGroup
			ready.Add(n)
			donePublishing.Add(n)
			for i, c := range clients {
				go func() {
					defer donePublishing.Done()
					ready.Done()
					<-start
					for j := i; j < b.N; j += n {
						t := time.Now()
						off, err := c.Publish(payload)
						samples[j] = time.Since(t)
						if err != nil {
							failures[i] = err
							return
						}
						offsets[j] = off
					}
				}()
			}
			ready.Wait()
			b.ReportAllocs()
			b.ResetTimer()
			close(start)
			donePublishing.Wait()
			b.StopTimer()
			for _, err := range failures {
				if err != nil {
					b.Fatal(err)
				}
			}
			slices.Sort(offsets)
			for i, off := range offsets {
				if off != uint64(i+1) {
					b.Fatalf("expected offset %d, got %d", i+1, off)
				}
			}
			slices.Sort(samples)
			for _, p := range []int{50, 95, 99} {
				d := samples[(p*b.N+99)/100-1]
				b.ReportMetric(float64(d)/float64(time.Microsecond), fmt.Sprintf("p%d-us", p))
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msg/s")
		})
	}
}
