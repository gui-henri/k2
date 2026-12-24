// Local comparison worker. Verification and setup are outside the timer.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"kafka2/broker/client"
	"kafka2/broker/server"
	"kafka2/broker/store"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"time"
)

func run() error {
	backend := flag.String("backend", "store", "store or tcp")
	size := flag.Int("batch", 100, "events per call")
	seconds := flag.Int("seconds", 3, "timed interval")
	flag.Parse()
	if (*backend != "store" && *backend != "tcp") || (*size != 1 && *size != 100) || *seconds < 1 || *seconds > 60 {
		return fmt.Errorf("invalid arguments")
	}
	dir, err := os.MkdirTemp("", "k2-compare-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "events.k2")
	log, err := store.Open(path)
	if err != nil {
		return err
	}
	defer log.Close()
	payload := bytes.Repeat([]byte{42}, 256)
	batch := make([][]byte, *size)
	for i := range batch {
		batch[i] = payload
	}
	var publish func() (uint64, error)
	var shutdown func()
	if *backend == "store" {
		publish = func() (uint64, error) { return log.AppendBatch(batch) }
		shutdown = func() {}
	} else {
		ln, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			return e
		}
		done := make(chan struct{})
		go func() { defer close(done); server.Serve(ln, log) }()
		c, e := client.Dial(ln.Addr().String())
		if e != nil {
			ln.Close()
			<-done
			return e
		}
		shutdown = func() { c.Close(); ln.Close(); <-done }
		publish = func() (uint64, error) { return c.PublishBatch(batch) }
	}
	defer shutdown()
	times := make([]float64, 0, 20000)
	begin := time.Now()
	for time.Since(begin) < time.Duration(*seconds)*time.Second {
		start := time.Now()
		off, e := publish()
		elapsed := time.Since(start)
		if e != nil {
			return e
		}
		if off != uint64(len(times)*(*size)+1) {
			return fmt.Errorf("offset mismatch")
		}
		times = append(times, float64(elapsed)/1e6)
	}
	elapsed := time.Since(begin).Seconds()
	shutdown()
	shutdown = func() {}
	if err := log.Close(); err != nil {
		return err
	}
	n := len(times) * (*size)
	verify, e := store.Open(path)
	if e != nil {
		return e
	}
	defer verify.Close()
	for i := 1; i <= n; i++ {
		got, e := verify.Read(uint64(i))
		if e != nil || !bytes.Equal(got, payload) {
			return fmt.Errorf("readback mismatch")
		}
	}
	if _, e := verify.Read(uint64(n + 1)); e != io.EOF {
		return fmt.Errorf("unexpected suffix")
	}
	info, e := os.Stat(path)
	if e != nil {
		return e
	}
	slices.Sort(times)
	quantile := func(p int) float64 { return times[(p*len(times)+99)/100-1] }
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"backend": *backend, "batch": *size, "events": n, "seconds": elapsed, "eventsPerSecond": float64(n) / elapsed,
		"p50ms": quantile(50), "p95ms": quantile(95), "p99ms": quantile(99), "fileBytes": info.Size(),
		"verified": n, "runtime": runtime.Version(),
	})
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "COMPARISON_FAILED")
		os.Exit(1)
	}
}
