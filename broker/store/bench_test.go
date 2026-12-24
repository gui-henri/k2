package store_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"kafka2/broker/store"
)

// One sequential producer, one Sync per 256-byte event, no network or batching.
func BenchmarkAppendSync(b *testing.B) {
	log, err := store.Open(filepath.Join(b.TempDir(), "events.log"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := log.Close(); err != nil {
			b.Error(err)
		}
	})
	payload := bytes.Repeat([]byte{0x42}, 256)
	samples := make([]time.Duration, b.N)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range samples {
		start := time.Now()
		offset, err := log.Append(payload)
		samples[i] = time.Since(start)
		if err != nil || offset != uint64(i+1) {
			b.Fatalf("append %d: offset=%d err=%v", i+1, offset, err)
		}
	}
	b.StopTimer()
	slices.Sort(samples)
	// Nearest rank, rounded up to the next sample.
	for _, p := range []int{50, 95} {
		d := samples[(p*b.N+99)/100-1]
		b.ReportMetric(float64(d)/float64(time.Microsecond), fmt.Sprintf("p%d-us", p))
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msg/s")
}

func Example() {
	dir, err := os.MkdirTemp("", "k2-example-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "events.log")

	writer, err := store.Open(path)
	if err != nil {
		panic(err)
	}
	offset, err := writer.Append([]byte("pedido.pago"))
	if err != nil {
		writer.Close()
		panic(err)
	}
	if err := writer.Close(); err != nil {
		panic(err)
	}

	reader, err := store.Open(path)
	if err != nil {
		panic(err)
	}
	defer reader.Close()
	body, err := reader.Read(offset)
	if err != nil {
		panic(err)
	}
	fmt.Printf("%d %s\n", offset, body)
	// Output:
	// 1 pedido.pago
}
