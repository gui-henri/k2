package store

import (
	"bytes"
	"fmt"
	"hash/crc32"
	"path/filepath"
	"sync"
	"testing"
)

// Keep the checksum and the allocated record observable to the compiler.
var costCRC uint32
var costRecord []byte

func reportCost(b *testing.B, events int) {
	b.StopTimer()
	b.ReportMetric(float64(b.N)*float64(events)/b.Elapsed().Seconds(), "msg/s")
}

func BenchmarkCostCPU(b *testing.B) {
	payload := bytes.Repeat([]byte{0x42}, 256)
	h := header(1, uint32(len(payload)), crc32.Checksum(payload, castagnoli))
	b.Run("CRC32C", func(b *testing.B) {
		// Two checksums per event, without header construction.
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			costCRC = crc32.Checksum(payload, castagnoli) ^ crc32.Checksum(h[:20], castagnoli)
		}
		reportCost(b, 1)
	})
	b.Run("AllocCopy", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			record := make([]byte, len(h)+len(payload))
			copy(record, h[:])
			copy(record[len(h):], payload)
			costRecord = record
		}
		reportCost(b, 1)
	})
	b.Run("Mutex", func(b *testing.B) {
		var mu sync.Mutex
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			mu.Lock()
			mu.Unlock()
		}
		reportCost(b, 1)
	})
}

// Reuse a pre-encoded block at increasing positions. Offsets inside the block
// repeat, so these scratch files measure raw I/O and are not recoverable logs.
func BenchmarkCostDisk(b *testing.B) {
	payload := bytes.Repeat([]byte{0x42}, 256)
	for _, events := range []int{1, 100} {
		block := make([]byte, 0, events*(headerSize+len(payload)))
		for i := 0; i < events; i++ {
			h := header(uint64(i+1), uint32(len(payload)), crc32.Checksum(payload, castagnoli))
			block = append(block, h[:]...)
			block = append(block, payload...)
		}
		for _, syncWrite := range []bool{false, true} {
			name := fmt.Sprintf("%dB/WriteAt", len(block))
			if syncWrite {
				name += "+Sync"
			}
			b.Run(name, func(b *testing.B) {
				f, err := openExclusive(filepath.Join(b.TempDir(), "scratch.bin"))
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() {
					if err := f.Close(); err != nil {
						b.Error(err)
					}
				})
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := f.WriteAt(block, int64(i)*int64(len(block))); err != nil {
						b.Fatal(err)
					}
					if syncWrite {
						if err := f.Sync(); err != nil {
							b.Fatal(err)
						}
					}
				}
				reportCost(b, events)
				// Drain buffered writes outside the timer before the next run.
				if !syncWrite {
					if err := f.Sync(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
