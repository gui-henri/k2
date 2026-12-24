package server_test

import (
	"bytes"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"kafka2/broker/client"
	"kafka2/broker/pb"
	"kafka2/broker/server"
	"kafka2/broker/store"
	"kafka2/broker/wire"
)

func batch(id uint64, bodies [][]byte) *pb.Request {
	return &pb.Request{RequestId: id, Operation: &pb.Request_Batch{Batch: &pb.Batch{Payloads: bodies}}}
}

func localServer(t *testing.T, log *store.Log) string {
	t.Helper()
	ls, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(ls, log) }()
	t.Cleanup(func() {
		ls.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("server shutdown timeout")
		}
	})
	return ls.Addr().String()
}

func batchTCP(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestBatchRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stream")
	many := make([][]byte, 1000)
	for i := range many {
		many[i] = []byte{byte(i), byte(i >> 8)}
	}
	half := bytes.Repeat([]byte{123}, 1<<19)
	large := [][]byte{half, half}
	t.Run("write", func(t *testing.T) {
		c := batchTCP(t, localServer(t, openLog(t, path)))
		first := exchange(t, c, publish(1, []byte("single")), "PUBLISHED")
		if first.Offset != 1 || first.Count != 0 {
			t.Fatal("SERVER_BATCH_SINGLE")
		}
		a := exchange(t, c, batch(2, many), "BATCH_PUBLISHED")
		b := exchange(t, c, batch(3, large), "BATCH_PUBLISHED")
		if a.Count != 1000 || b.Count != 2 {
			t.Fatal("SERVER_BATCH_COUNT")
		}
		if a.Offset != 2 || b.Offset != 1002 {
			t.Fatal("SERVER_BATCH_OFFSET")
		}
	})
	c := batchTCP(t, localServer(t, openLog(t, path)))
	for offset, want := range map[uint64][]byte{1: []byte("single"), 2: many[0], 501: many[499], 1001: many[999], 1002: half, 1003: half} {
		got := exchange(t, c, fetch(100+offset, offset), "RECORD")
		if !bytes.Equal(got.Payload, want) || got.Count != 0 || got.Offset != offset {
			t.Fatal("SERVER_BATCH_RESTART")
		}
	}
	if got := exchange(t, c, publish(2000, []byte("after")), "PUBLISHED"); got.Offset != 1004 {
		t.Fatal("SERVER_BATCH_RESUME")
	}
}

func TestBatchInvalid(t *testing.T) {
	log := openLog(t, filepath.Join(t.TempDir(), "stream"))
	addr := localServer(t, log)
	many := make([][]byte, 1001)
	for i := range many {
		many[i] = []byte{byte(i)}
	}
	for _, req := range []*pb.Request{
		batch(0, [][]byte{{1}}), batch(2, nil), batch(3, [][]byte{[]byte("private-marker"), nil, {2}}),
		batch(4, many), batch(5, [][]byte{make([]byte, 1<<20), {2}}), batch(6, [][]byte{{1}, make([]byte, (1<<20)+1)}),
	} {
		c := batchTCP(t, addr)
		if err := wire.Write(c, req); err != nil {
			t.Fatal(err)
		}
		var res pb.Response
		if err := wire.Read(c, &res); err != nil {
			t.Fatal(err)
		}
		if res.RequestId != req.RequestId || res.Code != "INVALID_REQUEST" || res.Count != 0 || res.Offset != 0 || len(res.Payload) > 0 {
			t.Fatal("SERVER_BATCH_INVALID")
		}
		c.Close()
	}
	if _, err := log.Read(1); err != io.EOF {
		t.Fatal("SERVER_BATCH_PARTIAL")
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	r := exchange(t, batchTCP(t, addr), batch(7, [][]byte{[]byte("private-marker")}), "STORAGE_ERROR")
	if r.Count != 0 || r.Offset != 0 {
		t.Fatal("SERVER_BATCH_STORAGE")
	}
}

func TestBatchPipeline(t *testing.T) {
	addr := localServer(t, openLog(t, filepath.Join(t.TempDir(), "stream")))
	c, err := client.DialWithWindow(addr, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if n, err := c.Publish([]byte("first")); err != nil || n != 1 {
		t.Fatalf("first publish %d %v", n, err)
	}
	type result struct {
		offset uint64
		body   [][]byte
		err    error
	}
	const count = 48
	results := make(chan result, count)
	start := make(chan struct{})
	for i := range count {
		go func() {
			<-start
			body := make([][]byte, 2+i%5)
			for j := range body {
				body[j] = []byte{byte(i), byte(j)}
			}
			off, err := c.PublishBatch(body)
			results <- result{off, body, err}
		}()
	}
	close(start)
	want := map[uint64][]byte{1: []byte("first")}
	total := 1
	for range count {
		var r result
		select {
		case r = <-results:
		case <-time.After(20 * time.Second):
			t.Fatal("pipeline timeout")
		}
		if r.err != nil {
			t.Fatal(r.err)
		}
		total += len(r.body)
		for j, p := range r.body {
			off := r.offset + uint64(j)
			if _, exists := want[off]; exists {
				t.Fatal("SERVER_BATCH_PIPELINE")
			}
			want[off] = p
		}
	}
	for off := uint64(1); off <= uint64(total); off++ {
		got, err := c.Fetch(off)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want[off]) {
			t.Fatal("SERVER_BATCH_PIPELINE")
		}
	}
	if _, err := c.Fetch(uint64(total + 1)); err != io.EOF {
		t.Fatal("SERVER_BATCH_EXTRA")
	}
}
