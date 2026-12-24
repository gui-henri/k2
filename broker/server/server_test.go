package server_test

import (
	"bytes"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"kafka2/broker/pb"
	"kafka2/broker/server"
	"kafka2/broker/store"
	"kafka2/broker/wire"
)

func openLog(t *testing.T, path string) *store.Log {
	t.Helper()
	log, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	return log
}

func connect(t *testing.T, log *store.Log) net.Conn {
	t.Helper()
	client, peer := net.Pipe()
	if err := client.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.ServeConn(peer, log)
	}()
	t.Cleanup(func() {
		client.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("server failed to terminate")
		}
	})
	return client
}

func publish(id uint64, payload []byte) *pb.Request {
	return &pb.Request{RequestId: id, Operation: &pb.Request_Publish{Publish: &pb.Publish{Payload: payload}}}
}

func fetch(id, offset uint64) *pb.Request {
	return &pb.Request{RequestId: id, Operation: &pb.Request_Fetch{Fetch: &pb.Fetch{Offset: offset}}}
}

func exchange(t *testing.T, conn net.Conn, req *pb.Request, code string) *pb.Response {
	t.Helper()
	if err := wire.Write(conn, req); err != nil {
		t.Fatal(err)
	}
	var got pb.Response
	if err := wire.Read(conn, &got); err != nil {
		t.Fatal(err)
	}
	if got.RequestId != req.RequestId {
		t.Fatal("SERVER_REQUEST_ID")
	}
	if got.Code != code {
		if code == "STORAGE_ERROR" {
			t.Fatal("SERVER_STORAGE_CODE")
		}
		t.Fatalf("SERVER_CODE expected %s", code)
	}
	if code != "RECORD" && len(got.Payload) > 0 {
		t.Fatal("SERVER_LEAK")
	}
	return &got
}

func TestPublishFetchRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stream")
	log := openLog(t, path)
	conn := connect(t, log)
	exchange(t, conn, fetch(1, 1), "EMPTY")
	data := [][]byte{{0, 255, 0, 10}, []byte("second"), []byte("second")}
	for i, payload := range data {
		got := exchange(t, conn, publish(uint64(2+i), payload), "PUBLISHED")
		if got.Offset != uint64(i+1) {
			t.Fatal("SERVER_OFFSET")
		}
	}
	conn.Close()
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	conn = connect(t, openLog(t, path))
	for i, payload := range data {
		offset := uint64(i + 1)
		got := exchange(t, conn, fetch(100+offset, offset), "RECORD")
		if got.Offset != offset || !bytes.Equal(payload, got.Payload) {
			t.Fatal("SERVER_RESTART")
		}
	}
	exchange(t, conn, fetch(105, 4), "EMPTY")
}

func TestClosedStore(t *testing.T) {
	log := openLog(t, filepath.Join(t.TempDir(), "stream"))
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	exchange(t, connect(t, log), publish(7, []byte("private-marker")), "STORAGE_ERROR")
	exchange(t, connect(t, log), fetch(8, 1), "STORAGE_ERROR")
}

func TestInvalidRequests(t *testing.T) {
	log := openLog(t, filepath.Join(t.TempDir(), "stream"))
	for _, req := range []*pb.Request{
		{RequestId: 1}, publish(0, []byte("private-marker")), publish(2, nil),
		publish(3, make([]byte, 1<<20+1)), fetch(4, 0),
	} {
		conn := connect(t, log)
		exchange(t, conn, req, "INVALID_REQUEST")
		conn.Close()
	}
	conn := connect(t, log)
	exchange(t, conn, fetch(5, 1), "EMPTY")
	if got := exchange(t, conn, publish(6, make([]byte, 1<<20)), "PUBLISHED"); got.Offset != 1 {
		t.Fatal("SERVER_INVALID_APPEND")
	}
}

func TestMalformedFrameClosesConnection(t *testing.T) {
	log := openLog(t, filepath.Join(t.TempDir(), "stream"))
	conn := connect(t, log)
	if _, err := conn.Write([]byte{'K', '2', 1, 1, 0, 0, 0, 4}); err != nil {
		t.Fatal(err)
	}
	var buf [1]byte
	if n, err := conn.Read(buf[:]); n != 0 || err != io.EOF {
		t.Fatal("expected connection close")
	}
	exchange(t, connect(t, log), fetch(2, 1), "EMPTY")
}
