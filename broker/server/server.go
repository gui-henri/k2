// Package server serves a single log over loopback TCP.
package server

import (
	"io"
	"net"
	"sync"
	"time"

	"kafka2/broker/pb"
	"kafka2/broker/store"
	"kafka2/broker/wire"
)

func dispatch(log *store.Log, req *pb.Request) *pb.Response {
	out := &pb.Response{RequestId: req.RequestId, Code: "INVALID_REQUEST"}
	if req.RequestId == 0 {
		return out
	}
	switch op := req.Operation.(type) {
	case *pb.Request_Publish:
		payload := op.Publish.GetPayload()
		if len(payload) == 0 || len(payload) > store.MaxPayload {
			return out
		}
		offset, err := log.Append(payload)
		if err != nil {
			out.Code = "STORAGE_ERROR"
			return out
		}
		out.Code = "PUBLISHED"
		out.Offset = offset
	case *pb.Request_Batch:
		payloads := op.Batch.GetPayloads()
		first, err := log.AppendBatch(payloads)
		if err == store.ErrSize {
			return out
		}
		if err != nil {
			out.Code = "STORAGE_ERROR"
			return out
		}
		out.Code = "BATCH_PUBLISHED"
		out.Offset = first
		out.Count = uint32(len(payloads))
	case *pb.Request_Fetch:
		offset := op.Fetch.GetOffset()
		if offset == 0 {
			return out
		}
		body, err := log.Read(offset)
		switch err {
		case io.EOF:
			out.Code = "EMPTY"
		case nil:
			out.Code = "RECORD"
			out.Offset = offset
			out.Payload = body
		default:
			out.Code = "STORAGE_ERROR"
		}
	}
	return out
}

func ServeConn(conn net.Conn, log *store.Log) {
	defer conn.Close()
	for {
		if conn.SetDeadline(time.Now().Add(30*time.Second)) != nil {
			return
		}
		var req pb.Request
		if wire.Read(conn, &req) != nil {
			return
		}
		if wire.Write(conn, dispatch(log, &req)) != nil {
			return
		}
	}
}

// Serve returns after the listener is closed and all handlers have stopped.
func Serve(listener net.Listener, log *store.Log) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, 32)
	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		select {
		case slots <- struct{}{}:
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				ServeConn(conn, log)
			}()
		default:
			conn.Close()
		}
	}
}
