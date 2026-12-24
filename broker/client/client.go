// Package client pipelines requests on a persistent loopback connection.
package client

import (
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	"kafka2/broker/pb"
	"kafka2/broker/wire"
)

type Client struct {
	conn   net.Conn
	slots  chan struct{}
	closed chan struct{}
	once   sync.Once

	// Send order defines both request IDs and the order of read turns.
	send sync.Mutex
	seq  uint64
	tail chan struct{}
}

func Local(addr string) bool {
	endpoint, err := netip.ParseAddrPort(addr)
	return err == nil && endpoint.Addr().IsLoopback() && endpoint.Addr().Zone() == ""
}

func Dial(addr string) (*Client, error) {
	return DialWithWindow(addr, 1)
}

// DialWithWindow allows up to window outstanding calls on one connection.
func DialWithWindow(addr string, window int) (*Client, error) {
	if window < 1 || window > 16 {
		return nil, errors.New("INVALID_WINDOW")
	}
	if !Local(addr) {
		return nil, errors.New("LOCAL_ONLY")
	}
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, errors.New("UNAVAILABLE")
	}
	return &Client{conn: conn, slots: make(chan struct{}, window), closed: make(chan struct{})}, nil
}

func (c *Client) Close() error {
	var err error
	c.once.Do(func() {
		close(c.closed)
		err = c.conn.Close()
	})
	return err
}

// Even a partially written frame has an uncertain outcome.
type trackedWriter struct {
	conn net.Conn
	sent bool
}

func (w *trackedWriter) Write(p []byte) (int, error) {
	n, err := w.conn.Write(p)
	if n > 0 {
		w.sent = true
	}
	return n, err
}

// A lost response leaves publication uncertain. Never retry implicitly.
func (c *Client) call(req *pb.Request) (*pb.Response, error) {
	c.send.Lock()
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	case <-c.closed:
		c.send.Unlock()
		return nil, errors.New("UNAVAILABLE")
	}
	deadline := time.Now().Add(10 * time.Second)
	select {
	case <-c.closed:
		c.send.Unlock()
		return nil, errors.New("UNAVAILABLE")
	default:
	}
	c.seq++
	req.RequestId = c.seq
	w := trackedWriter{conn: c.conn}
	if c.conn.SetWriteDeadline(deadline) != nil || wire.Write(&w, req) != nil {
		c.Close()
		c.send.Unlock()
		if w.sent {
			return nil, errors.New("OUTCOME_UNKNOWN")
		}
		return nil, errors.New("UNAVAILABLE")
	}
	prev, done := c.tail, make(chan struct{})
	c.tail = done
	c.send.Unlock()

	// Only the head may change the read deadline. Later sends never extend
	// the deadline of an earlier call. Release the read turn before its slot.
	defer close(done)
	if prev != nil {
		<-prev
	}
	var res pb.Response
	if c.conn.SetReadDeadline(deadline) == nil &&
		wire.Read(c.conn, &res) == nil && res.RequestId == req.RequestId {
		switch res.Code {
		case "INVALID_REQUEST", "STORAGE_ERROR":
			if res.Offset == 0 && res.Count == 0 && len(res.Payload) == 0 {
				return nil, errors.New(res.Code)
			}
		case "PUBLISHED":
			if req.GetPublish() != nil && res.Offset > 0 && res.Count == 0 && len(res.Payload) == 0 {
				return &res, nil
			}
		case "BATCH_PUBLISHED":
			count := len(req.GetBatch().GetPayloads())
			if count > 0 && res.Count == uint32(count) && len(res.Payload) == 0 &&
				res.Offset > 0 && res.Offset <= ^uint64(0)-uint64(count-1) {
				return &res, nil
			}
		case "RECORD":
			if req.GetFetch() != nil && res.Offset == req.GetFetch().Offset && res.Count == 0 &&
				len(res.Payload) > 0 && len(res.Payload) <= 1<<20 {
				return &res, nil
			}
		case "EMPTY":
			if req.GetFetch() != nil && res.Offset == 0 && res.Count == 0 && len(res.Payload) == 0 {
				return nil, io.EOF
			}
		}
	}
	c.Close()
	return nil, errors.New("OUTCOME_UNKNOWN")
}

// PublishBatch returns the first offset of the contiguous records. A lost
// reply is not proof that no records were appended.
func (c *Client) PublishBatch(payloads [][]byte) (uint64, error) {
	if len(payloads) == 0 || len(payloads) > 1000 {
		return 0, errors.New("INVALID_REQUEST")
	}
	remaining := 1 << 20
	for _, payload := range payloads {
		if len(payload) == 0 || len(payload) > remaining {
			return 0, errors.New("INVALID_REQUEST")
		}
		remaining -= len(payload)
	}
	res, err := c.call(&pb.Request{Operation: &pb.Request_Batch{Batch: &pb.Batch{Payloads: payloads}}})
	if err != nil {
		return 0, err
	}
	return res.Offset, nil
}

func (c *Client) Publish(data []byte) (uint64, error) {
	if len(data) == 0 || len(data) > 1<<20 {
		return 0, errors.New("INVALID_REQUEST")
	}
	res, err := c.call(&pb.Request{Operation: &pb.Request_Publish{Publish: &pb.Publish{Payload: data}}})
	if err != nil {
		return 0, err
	}
	return res.Offset, nil
}

func (c *Client) Fetch(offset uint64) ([]byte, error) {
	if offset == 0 {
		return nil, errors.New("INVALID_REQUEST")
	}
	res, err := c.call(&pb.Request{Operation: &pb.Request_Fetch{Fetch: &pb.Fetch{Offset: offset}}})
	if err != nil {
		return nil, err
	}
	return res.Payload, nil
}
