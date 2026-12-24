package client_test

import (
	"bytes"
	"io"
	"net"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"kafka2/broker/client"
	"kafka2/broker/pb"
	"kafka2/broker/server"
	"kafka2/broker/store"
	"kafka2/broker/wire"
)

func listenPipeline(t *testing.T) *net.TCPListener {
	t.Helper()
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	if err = l.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return l
}

func TestWindowBounds(t *testing.T) {
	l := listenPipeline(t)
	for _, n := range []int{-1, 0, 17} {
		c, err := client.DialWithWindow(l.Addr().String(), n)
		if c != nil {
			c.Close()
		}
		if c != nil || err == nil {
			t.Fatal("CLIENT_WINDOW_RANGE")
		}
	}
	for _, n := range []int{1, 16} {
		c, err := client.DialWithWindow(l.Addr().String(), n)
		if err != nil {
			t.Fatal(err)
		}
		c.Close()
	}
}

// A zero window here selects the default Dial constructor.
func pipeline(t *testing.T, window int) (*client.Client, net.Conn, *net.TCPListener) {
	t.Helper()
	l := listenPipeline(t)
	var c *client.Client
	var err error
	if window == 0 {
		c, err = client.Dial(l.Addr().String())
	} else {
		c, err = client.DialWithWindow(l.Addr().String(), window)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	peer, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	if err = peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c, peer, l
}

func sendBatch(c *client.Client, items [][]byte) <-chan outcome {
	result := make(chan outcome, 1)
	go func() {
		off, err := c.PublishBatch(items)
		result <- outcome{off, err}
	}()
	return result
}

func waitBatch(t *testing.T, result <-chan outcome) outcome {
	t.Helper()
	select {
	case r := <-result:
		return r
	case <-time.After(4 * time.Second):
		t.Fatal("timeout waiting for pending publication")
	}
	return outcome{}
}

func readBatch(t *testing.T, peer net.Conn, items [][]byte) uint64 {
	t.Helper()
	var req pb.Request
	if err := wire.Read(peer, &req); err != nil {
		t.Fatal(err)
	}
	if req.RequestId == 0 || !slices.EqualFunc(req.GetBatch().GetPayloads(), items, bytes.Equal) {
		t.Fatal("CLIENT_BATCH_BODY")
	}
	return req.RequestId
}

func replyBatch(t *testing.T, peer net.Conn, id, offset uint64, count uint32) {
	t.Helper()
	if err := wire.Write(peer, &pb.Response{RequestId: id, Code: "BATCH_PUBLISHED", Offset: offset, Count: count}); err != nil {
		t.Fatal(err)
	}
}

func TestBatchReplyCount(t *testing.T) {
	c, peer, _ := pipeline(t, 2)
	items := [][]byte{{1}, {2}}
	result := sendBatch(c, items)
	id := readBatch(t, peer, items)
	replyBatch(t, peer, id, 42, 1)
	got := waitBatch(t, result)
	if got.err == nil || got.err.Error() != "OUTCOME_UNKNOWN" || got.offset != 0 {
		t.Fatal("CLIENT_BATCH_COUNT")
	}
}

func TestBatchReplyOffsets(t *testing.T) {
	for _, off := range []uint64{0, ^uint64(0)} {
		c, peer, _ := pipeline(t, 1)
		items := [][]byte{{1}, {2}}
		result := sendBatch(c, items)
		id := readBatch(t, peer, items)
		replyBatch(t, peer, id, off, 2)
		got := waitBatch(t, result)
		if got.err == nil || got.err.Error() != "OUTCOME_UNKNOWN" || got.offset != 0 {
			t.Fatal("CLIENT_BATCH_OFFSETS")
		}
	}
}

func TestBatchLimits(t *testing.T) {
	c, peer, _ := pipeline(t, 2)
	many := make([][]byte, 1001)
	for i := range many {
		many[i] = []byte{42}
	}
	large := make([]byte, 1<<20)
	for _, items := range [][][]byte{nil, {{1}, nil}, many, {large, {1}}} {
		got := waitBatch(t, sendBatch(c, items))
		if got.err == nil || got.err.Error() != "INVALID_REQUEST" || got.offset != 0 {
			t.Fatal("CLIENT_BATCH_LIMIT")
		}
	}
	for _, items := range [][][]byte{many[:1000], {large[:512], large[512:]}} {
		result := sendBatch(c, items)
		id := readBatch(t, peer, items)
		replyBatch(t, peer, id, 1001, uint32(len(items)))
		got := waitBatch(t, result)
		if got.err != nil || got.offset != 1001 {
			t.Fatal("CLIENT_BATCH_BOUNDARY")
		}
	}
}

func TestPipelineWindow(t *testing.T) {
	for _, window := range []int{0, 2} {
		c, peer, _ := pipeline(t, window)
		n := max(1, window)
		results := make([]<-chan outcome, n+1)
		ids := make([]uint64, n+1)
		for i := range n {
			items := [][]byte{{byte(i)}}
			results[i] = sendBatch(c, items)
			ids[i] = readBatch(t, peer, items)
			if slices.Contains(ids[:i], ids[i]) {
				t.Fatal("CLIENT_REUSED_ID")
			}
		}
		extra := [][]byte{{42}}
		results[n] = sendBatch(c, extra)
		if err := peer.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		var first [1]byte
		if got, err := peer.Read(first[:]); got > 0 || err == nil {
			t.Fatal("CLIENT_WINDOW_OVERRUN")
		} else if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
			t.Fatal(err)
		}
		if err := peer.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		replyBatch(t, peer, ids[0], 11, 1)
		ids[n] = readBatch(t, peer, extra)
		for i := 1; i <= n; i++ {
			replyBatch(t, peer, ids[i], uint64(11+i), 1)
		}
		for i, result := range results {
			got := waitBatch(t, result)
			if got.err != nil || got.offset != uint64(11+i) {
				t.Fatal("CLIENT_FIFO")
			}
		}
	}
}

func TestPipelineFailure(t *testing.T) {
	for _, mode := range []string{"out-of-order", "lost", "close"} {
		t.Run(mode, func(t *testing.T) {
			c, peer, l := pipeline(t, 2)
			items := [][]byte{{1}}
			a := sendBatch(c, items)
			readBatch(t, peer, items)
			b := sendBatch(c, items)
			secondID := readBatch(t, peer, items)
			waiting := sendBatch(c, items)
			switch mode {
			case "out-of-order":
				replyBatch(t, peer, secondID, 11, 1)
			case "lost":
				peer.Close()
			case "close":
				c.Close()
			}
			for _, result := range []<-chan outcome{a, b} {
				got := waitBatch(t, result)
				if got.err == nil || got.err.Error() != "OUTCOME_UNKNOWN" || got.offset != 0 {
					t.Fatal("CLIENT_PENDING_UNKNOWN")
				}
			}
			if got := waitBatch(t, waiting); got.err == nil || got.err.Error() != "UNAVAILABLE" || got.offset != 0 {
				t.Fatal("CLIENT_WAITING_CONFIRMED")
			}
			assertNoRedial(t, l)
		})
	}
}

func assertNoRedial(t *testing.T, l *net.TCPListener) {
	t.Helper()
	if err := l.SetDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	conn, err := l.Accept()
	if err == nil {
		conn.Close()
		t.Fatal("CLIENT_PIPELINE_RETRY")
	}
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatal(err)
	}
}

// Preserve the broker's reply for inspection but never put it on the socket.
type dropReply struct {
	net.Conn
	captured bytes.Buffer
}

func (c *dropReply) Write(p []byte) (int, error) {
	c.captured.Write(p)
	c.Close()
	return 0, net.ErrClosed
}

func TestBatchLostAfterCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.k2")
	log, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	c, peer, l := pipeline(t, 2)
	dropped := &dropReply{Conn: peer}
	items := [][]byte{{1, 2, 3}, {255, 0}}
	result := sendBatch(c, items)
	server.ServeConn(dropped, log)
	var reply pb.Response
	if err := wire.Read(&dropped.captured, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Code != "BATCH_PUBLISHED" || reply.Offset != 1 || reply.Count != uint32(len(items)) {
		t.Fatal("CLIENT_NO_DURABLE_REPLY")
	}
	if got := waitBatch(t, result); got.err == nil || got.err.Error() != "OUTCOME_UNKNOWN" || got.offset != 0 {
		t.Fatal("CLIENT_FALSE_COMMIT")
	}
	assertNoRedial(t, l)
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for i, want := range items {
		got, err := reopened.Read(uint64(i + 1))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatal("CLIENT_COMMIT_MISSING")
		}
	}
	if _, err := reopened.Read(uint64(len(items) + 1)); err != io.EOF {
		t.Fatal("CLIENT_COMMIT_DUPLICATE")
	}
}
