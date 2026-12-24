package client_test

import (
	"net"
	"testing"
	"time"

	"kafka2/broker/client"
	"kafka2/broker/pb"
	"kafka2/broker/wire"
)

type outcome struct {
	offset uint64
	err    error
}

func startPublish(t *testing.T) (*net.TCPListener, net.Conn, uint64, <-chan outcome) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	cli, err := client.Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cli.Close() })
	deadline := time.Now().Add(5 * time.Second)
	if err = listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	if err = peer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	done := make(chan outcome, 1)
	go func() {
		offset, err := cli.Publish([]byte("synthetic"))
		done <- outcome{offset, err}
	}()
	var req pb.Request
	if err = wire.Read(peer, &req); err != nil {
		t.Fatal(err)
	}
	if req.RequestId == 0 || string(req.GetPublish().GetPayload()) != "synthetic" {
		t.Fatal("CLIENT_BAD_PUBLISH")
	}
	return listener, peer, req.RequestId, done
}

func TestRejectWrongID(t *testing.T) {
	_, peer, id, done := startPublish(t)
	if err := wire.Write(peer, &pb.Response{RequestId: id + 1, Offset: 1, Code: "PUBLISHED"}); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err == nil || got.err.Error() != "OUTCOME_UNKNOWN" || got.offset != 0 {
		t.Fatal("CLIENT_WRONG_ID")
	}
}

func TestLostResponseNoRetry(t *testing.T) {
	listener, peer, _, done := startPublish(t)
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err == nil || got.err.Error() != "OUTCOME_UNKNOWN" || got.offset != 0 {
		t.Fatal("CLIENT_LOST_RESPONSE")
	}
	if err := listener.SetDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	retry, err := listener.Accept()
	if err == nil {
		retry.Close()
		t.Fatal("CLIENT_AUTO_RETRY")
	}
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatal(err)
	}
}

func TestLoopbackOnly(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:8080", "[::]:8080", "192.0.2.1:8080", "host.invalid:8080"} {
		if client.Local(addr) {
			t.Fatal("CLIENT_NONLOCAL")
		}
	}
	for _, addr := range []string{"127.0.0.1:8080", "[::1]:8080"} {
		if !client.Local(addr) {
			t.Fatal("CLIENT_LOCAL")
		}
	}
	if conn, err := client.Dial("0.0.0.0:0"); err == nil || err.Error() != "LOCAL_ONLY" {
		if conn != nil {
			conn.Close()
		}
		t.Fatal("CLIENT_DIAL_NONLOCAL")
	}
}
