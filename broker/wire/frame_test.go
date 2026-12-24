package wire_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
	"testing/iotest"

	"google.golang.org/protobuf/proto"
	"kafka2/broker/pb"
	"kafka2/broker/wire"
)

const maxFrame = 2 << 20

func packet(t *testing.T, m proto.Message) []byte {
	t.Helper()
	body, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte{'K', '2', 1, 0, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(raw[4:], uint32(len(body)))
	return append(raw, body...)
}

type shortWriter struct{ bytes.Buffer }

func (w *shortWriter) Write(p []byte) (int, error) {
	if len(p) > 2 {
		p = p[:2]
	}
	return w.Buffer.Write(p)
}

func TestFragmentedFrames(t *testing.T) {
	first := &pb.Response{RequestId: 99, Code: "RECORD", Payload: []byte{0, 0xff, 10}}
	last := &pb.Response{RequestId: 100, Code: "EMPTY"}
	var buf shortWriter
	expected := append(packet(t, first), packet(t, last)...)
	for _, m := range []*pb.Response{first, last} {
		if err := wire.Write(&buf, m); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(expected, buf.Bytes()) {
		t.Fatal("WIRE_PARTIAL_WRITE")
	}
	r := iotest.OneByteReader(&buf)
	var got pb.Response
	for _, m := range []*pb.Response{first, last} {
		if err := wire.Read(r, &got); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(m, &got) {
			t.Fatal("WIRE_FRAGMENTATION")
		}
	}
	if err := wire.Read(r, &got); err == nil {
		t.Fatal("WIRE_ACCEPTED_EOF")
	}
}

func TestRejectInvalidHeaders(t *testing.T) {
	for _, item := range []struct {
		name  string
		pos   int
		value byte
	}{
		{"magic", 0, 'X'}, {"version", 2, 2}, {"flags", 3, 1},
	} {
		t.Run(item.name, func(t *testing.T) {
			raw := packet(t, &pb.Request{RequestId: 1})
			raw[item.pos] = item.value
			r := bytes.NewReader(raw)
			if wire.Read(r, &pb.Request{}) == nil || r.Len() < len(raw)-8 {
				t.Fatal("WIRE_INVALID_HEADER")
			}
		})
	}
	for _, size := range []uint32{0, maxFrame + 1} {
		raw := packet(t, &pb.Request{RequestId: 1})
		binary.BigEndian.PutUint32(raw[4:], size)
		r := bytes.NewReader(raw)
		if wire.Read(r, &pb.Request{}) == nil || r.Len() < len(raw)-8 {
			t.Fatal("WIRE_SIZE_LIMIT")
		}
	}
}

func TestTruncatedOrInvalidProtobuf(t *testing.T) {
	raw := packet(t, &pb.Request{RequestId: 1})
	for n := 1; n < len(raw); n++ {
		if wire.Read(bytes.NewReader(raw[:n]), &pb.Request{}) == nil {
			t.Fatal("WIRE_TRUNCATED")
		}
	}
	raw[8] = 0
	if wire.Read(bytes.NewReader(raw), &pb.Request{}) == nil {
		t.Fatal("WIRE_BAD_PROTO")
	}
}

func TestFrameBoundaries(t *testing.T) {
	m := &pb.Response{Payload: make([]byte, maxFrame-1, maxFrame)}
	m.Payload = m.Payload[:len(m.Payload)+(maxFrame-proto.Size(m))]
	if proto.Size(m) != maxFrame {
		t.Fatal("incorrect fixture")
	}
	var buf bytes.Buffer
	if err := wire.Write(&buf, m); err != nil {
		t.Fatal(err)
	}
	var got pb.Response
	if err := wire.Read(&buf, &got); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(m, &got) {
		t.Fatal("WIRE_MAX_SIZE")
	}
	m.Payload = append(m.Payload, 1)
	for _, bad := range []*pb.Response{m, {}} {
		if wire.Write(io.Discard, bad) == nil {
			t.Fatal("WIRE_WRITE_SIZE")
		}
	}
}
