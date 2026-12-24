// Package wire transporta mensagens Protobuf em frames K2 sobre um fluxo de bytes.
package wire

import (
	"encoding/binary"
	"errors"
	"io"

	"google.golang.org/protobuf/proto"
)

const (
	// MaxFrame limita o corpo serializado, excluindo o cabeçalho.
	MaxFrame   = 2 << 20
	headerSize = 8
)

var ErrFrame = errors.New("INVALID_FRAME")

// Read consome um único frame. EOF indica fim entre frames. Qualquer outro
// erro invalida a conexão e o chamador deve descartar o resultado.
func Read(r io.Reader, m proto.Message) error {
	if m == nil || !m.ProtoReflect().IsValid() {
		return ErrFrame
	}
	var header [headerSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	if string(header[:2]) != "K2" || header[2] != 1 || header[3] != 0 {
		return ErrFrame
	}
	size := binary.BigEndian.Uint32(header[4:])
	if size == 0 || size > MaxFrame {
		return ErrFrame
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	if err := proto.Unmarshal(body, m); err != nil {
		return ErrFrame
	}
	return nil
}

// Write serializa antes de enviar o cabeçalho. O chamador deve serializar
// escritas concorrentes na mesma conexão e encerrá-la em caso de erro.
func Write(w io.Writer, m proto.Message) error {
	n := proto.Size(m)
	if n <= 0 || n > MaxFrame {
		return ErrFrame
	}
	frame, err := (proto.MarshalOptions{}).MarshalAppend(make([]byte, headerSize, headerSize+n), m)
	if err != nil || len(frame) <= headerSize || len(frame)-headerSize > MaxFrame {
		return ErrFrame
	}
	copy(frame, "K2\x01\x00")
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(frame)-headerSize))
	for len(frame) > 0 {
		written, err := w.Write(frame)
		if err != nil {
			return err
		}
		if written <= 0 || written > len(frame) {
			return io.ErrShortWrite
		}
		frame = frame[written:]
	}
	return nil
}
