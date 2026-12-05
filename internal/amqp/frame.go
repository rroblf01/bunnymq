package amqp

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Frame is an AMQP 0-9-1 frame.
type Frame struct {
	Type    uint8
	Channel uint16
	Payload []byte
}

// ReadFrame reads one frame, enforcing the negotiated maximum frame size.
func ReadFrame(br *bufio.Reader, maxFrame uint32) (*Frame, error) {
	var hdr [7]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(hdr[3:7])
	if maxFrame == 0 {
		maxFrame = 128 << 20
	}
	if size > maxFrame-8 {
		return nil, fmt.Errorf("amqp: frame too large (%d bytes)", size)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(br, payload); err != nil {
		return nil, err
	}
	var end [1]byte
	if _, err := io.ReadFull(br, end[:]); err != nil {
		return nil, err
	}
	if end[0] != FrameEnd {
		return nil, errors.New("amqp: invalid frame end marker")
	}
	return &Frame{Type: hdr[0], Channel: binary.BigEndian.Uint16(hdr[1:3]), Payload: payload}, nil
}

// EncodeFrame serializes a frame into a new byte slice.
func EncodeFrame(typ uint8, channel uint16, payload []byte) []byte {
	buf := make([]byte, 8+len(payload))
	buf[0] = typ
	binary.BigEndian.PutUint16(buf[1:3], channel)
	binary.BigEndian.PutUint32(buf[3:7], uint32(len(payload)))
	copy(buf[7:], payload)
	buf[7+len(payload)] = FrameEnd
	return buf
}

// EncodeMethod builds a method frame payload from a class, method and encoded
// arguments.
func EncodeMethod(classID, methodID uint16, args []byte) []byte {
	buf := make([]byte, 4+len(args))
	binary.BigEndian.PutUint16(buf[0:2], classID)
	binary.BigEndian.PutUint16(buf[2:4], methodID)
	copy(buf[4:], args)
	return buf
}

// DecodeMethod splits a method frame payload into class, method and arguments.
func DecodeMethod(payload []byte) (uint16, uint16, *Reader, error) {
	if len(payload) < 4 {
		return 0, 0, nil, errors.New("amqp: method frame too short")
	}
	classID := binary.BigEndian.Uint16(payload[0:2])
	methodID := binary.BigEndian.Uint16(payload[2:4])
	return classID, methodID, NewReader(payload[4:]), nil
}
