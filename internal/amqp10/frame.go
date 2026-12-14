package amqp10

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	ProtocolHeader = "AMQP\x00\x01\x00\x00"
	SASLHeader     = "AMQP\x03\x01\x00\x00"

	FrameAMQP = 0
	FrameSASL = 1
)

// frame is an AMQP 1.0 frame.
type frame struct {
	Type    byte
	Channel uint16
	Desc    uint64
	Fields  []any
	Payload []byte
	// Perf is the encoded performative, to decode again where the order and
	// types of map keys matter (an attach's filter set).
	Perf []byte
	// Empty marks a frame without a performative (a heartbeat).
	Empty bool
}

func readFrame(br *bufio.Reader, max uint32) (*frame, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(hdr[0:4])
	if size < 8 || size > max {
		return nil, fmt.Errorf("amqp10: invalid frame size %d", size)
	}
	doff := int(hdr[4])
	if doff < 2 {
		return nil, errors.New("amqp10: invalid data offset")
	}
	if doff*4 > int(size) {
		return nil, errors.New("amqp10: invalid frame layout")
	}
	body := make([]byte, int(size)-8)
	if _, err := io.ReadFull(br, body); err != nil {
		return nil, err
	}
	perfStart := doff*4 - 8
	if perfStart < 0 || perfStart > len(body) {
		return nil, errors.New("amqp10: invalid data offset")
	}
	if perfStart == len(body) {
		return &frame{Type: hdr[5], Channel: binary.BigEndian.Uint16(hdr[6:8]), Empty: true}, nil
	}
	d := newDecoder(body[perfStart:])
	v := d.value()
	if d.err != nil {
		return nil, d.err
	}
	desc, ok := v.(described)
	if !ok {
		return nil, errors.New("amqp10: frame does not contain a performative")
	}
	f := &frame{Type: hdr[5], Channel: binary.BigEndian.Uint16(hdr[6:8]), Payload: body[perfStart+d.pos:],
		Perf: body[perfStart : perfStart+d.pos]}
	switch x := desc.Desc.(type) {
	case uint64:
		f.Desc = x
	case uint32:
		f.Desc = uint64(x)
	default:
		return nil, fmt.Errorf("amqp10: unsupported performative descriptor %T", desc.Desc)
	}
	f.Fields = asList(desc.Value)
	return f, nil
}

func encodeFrame(typ byte, channel uint16, desc uint64, fields []any, payload []byte) []byte {
	e := &encoder{}
	e.value(described{Desc: desc, Value: fields})
	perf := e.b
	size := 8 + len(perf) + len(payload)
	out := make([]byte, size)
	binary.BigEndian.PutUint32(out[0:4], uint32(size))
	out[4] = 2 // no extended header
	out[5] = typ
	binary.BigEndian.PutUint16(out[6:8], channel)
	copy(out[8:], perf)
	copy(out[8+len(perf):], payload)
	return out
}

// Performative descriptors.
const (
	perfOpen           = 0x10
	perfBegin          = 0x11
	perfAttach         = 0x12
	perfFlow           = 0x13
	perfTransfer       = 0x14
	perfDisposition    = 0x15
	perfDetach         = 0x16
	perfEnd            = 0x17
	perfClose          = 0x18
	perfSASLMechanisms = 0x40
	perfSASLInit       = 0x41
	perfSASLChallenge  = 0x42
	perfSASLResponse   = 0x43
	perfSASLOutcome    = 0x44
)

const (
	descSource   = 0x28
	descTarget   = 0x29
	descAccepted = 0x24
	descRejected = 0x25
	descReleased = 0x26
	descModified = 0x27
)
