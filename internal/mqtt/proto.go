package mqtt

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Packet types.
const (
	CONNECT     = 1
	CONNACK     = 2
	PUBLISH     = 3
	PUBACK      = 4
	PUBREC      = 5
	PUBREL      = 6
	PUBCOMP     = 7
	SUBSCRIBE   = 8
	SUBACK      = 9
	UNSUBSCRIBE = 10
	UNSUBACK    = 11
	PINGREQ     = 12
	PINGRESP    = 13
	DISCONNECT  = 14
	AUTH        = 15
)

type reader struct {
	b   []byte
	pos int
	err error
}

func (r *reader) remain() int { return len(r.b) - r.pos }

func (r *reader) u8() uint8 {
	if r.err != nil || r.pos+1 > len(r.b) {
		r.err = io.ErrUnexpectedEOF
		return 0
	}
	v := r.b[r.pos]
	r.pos++
	return v
}

func (r *reader) u16() uint16 {
	if r.err != nil || r.pos+2 > len(r.b) {
		r.err = io.ErrUnexpectedEOF
		return 0
	}
	v := binary.BigEndian.Uint16(r.b[r.pos:])
	r.pos += 2
	return v
}

func (r *reader) u32() uint32 {
	if r.err != nil || r.pos+4 > len(r.b) {
		r.err = io.ErrUnexpectedEOF
		return 0
	}
	v := binary.BigEndian.Uint32(r.b[r.pos:])
	r.pos += 4
	return v
}

func (r *reader) varint() uint32 {
	var mult uint32 = 1
	var value uint32
	for i := 0; i < 4; i++ {
		b := r.u8()
		if r.err != nil {
			return 0
		}
		value += uint32(b&0x7f) * mult
		if b&0x80 == 0 {
			return value
		}
		mult *= 128
	}
	r.err = errors.New("mqtt: malformed variable integer")
	return 0
}

func (r *reader) utf8() string {
	n := int(r.u16())
	if r.err != nil {
		return ""
	}
	if n < 0 || r.pos+n > len(r.b) {
		r.err = io.ErrUnexpectedEOF
		return ""
	}
	s := string(r.b[r.pos : r.pos+n])
	r.pos += n
	return s
}

func (r *reader) binaryData() []byte {
	n := int(r.u16())
	if r.err != nil {
		return nil
	}
	if n < 0 || r.pos+n > len(r.b) {
		r.err = io.ErrUnexpectedEOF
		return nil
	}
	b := r.b[r.pos : r.pos+n]
	r.pos += n
	return append([]byte(nil), b...)
}

func (r *reader) rest() []byte {
	if r.err != nil {
		return nil
	}
	b := r.b[r.pos:]
	r.pos = len(r.b)
	return b
}

type writer struct {
	b []byte
}

func (w *writer) u8(v uint8)   { w.b = append(w.b, v) }
func (w *writer) u16(v uint16) { w.b = binary.BigEndian.AppendUint16(w.b, v) }
func (w *writer) u32(v uint32) { w.b = binary.BigEndian.AppendUint32(w.b, v) }

func (w *writer) varint(v uint32) {
	for {
		b := uint8(v % 128)
		v /= 128
		if v > 0 {
			b |= 0x80
		}
		w.b = append(w.b, b)
		if v == 0 {
			return
		}
	}
}

func (w *writer) utf8(s string) {
	if len(s) > 65535 {
		s = s[:65535]
	}
	w.u16(uint16(len(s)))
	w.b = append(w.b, s...)
}

func (w *writer) binaryData(b []byte) {
	if len(b) > 65535 {
		b = b[:65535]
	}
	w.u16(uint16(len(b)))
	w.b = append(w.b, b...)
}

func (w *writer) raw(b []byte) { w.b = append(w.b, b...) }

// readPacket reads a fixed header and payload from the connection.
func readPacket(br *bufio.Reader) (byte, []byte, error) {
	h, err := br.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	var mult uint32 = 1
	var length uint32
	for i := 0; i < 4; i++ {
		b, err := br.ReadByte()
		if err != nil {
			return 0, nil, err
		}
		length += uint32(b&0x7f) * mult
		if b&0x80 == 0 {
			if length > 64<<20 {
				return 0, nil, fmt.Errorf("mqtt: packet too large (%d)", length)
			}
			payload := make([]byte, length)
			if _, err := io.ReadFull(br, payload); err != nil {
				return 0, nil, err
			}
			return h, payload, nil
		}
		mult *= 128
	}
	return 0, nil, errors.New("mqtt: malformed remaining length")
}

func encodePacket(header byte, payload []byte) []byte {
	out := make([]byte, 0, len(payload)+5)
	out = append(out, header)
	length := uint32(len(payload))
	for {
		b := uint8(length % 128)
		length /= 128
		if length > 0 {
			b |= 0x80
		}
		out = append(out, b)
		if length == 0 {
			break
		}
	}
	out = append(out, payload...)
	return out
}

// Property identifiers used by MQTT 5.
const (
	propPayloadFormat        = 0x01
	propMessageExpiry        = 0x02
	propContentType          = 0x03
	propResponseTopic        = 0x08
	propCorrelationData      = 0x09
	propSubscriptionID       = 0x0B
	propSessionExpiry        = 0x11
	propAssignedClientID     = 0x12
	propServerKeepAlive      = 0x13
	propAuthMethod           = 0x15
	propAuthData             = 0x16
	propRequestProblemInfo   = 0x17
	propWillDelay            = 0x18
	propRequestResponseInfo  = 0x19
	propResponseInfo         = 0x1A
	propServerReference      = 0x1C
	propReasonString         = 0x1F
	propReceiveMaximum       = 0x21
	propTopicAliasMaximum    = 0x22
	propTopicAlias           = 0x23
	propMaximumQoS           = 0x24
	propRetainAvailable      = 0x25
	propUserProperty         = 0x26
	propMaximumPacketSize    = 0x27
	propWildcardSubAvailable = 0x28
	propSubIDAvailable       = 0x29
	propSharedSubAvailable   = 0x2A
)

type properties map[byte]any

func parseProperties(r *reader, level byte) properties {
	if level < 5 {
		return nil
	}
	n := int(r.varint())
	if r.err != nil {
		return nil
	}
	if n < 0 || r.pos+n > len(r.b) {
		r.err = io.ErrUnexpectedEOF
		return nil
	}
	end := r.pos + n
	props := make(properties)
	for r.pos < end {
		id := r.u8()
		if r.err != nil {
			return props
		}
		switch id {
		case propPayloadFormat, propRequestProblemInfo, propRequestResponseInfo,
			propMaximumQoS, propRetainAvailable, propWildcardSubAvailable,
			propSubIDAvailable, propSharedSubAvailable:
			props[id] = r.u8()
		case propServerKeepAlive, propReceiveMaximum, propTopicAliasMaximum, propTopicAlias:
			props[id] = r.u16()
		case propMessageExpiry, propSessionExpiry, propWillDelay, propMaximumPacketSize:
			props[id] = r.u32()
		case propSubscriptionID:
			props[id] = r.varint()
		case propContentType, propResponseTopic, propAuthMethod, propResponseInfo,
			propServerReference, propReasonString:
			props[id] = r.utf8()
		case propCorrelationData, propAuthData:
			props[id] = r.binaryData()
		case propAssignedClientID:
			props[id] = r.utf8()
		case propUserProperty:
			k := r.utf8()
			v := r.utf8()
			props[id] = appendUserProperty(props[id], k, v)
		default:
			r.err = fmt.Errorf("mqtt: unknown property 0x%02x", id)
			return props
		}
	}
	if r.pos != end {
		r.err = errors.New("mqtt: malformed property block")
	}
	return props
}

func appendUserProperty(existing any, k, v string) any {
	pair := [2]string{k, v}
	if list, ok := existing.([][2]string); ok {
		return append(list, pair)
	}
	return [][2]string{pair}
}

func writeEmptyProperties(w *writer, level byte) {
	if level >= 5 {
		w.varint(0)
	}
}

func propString(props properties, id byte) string {
	if props == nil {
		return ""
	}
	s, _ := props[id].(string)
	return s
}

func propU16(props properties, id byte) uint16 {
	if props == nil {
		return 0
	}
	v, _ := props[id].(uint16)
	return v
}

func propU32(props properties, id byte) uint32 {
	if props == nil {
		return 0
	}
	v, _ := props[id].(uint32)
	return v
}
