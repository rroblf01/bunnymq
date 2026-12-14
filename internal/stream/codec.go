// Package stream implements the RabbitMQ stream protocol (the rabbitmq_stream
// plugin): a binary protocol, on port 5552, to publish to and consume from
// stream queues by chunks, with publisher deduplication, server-side offset
// tracking, single active consumers and super streams.
package stream

import (
	"encoding/binary"
	"sort"
)

// Commands. A response has the request's key with the top bit set.
const (
	cmdDeclarePublisher        = 0x01
	cmdPublish                 = 0x02
	cmdPublishConfirm          = 0x03
	cmdPublishError            = 0x04
	cmdQueryPublisherSequence  = 0x05
	cmdDeletePublisher         = 0x06
	cmdSubscribe               = 0x07
	cmdDeliver                 = 0x08
	cmdCredit                  = 0x09
	cmdStoreOffset             = 0x0a
	cmdQueryOffset             = 0x0b
	cmdUnsubscribe             = 0x0c
	cmdCreate                  = 0x0d
	cmdDelete                  = 0x0e
	cmdMetadata                = 0x0f
	cmdMetadataUpdate          = 0x10
	cmdPeerProperties          = 0x11
	cmdSaslHandshake           = 0x12
	cmdSaslAuthenticate        = 0x13
	cmdTune                    = 0x14
	cmdOpen                    = 0x15
	cmdClose                   = 0x16
	cmdHeartbeat               = 0x17
	cmdRoute                   = 0x18
	cmdPartitions              = 0x19
	cmdConsumerUpdate          = 0x1a
	cmdExchangeCommandVersions = 0x1b
	cmdStreamStats             = 0x1c
	cmdCreateSuperStream       = 0x1d
	cmdDeleteSuperStream       = 0x1e
	cmdResolveOffsetSpec       = 0x1f

	response = 0x8000
)

// Response codes.
const (
	codeOK                    = 1
	codeStreamDoesNotExist    = 2
	codeSubscriptionExists    = 3
	codeSubscriptionNotExist  = 4
	codeStreamAlreadyExists   = 5
	codeStreamNotAvailable    = 6
	codeSASLMechanism         = 7
	codeAuthenticationFailure = 8
	codeSASLError             = 9
	codeVHostAccessFailure    = 12
	codeUnknownFrame          = 13
	codeFrameTooLarge         = 14
	codeInternalError         = 15
	codeAccessRefused         = 16
	codePreconditionFailed    = 17
	codePublisherDoesNotExist = 18
	codeNoOffset              = 19
)

// Offset specification types of Subscribe and ConsumerUpdate responses.
const (
	offsetFirst     = 1
	offsetLast      = 2
	offsetNext      = 3
	offsetAbsolute  = 4
	offsetTimestamp = 5
)

// commandVersions are the command versions the server announces in
// ExchangeCommandVersions, as RabbitMQ 4 does (Publish and Deliver up to 2).
var commandVersions = [][3]uint16{
	{cmdDeclarePublisher, 1, 1}, {cmdPublish, 1, 2}, {cmdQueryPublisherSequence, 1, 1},
	{cmdDeletePublisher, 1, 1}, {cmdSubscribe, 1, 1}, {cmdCredit, 1, 1}, {cmdStoreOffset, 1, 1},
	{cmdQueryOffset, 1, 1}, {cmdUnsubscribe, 1, 1}, {cmdCreate, 1, 1}, {cmdDelete, 1, 1},
	{cmdMetadata, 1, 1}, {cmdClose, 1, 1}, {cmdHeartbeat, 1, 1}, {cmdRoute, 1, 1},
	{cmdPartitions, 1, 1}, {cmdStreamStats, 1, 1}, {cmdCreateSuperStream, 1, 1},
	{cmdDeleteSuperStream, 1, 1},
	{cmdResolveOffsetSpec, 1, 1},
}

// reader decodes the fields of a frame. A short frame sets bad.
type reader struct {
	b   []byte
	bad bool
}

func (r *reader) take(n int) []byte {
	if n < 0 || len(r.b) < n {
		r.bad = true
		r.b = nil
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func (r *reader) u8() uint8 {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *reader) u16() uint16 {
	if b := r.take(2); b != nil {
		return binary.BigEndian.Uint16(b)
	}
	return 0
}

func (r *reader) u32() uint32 {
	if b := r.take(4); b != nil {
		return binary.BigEndian.Uint32(b)
	}
	return 0
}

func (r *reader) u64() uint64 {
	if b := r.take(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

// str reads a string: an int16 length (-1 for null, read as "") and bytes.
func (r *reader) str() string {
	n := int16(r.u16())
	if n <= 0 {
		return ""
	}
	return string(r.take(int(n)))
}

// bytes reads an int32 length and bytes.
func (r *reader) bytes() []byte {
	n := int32(r.u32())
	if n < 0 {
		return nil
	}
	return r.take(int(n))
}

func (r *reader) count() int {
	n := int32(r.u32())
	if n < 0 || int(n) > len(r.b) {
		r.bad = true
		return 0
	}
	return int(n)
}

func (r *reader) strs() []string {
	n := r.count()
	out := make([]string, 0, n)
	for i := 0; i < n && !r.bad; i++ {
		out = append(out, r.str())
	}
	return out
}

// optStrMap reads a trailing map that clients may leave out when it is
// empty: the Java client sends Subscribe without its properties, and
// RabbitMQ accepts that.
func (r *reader) optStrMap() map[string]string {
	if len(r.b) == 0 {
		return nil
	}
	return r.strMap()
}

func (r *reader) strMap() map[string]string {
	n := r.count()
	out := make(map[string]string, n)
	for i := 0; i < n && !r.bad; i++ {
		k := r.str()
		out[k] = r.str()
	}
	return out
}

// writer encodes a frame: its size, key and version, then fields.
type writer struct{ b []byte }

func newFrame(key, version uint16) *writer {
	w := &writer{b: make([]byte, 8, 64)}
	binary.BigEndian.PutUint16(w.b[4:], key)
	binary.BigEndian.PutUint16(w.b[6:], version)
	return w
}

// bytesOut returns the frame with its size set.
func (w *writer) bytesOut() []byte {
	binary.BigEndian.PutUint32(w.b, uint32(len(w.b)-4))
	return w.b
}

func (w *writer) u8(v uint8)   { w.b = append(w.b, v) }
func (w *writer) u16(v uint16) { w.b = binary.BigEndian.AppendUint16(w.b, v) }
func (w *writer) u32(v uint32) { w.b = binary.BigEndian.AppendUint32(w.b, v) }
func (w *writer) u64(v uint64) { w.b = binary.BigEndian.AppendUint64(w.b, v) }

func (w *writer) str(s string) {
	w.u16(uint16(len(s)))
	w.b = append(w.b, s...)
}

func (w *writer) strs(list []string) {
	w.u32(uint32(len(list)))
	for _, s := range list {
		w.str(s)
	}
}

// strMap writes a map with its keys sorted.
func (w *writer) strMap(m map[string]string) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	w.u32(uint32(len(keys)))
	for _, k := range keys {
		w.str(k)
		w.str(m[k])
	}
}

// reply starts the response to a request: its key, version 1 and
// correlation id.
func reply(key uint16, corr uint32) *writer {
	w := newFrame(key|response, 1)
	w.u32(corr)
	return w
}
