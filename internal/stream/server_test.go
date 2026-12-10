package stream

import (
	"bufio"
	"encoding/binary"
	"hash/crc32"
	"io"
	"net"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

func testServer(t *testing.T) (*broker.Broker, *Server) {
	t.Helper()
	dir := t.TempDir()
	au, err := auth.New(dir, []auth.SeedUser{{Name: "guest", Password: "guest", VHost: "/", Tags: []string{auth.TagAdministrator}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := broker.New(broker.Config{DefaultVHost: "/"}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b, &Server{Broker: b, RabbitMQVersion: "4.3.8", AdvertisedHost: "localhost", Port: 5552, FrameMax: 1 << 20, Heartbeat: 60}
}

type client struct {
	t    *testing.T
	nc   net.Conn
	br   *bufio.Reader
	corr uint32
	held []frame
	// tuneKey is the key of the client's Tune frame.
	tuneKey uint16
}

type frame struct {
	key, version uint16
	r            *reader
}

func dial(t *testing.T, srv *Server) *client {
	t.Helper()
	return dialTune(t, srv, cmdTune)
}

// dialTune connects and answers the server's Tune with tuneKey: the Java
// client uses the response key (0x8014), other clients the request key.
func dialTune(t *testing.T, srv *Server, tuneKey uint16) *client {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.Serve(nc, bufio.NewReader(nc))
		}
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	c := &client{t: t, nc: nc, br: bufio.NewReader(nc), tuneKey: tuneKey}
	c.handshake()
	return c
}

func (c *client) send(w *writer) {
	c.t.Helper()
	_ = c.nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.nc.Write(w.bytesOut()); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) read() frame {
	c.t.Helper()
	if len(c.held) > 0 {
		f := c.held[0]
		c.held = c.held[1:]
		return f
	}
	_ = c.nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	var hdr [4]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		c.t.Fatal(err)
	}
	buf := make([]byte, binary.BigEndian.Uint32(hdr[:]))
	if _, err := io.ReadFull(c.br, buf); err != nil {
		c.t.Fatal(err)
	}
	return frame{binary.BigEndian.Uint16(buf), binary.BigEndian.Uint16(buf[2:]), &reader{b: buf[4:]}}
}

// expect returns the next frame with a key, holding the others.
func (c *client) expect(key uint16) *reader {
	c.t.Helper()
	var skipped []frame
	for {
		f := c.read()
		if f.key == key {
			c.held = append(skipped, c.held...)
			return f.r
		}
		skipped = append(skipped, f)
	}
}

// request sends a command with a correlation id and returns the response
// after its correlation id.
func (c *client) request(key uint16, fields func(w *writer)) *reader {
	c.t.Helper()
	c.corr++
	w := newFrame(key, 1)
	w.u32(c.corr)
	if fields != nil {
		fields(w)
	}
	c.send(w)
	r := c.expect(key | response)
	if got := r.u32(); got != c.corr {
		c.t.Fatalf("correlation %d, want %d", got, c.corr)
	}
	return r
}

func (c *client) code(key uint16, fields func(w *writer)) uint16 {
	c.t.Helper()
	return c.request(key, fields).u16()
}

func (c *client) handshake() {
	c.t.Helper()
	if code := c.code(cmdPeerProperties, func(w *writer) { w.strMap(map[string]string{"product": "test"}) }); code != codeOK {
		c.t.Fatalf("peer properties %d", code)
	}
	c.code(cmdSaslHandshake, nil)
	if code := c.code(cmdSaslAuthenticate, func(w *writer) {
		w.str("PLAIN")
		w.u32(12)
		w.b = append(w.b, "\x00guest\x00guest"...)
	}); code != codeOK {
		c.t.Fatalf("authenticate %d", code)
	}
	tune := c.expect(cmdTune)
	fm, hb := tune.u32(), tune.u32()
	w := newFrame(c.tuneKey, 1)
	w.u32(fm)
	w.u32(hb)
	c.send(w)
	r := c.request(cmdOpen, func(w *writer) { w.str("/") })
	if code := r.u16(); code != codeOK {
		c.t.Fatalf("open %d", code)
	}
	if props := r.strMap(); props["advertised_host"] != "localhost" || props["advertised_port"] != "5552" {
		c.t.Fatalf("open properties %v", props)
	}
}

// amqpData is an AMQP 1.0 message with one data section.
func amqpData(body string) []byte {
	return append([]byte{0x00, 0x53, 0x75, 0xa0, byte(len(body))}, body...)
}

func (c *client) publish(id uint8, msgs map[uint64]string, order []uint64) {
	w := newFrame(cmdPublish, 1)
	w.u8(id)
	w.u32(uint32(len(order)))
	for _, seq := range order {
		w.u64(seq)
		b := amqpData(msgs[seq])
		w.u32(uint32(len(b)))
		w.b = append(w.b, b...)
	}
	c.send(w)
}

// confirmed reads confirms until it has n publishing ids.
func (c *client) confirmed(n int) []uint64 {
	var out []uint64
	for len(out) < n {
		r := c.expect(cmdPublishConfirm)
		r.u8()
		for i := r.count(); i > 0; i-- {
			out = append(out, r.u64())
		}
	}
	return out
}

type delivered struct {
	sub    uint8
	first  uint64
	bodies []string
}

func (c *client) deliver() delivered {
	c.t.Helper()
	r := c.expect(cmdDeliver)
	d := delivered{sub: r.u8()}
	if magic := r.u8(); magic != 0x50 {
		c.t.Fatalf("magic %x", magic)
	}
	r.u8()
	entries := int(r.u16())
	r.u32()
	r.u64()
	r.u64()
	d.first = r.u64()
	crc := r.u32()
	n := int(r.u32())
	r.take(8) // trailer and bloom filter sizes
	data := r.take(n)
	if crc32.ChecksumIEEE(data) != crc {
		c.t.Fatal("bad chunk CRC")
	}
	dr := &reader{b: data}
	for i := 0; i < entries; i++ {
		m := dr.bytes()
		d.bodies = append(d.bodies, string(m[5:]))
	}
	return d
}

// TestTuneResponseKey checks that a client answering Tune with the response
// key, like the Java stream client, can open the connection.
func TestTuneResponseKey(t *testing.T) {
	_, srv := testServer(t)
	c := dialTune(t, srv, cmdTune|response)
	if code := c.code(cmdCreate, func(w *writer) { w.str("tuned"); w.strMap(nil) }); code != codeOK {
		t.Fatalf("create after handshake %d", code)
	}
	// The Java client also leaves out an empty properties map on Subscribe
	// and an empty arguments map on Create.
	if code := c.code(cmdCreate, func(w *writer) { w.str("noargs") }); code != codeOK {
		t.Fatalf("create without arguments %d", code)
	}
	if code := c.code(cmdSubscribe, func(w *writer) { w.u8(1); w.str("tuned"); w.u16(offsetNext); w.u16(10) }); code != codeOK {
		t.Fatalf("subscribe without properties %d", code)
	}
}

func TestPublishDeduplicateSubscribe(t *testing.T) {
	b, srv := testServer(t)
	c := dial(t, srv)
	if code := c.code(cmdCreate, func(w *writer) { w.str("s1"); w.strMap(nil) }); code != codeOK {
		t.Fatalf("create %d", code)
	}
	if code := c.code(cmdCreate, func(w *writer) { w.str("s1"); w.strMap(nil) }); code != codeStreamAlreadyExists {
		t.Fatalf("create again %d", code)
	}
	if code := c.code(cmdCreate, func(w *writer) { w.str("amq.s"); w.strMap(nil) }); code != codePreconditionFailed {
		t.Fatalf("create amq. %d", code)
	}
	if code := c.code(cmdDeclarePublisher, func(w *writer) { w.u8(1); w.str("app"); w.str("s1") }); code != codeOK {
		t.Fatalf("declare publisher %d", code)
	}
	if code := c.code(cmdDeclarePublisher, func(w *writer) { w.u8(2); w.str(""); w.str("nope") }); code != codeStreamDoesNotExist {
		t.Fatalf("declare publisher on a missing stream %d", code)
	}
	c.publish(1, map[uint64]string{1: "a", 2: "b"}, []uint64{1, 2})
	if got := c.confirmed(2); got[0] != 1 || got[1] != 2 {
		t.Fatalf("confirms %v", got)
	}
	// A sequence already seen is confirmed but not stored.
	c.publish(1, map[uint64]string{2: "dup", 3: "c"}, []uint64{2, 3})
	c.confirmed(2)
	r := c.request(cmdQueryPublisherSequence, func(w *writer) { w.str("app"); w.str("s1") })
	if code, seq := r.u16(), r.u64(); code != codeOK || seq != 3 {
		t.Fatalf("publisher sequence %d %d", code, seq)
	}
	// An unknown publisher gets an error.
	c.publish(9, map[uint64]string{1: "x"}, []uint64{1})
	er := c.expect(cmdPublishError)
	if id, n, seq, code := er.u8(), er.u32(), er.u64(), er.u16(); id != 9 || n != 1 || seq != 1 || code != codePublisherDoesNotExist {
		t.Fatalf("publish error %d %d %d %d", id, n, seq, code)
	}

	if code := c.code(cmdSubscribe, func(w *writer) { w.u8(7); w.str("s1"); w.u16(offsetFirst); w.u16(1); w.strMap(nil) }); code != codeOK {
		t.Fatalf("subscribe %d", code)
	}
	var bodies []string
	d := c.deliver()
	if d.sub != 7 || d.first != 0 {
		t.Fatalf("first chunk %+v", d)
	}
	bodies = append(bodies, d.bodies...)
	if len(bodies) < 3 {
		// One chunk per credit.
		w := newFrame(cmdCredit, 1)
		w.u8(7)
		w.u16(10)
		c.send(w)
		for len(bodies) < 3 {
			bodies = append(bodies, c.deliver().bodies...)
		}
	}
	if len(bodies) != 3 || bodies[0] != "a" || bodies[1] != "b" || bodies[2] != "c" {
		t.Fatalf("delivered %v", bodies)
	}

	// The messages reach AMQP 0-9-1 consumers too, routed as published to
	// the default exchange.
	q, _ := b.VHosts()[0].Queue("s1")
	m, _, ok := firstMessage(t, q)
	if !ok || string(m.Body) != "a" || m.RoutingKey != "s1" || m.Exchange != "" {
		t.Fatalf("0-9-1 view %+v", m)
	}

	// Stored offsets.
	w := newFrame(cmdStoreOffset, 1)
	w.str("app")
	w.str("s1")
	w.u64(2)
	c.send(w)
	deadline := time.Now().Add(2 * time.Second)
	for {
		r := c.request(cmdQueryOffset, func(w *writer) { w.str("app"); w.str("s1") })
		code, off := r.u16(), r.u64()
		if code == codeOK && off == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("query offset %d %d", code, off)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if code := c.request(cmdQueryOffset, func(w *writer) { w.str("other"); w.str("s1") }).u16(); code != codeNoOffset {
		t.Fatalf("query unknown offset %d", code)
	}

	// Deleting the stream tells the subscriber.
	if code := c.code(cmdDelete, func(w *writer) { w.str("s1") }); code != codeOK {
		t.Fatalf("delete %d", code)
	}
	mu := c.expect(cmdMetadataUpdate)
	if code, name := mu.u16(), mu.str(); code != codeStreamNotAvailable || name != "s1" {
		t.Fatalf("metadata update %d %s", code, name)
	}
}

// firstMessage reads the first message of a stream through the broker.
func firstMessage(t *testing.T, q *broker.Queue) (*model.Message, uint64, bool) {
	t.Helper()
	r := q.StreamLog().NewReader(0, nil)
	defer r.Close()
	stop := make(chan struct{})
	time.AfterFunc(2*time.Second, func() { close(stop) })
	m, err := r.Next(stop)
	if err != nil || m == nil {
		return nil, 0, false
	}
	return m.Message, m.Offset, true
}

func TestSuperStream(t *testing.T) {
	_, srv := testServer(t)
	c := dial(t, srv)
	code := c.code(cmdCreateSuperStream, func(w *writer) {
		w.str("orders")
		w.strs([]string{"orders-0", "orders-1"})
		w.strs([]string{"0", "1"})
		w.strMap(nil)
	})
	if code != codeOK {
		t.Fatalf("create super stream %d", code)
	}
	r := c.request(cmdPartitions, func(w *writer) { w.str("orders") })
	if code, parts := r.u16(), r.strs(); code != codeOK || len(parts) != 2 || parts[0] != "orders-0" || parts[1] != "orders-1" {
		t.Fatalf("partitions %d %v", code, parts)
	}
	r = c.request(cmdRoute, func(w *writer) { w.str("1"); w.str("orders") })
	if code, parts := r.u16(), r.strs(); code != codeOK || len(parts) != 1 || parts[0] != "orders-1" {
		t.Fatalf("route %d %v", code, parts)
	}
	if code := c.code(cmdDeleteSuperStream, func(w *writer) { w.str("orders") }); code != codeOK {
		t.Fatalf("delete super stream %d", code)
	}
	if code := c.code(cmdDeleteSuperStream, func(w *writer) { w.str("orders") }); code != codeStreamDoesNotExist {
		t.Fatalf("delete super stream again %d", code)
	}
}

func TestSingleActiveConsumer(t *testing.T) {
	_, srv := testServer(t)
	c1, c2 := dial(t, srv), dial(t, srv)
	c1.code(cmdCreate, func(w *writer) { w.str("s"); w.strMap(nil) })
	sub := func(c *client) uint16 {
		return c.code(cmdSubscribe, func(w *writer) {
			w.u8(1)
			w.str("s")
			w.u16(offsetNext)
			w.u16(10)
			w.strMap(map[string]string{"single-active-consumer": "true", "name": "app"})
		})
	}
	if code := c1.code(cmdSubscribe, func(w *writer) {
		w.u8(9)
		w.str("s")
		w.u16(offsetNext)
		w.u16(10)
		w.strMap(map[string]string{"single-active-consumer": "true"})
	}); code != codePreconditionFailed {
		t.Fatalf("single active consumer without a name %d", code)
	}
	if sub(c1) != codeOK || sub(c2) != codeOK {
		t.Fatal("subscribe")
	}
	u := c1.expect(cmdConsumerUpdate)
	corr, id, active := u.u32(), u.u8(), u.u8()
	if id != 1 || active != 1 {
		t.Fatalf("consumer update %d %d", id, active)
	}
	w := newFrame(cmdConsumerUpdate|response, 1)
	w.u32(corr)
	w.u16(codeOK)
	w.u16(offsetNext)
	c1.send(w)
	if code := c1.code(cmdUnsubscribe, func(w *writer) { w.u8(1) }); code != codeOK {
		t.Fatalf("unsubscribe %d", code)
	}
	u = c2.expect(cmdConsumerUpdate)
	if _, id, active := u.u32(), u.u8(), u.u8(); id != 1 || active != 1 {
		t.Fatalf("second consumer update %d %d", id, active)
	}
}
