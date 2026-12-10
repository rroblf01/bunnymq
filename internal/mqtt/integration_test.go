package mqtt

import (
	"bufio"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/store"
)

func testBroker(t *testing.T) (*broker.Broker, *Server) {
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
	b, err := broker.New(broker.Config{DefaultVHost: "/", SyncWrites: false}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b, &Server{Broker: b, VHost: "/", Version: "test"}
}

func dialMQTT(t *testing.T, srv *Server, level byte, clientID string) (*conn, net.Conn, *bufio.Reader) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		srv.Serve(nc, bufio.NewReader(nc))
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	_ = nc.SetDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReader(nc)
	return nil, nc, br
}

func connectPacket(level byte, clientID, user, pass string) []byte {
	w := &writer{}
	w.utf8("MQTT")
	w.u8(level)
	w.u8(0xC2) // username, password, clean session
	w.u16(60)
	if level >= 5 {
		w.varint(0)
	}
	w.utf8(clientID)
	w.utf8(user)
	w.binaryData([]byte(pass))
	return encodePacket(CONNECT<<4, w.b)
}

func readPacketT(t *testing.T, br *bufio.Reader) (byte, []byte) {
	t.Helper()
	h, p, err := readPacket(br)
	if err != nil {
		t.Fatal(err)
	}
	return h, p
}

func TestMQTTPublishSubscribe(t *testing.T) {
	b, srv := testBroker(t)
	defer b.Close()
	_, nc, br := dialMQTT(t, srv, 4, "client-1")
	if _, err := nc.Write(connectPacket(4, "client-1", "guest", "guest")); err != nil {
		t.Fatal(err)
	}
	h, p := readPacketT(t, br)
	if h>>4 != CONNACK || p[1] != 0 {
		t.Fatalf("bad connack %x %#v", h, p)
	}
	// SUBSCRIBE test/#
	w := &writer{}
	w.u16(1)
	w.utf8("test/#")
	w.u8(1) // QoS 1
	if _, err := nc.Write(encodePacket(SUBSCRIBE<<4|0x02, w.b)); err != nil {
		t.Fatal(err)
	}
	h, p = readPacketT(t, br)
	if h>>4 != SUBACK {
		t.Fatalf("expected suback, got %x", h)
	}
	if subs := b.Subscriptions("MQTT"); len(subs) != 1 || subs[0].Destination != "test/#" {
		t.Fatalf("MQTT subscription registry: %#v", subs)
	}
	// PUBLISH test/a QoS 1
	w = &writer{}
	w.utf8("test/a")
	w.u16(7)
	w.raw([]byte("hello mqtt"))
	if _, err := nc.Write(encodePacket(PUBLISH<<4|0x02, w.b)); err != nil {
		t.Fatal(err)
	}
	// The PUBACK and the delivery may come in either order: the PUBACK
	// waits for the durable session queue's write.
	var delivery []byte
	for i := 0; i < 2; i++ {
		h, p = readPacketT(t, br)
		switch h >> 4 {
		case PUBACK:
		case PUBLISH:
			delivery = p
		default:
			t.Fatalf("expected puback or publish, got %x", h)
		}
	}
	p = delivery
	r := &reader{b: p}
	topic := r.utf8()
	_ = r.u16()
	body := r.rest()
	if topic != "test/a" || string(body) != "hello mqtt" {
		t.Fatalf("topic=%q body=%q", topic, body)
	}
	_ = nc.Close()
	time.Sleep(20 * time.Millisecond)
}

func TestMQTT5Connect(t *testing.T) {
	b, srv := testBroker(t)
	defer b.Close()
	_, nc, br := dialMQTT(t, srv, 5, "client-5")
	if _, err := nc.Write(connectPacket(5, "client-5", "guest", "guest")); err != nil {
		t.Fatal(err)
	}
	h, p := readPacketT(t, br)
	if h>>4 != CONNACK {
		t.Fatalf("expected connack, got %x", h)
	}
	r := &reader{b: p}
	session := r.u8()
	code := r.u8()
	_ = r.varint()
	if session != 0 || code != 0 {
		t.Fatalf("session=%d code=%d", session, code)
	}
	_ = nc.Close()
	time.Sleep(20 * time.Millisecond)
}

func TestMQTTProperties(t *testing.T) {
	// Verify a property block with a user property and content type parses.
	w := &writer{}
	props := &writer{}
	props.u8(propUserProperty)
	props.utf8("k")
	props.utf8("v")
	props.u8(propContentType)
	props.utf8("text/plain")
	w.varint(uint32(len(props.b)))
	w.raw(props.b)
	r := &reader{b: w.b}
	p := parseProperties(r, 5)
	if r.err != nil {
		t.Fatal(r.err)
	}
	if propString(p, propContentType) != "text/plain" {
		t.Fatalf("content type = %q", propString(p, propContentType))
	}
	if up, ok := p[propUserProperty].([][2]string); !ok || up[0][0] != "k" {
		t.Fatalf("user props = %#v", p[propUserProperty])
	}
}

func TestMQTTTopicMatch(t *testing.T) {
	cases := []struct {
		filter, topic string
		want          bool
	}{
		{"a/#", "a/b/c", true},
		{"a/+/c", "a/b/c", true},
		{"a/+/c", "a/b/d", false},
		{"#", "a", true},
		{"a/#", "a", true},
	}
	for _, c := range cases {
		if got := topicMatch(c.filter, c.topic); got != c.want {
			t.Fatalf("topicMatch(%q,%q)=%v want %v", c.filter, c.topic, got, c.want)
		}
	}
}

var _ = binary.BigEndian
