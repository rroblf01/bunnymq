package stomp

import (
	"bufio"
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

func dialSTOMP(t *testing.T, srv *Server) (net.Conn, *bufio.Reader) {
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
	return nc, bufio.NewReader(nc)
}

func sendSTOMP(t *testing.T, nc net.Conn, command string, headers map[string]string, body string) {
	t.Helper()
	var b []byte
	b = append(b, command...)
	b = append(b, '\n')
	for k, v := range headers {
		b = append(b, escapeHeader(k)...)
		b = append(b, ':')
		b = append(b, escapeHeader(v)...)
		b = append(b, '\n')
	}
	if body != "" {
		b = append(b, "content-length:"...)
		b = append(b, []byte(itoa(len(body)))...)
		b = append(b, '\n')
	}
	b = append(b, '\n')
	b = append(b, body...)
	b = append(b, 0)
	if _, err := nc.Write(b); err != nil {
		t.Fatal(err)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func TestSTOMPQueue(t *testing.T) {
	b, srv := testBroker(t)
	defer b.Close()
	nc, br := dialSTOMP(t, srv)
	sendSTOMP(t, nc, "CONNECT", map[string]string{"accept-version": "1.2", "host": "/", "login": "guest", "passcode": "guest"}, "")
	f, err := readFrame(br)
	if err != nil || f.command != "CONNECTED" {
		t.Fatalf("connect: %v %#v", err, f)
	}
	sendSTOMP(t, nc, "SUBSCRIBE", map[string]string{"id": "0", "destination": "/queue/foo", "ack": "auto", "receipt": "r1"}, "")
	f, err = readFrame(br)
	if err != nil || f.command != "RECEIPT" {
		t.Fatalf("subscribe receipt: %v %#v", err, f)
	}
	if subs := b.Subscriptions("STOMP"); len(subs) != 1 || subs[0].Destination != "/queue/foo" {
		t.Fatalf("STOMP subscription registry: %#v", subs)
	}
	sendSTOMP(t, nc, "SEND", map[string]string{"destination": "/queue/foo", "content-type": "text/plain"}, "hello stomp")
	f, err = readFrame(br)
	if err != nil || f.command != "MESSAGE" {
		t.Fatalf("message: %v %#v", err, f)
	}
	if string(f.body) != "hello stomp" {
		t.Fatalf("body=%q", f.body)
	}
	time.Sleep(20 * time.Millisecond)
	if q, ok := b.VHost("/"); ok {
		if qq, ok := q.Queue("foo"); ok {
			ready, unacked := qq.Depth()
			if ready != 0 || unacked != 0 {
				t.Fatalf("queue not settled: ready=%d unacked=%d", ready, unacked)
			}
		}
	}
}

func TestSTOMPClientAck(t *testing.T) {
	b, srv := testBroker(t)
	defer b.Close()
	nc, br := dialSTOMP(t, srv)
	sendSTOMP(t, nc, "CONNECT", map[string]string{"accept-version": "1.2", "host": "/", "login": "guest", "passcode": "guest"}, "")
	if _, err := readFrame(br); err != nil {
		t.Fatal(err)
	}
	sendSTOMP(t, nc, "SUBSCRIBE", map[string]string{"id": "1", "destination": "/queue/ackq", "ack": "client"}, "")
	time.Sleep(20 * time.Millisecond)
	sendSTOMP(t, nc, "SEND", map[string]string{"destination": "/queue/ackq"}, "needs ack")
	f, err := readFrame(br)
	if err != nil || f.command != "MESSAGE" {
		t.Fatalf("message: %v %#v", err, f)
	}
	if f.headers["ack"] == "" {
		t.Fatal("missing ack header")
	}
	sendSTOMP(t, nc, "ACK", map[string]string{"id": f.headers["ack"]}, "")
	time.Sleep(20 * time.Millisecond)
	v, _ := b.VHost("/")
	q, _ := v.Queue("ackq")
	ready, unacked := q.Depth()
	if ready != 0 || unacked != 0 {
		t.Fatalf("not acked: ready=%d unacked=%d", ready, unacked)
	}
}

func TestSTOMPTopic(t *testing.T) {
	b, srv := testBroker(t)
	defer b.Close()
	nc, br := dialSTOMP(t, srv)
	sendSTOMP(t, nc, "CONNECT", map[string]string{"accept-version": "1.2", "host": "/", "login": "guest", "passcode": "guest"}, "")
	if _, err := readFrame(br); err != nil {
		t.Fatal(err)
	}
	sendSTOMP(t, nc, "SUBSCRIBE", map[string]string{"id": "2", "destination": "/topic/news", "ack": "auto"}, "")
	time.Sleep(20 * time.Millisecond)
	sendSTOMP(t, nc, "SEND", map[string]string{"destination": "/topic/news"}, "headline")
	f, err := readFrame(br)
	if err != nil || f.command != "MESSAGE" {
		t.Fatalf("message: %v %#v", err, f)
	}
	if string(f.body) != "headline" {
		t.Fatalf("body=%q", f.body)
	}
}

func TestSTOMPTransactionalAck(t *testing.T) {
	b, srv := testBroker(t)
	defer b.Close()
	nc, br := dialSTOMP(t, srv)
	sendSTOMP(t, nc, "CONNECT", map[string]string{"accept-version": "1.2", "host": "/", "login": "guest", "passcode": "guest"}, "")
	if _, err := readFrame(br); err != nil {
		t.Fatal(err)
	}
	sendSTOMP(t, nc, "SUBSCRIBE", map[string]string{"id": "tx", "destination": "/queue/txack", "ack": "client"}, "")
	time.Sleep(20 * time.Millisecond)
	sendSTOMP(t, nc, "SEND", map[string]string{"destination": "/queue/txack"}, "transactional")
	f, err := readFrame(br)
	if err != nil || f.command != "MESSAGE" {
		t.Fatalf("message: %v %#v", err, f)
	}
	ackID := f.headers["ack"]
	sendSTOMP(t, nc, "BEGIN", map[string]string{"transaction": "t1"}, "")
	sendSTOMP(t, nc, "ACK", map[string]string{"id": ackID, "transaction": "t1"}, "")
	time.Sleep(30 * time.Millisecond)
	v, _ := b.VHost("/")
	q, _ := v.Queue("txack")
	if _, unacked := q.Depth(); unacked != 1 {
		t.Fatalf("ACK was applied before commit: unacked=%d", unacked)
	}
	sendSTOMP(t, nc, "COMMIT", map[string]string{"transaction": "t1", "receipt": "c1"}, "")
	f, err = readFrame(br)
	if err != nil || f.command != "RECEIPT" {
		t.Fatalf("commit receipt: %v %#v", err, f)
	}
	time.Sleep(30 * time.Millisecond)
	if ready, unacked := q.Depth(); ready != 0 || unacked != 0 {
		t.Fatalf("commit did not settle message: ready=%d unacked=%d", ready, unacked)
	}
}
