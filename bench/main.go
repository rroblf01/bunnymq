// Command bench is a dependency-free AMQP 0-9-1 load generator for BunnyMQ.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"net/url"
	"os"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/model"
)

func main() {
	rawURL := flag.String("url", "amqp://guest:guest@127.0.0.1:5672/", "AMQP URL")
	count := flag.Int("count", 10000, "messages")
	size := flag.Int("size", 1024, "body size in bytes")
	queue := flag.String("queue", "bunnymq.bench", "queue name")
	flag.Parse()

	u, err := url.Parse(*rawURL)
	if err != nil {
		fatal(err)
	}
	host := u.Host
	if host == "" {
		host = "127.0.0.1:5672"
	}
	user := "guest"
	pass := "guest"
	if u.User != nil {
		user = u.User.Username()
		if p, ok := u.User.Password(); ok {
			pass = p
		}
	}
	vhost := u.Path
	if vhost == "" || vhost == "/" {
		vhost = "/"
	}
	conn, err := net.Dial("tcp", host)
	if err != nil {
		fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	c := &client{conn: conn, br: bufio.NewReaderSize(conn, 64<<10)}
	if err := c.handshake(user, pass, vhost); err != nil {
		fatal(err)
	}
	if err := c.channelOpen(1); err != nil {
		fatal(err)
	}
	if err := c.declareQueue(1, *queue); err != nil {
		fatal(err)
	}
	body := make([]byte, *size)
	for i := range body {
		body[i] = byte('a' + i%26)
	}
	start := time.Now()
	for i := 0; i < *count; i++ {
		if err := c.publish(1, "", *queue, body); err != nil {
			fatal(err)
		}
	}
	publishDur := time.Since(start)
	fmt.Printf("published %d messages (%d bytes) in %s: %.0f msg/s, %.1f MB/s\n",
		*count, *size, publishDur, float64(*count)/publishDur.Seconds(),
		float64(*count*(*size))/publishDur.Seconds()/1e6)

	start = time.Now()
	received := 0
	for received < *count {
		tag, msg, ok, err := c.get(1, *queue, true)
		if err != nil {
			fatal(err)
		}
		if !ok {
			break
		}
		_ = tag
		if msg == nil {
			break
		}
		received++
	}
	consumeDur := time.Since(start)
	fmt.Printf("consumed %d messages in %s: %.0f msg/s, %.1f MB/s\n",
		received, consumeDur, float64(received)/consumeDur.Seconds(),
		float64(received*(*size))/consumeDur.Seconds()/1e6)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

type client struct {
	conn net.Conn
	br   *bufio.Reader
}

func (c *client) handshake(user, pass, vhost string) error {
	if _, err := c.conn.Write([]byte(amqp.ProtocolHeader)); err != nil {
		return err
	}
	if _, _, _, err := c.readMethod(0); err != nil {
		return err
	}
	if err := c.method(0, amqp.ClassConnection, amqp.ConnectionStartOk, func(w *amqp.Writer) {
		w.Table(model.Table{"product": "bunnymq-bench"})
		w.ShortStr("PLAIN")
		w.LongStr([]byte("\x00" + user + "\x00" + pass))
		w.ShortStr("en_US")
	}); err != nil {
		return err
	}
	if _, _, _, err := c.readMethod(0); err != nil {
		return err
	}
	if err := c.method(0, amqp.ClassConnection, amqp.ConnectionTuneOk, func(w *amqp.Writer) {
		w.U16(2047)
		w.U32(131072)
		w.U16(0)
	}); err != nil {
		return err
	}
	if err := c.method(0, amqp.ClassConnection, amqp.ConnectionOpen, func(w *amqp.Writer) {
		w.ShortStr(vhost)
		w.ShortStr("")
		w.U8(0)
	}); err != nil {
		return err
	}
	_, _, _, err := c.readMethod(0)
	return err
}

func (c *client) channelOpen(id uint16) error {
	if err := c.method(id, amqp.ClassChannel, amqp.ChannelOpen, func(w *amqp.Writer) { w.ShortStr("") }); err != nil {
		return err
	}
	_, _, _, err := c.readMethod(id)
	return err
}

func (c *client) declareQueue(id uint16, name string) error {
	if err := c.method(id, amqp.ClassQueue, amqp.QueueDeclare, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(name)
		w.U8(0)
		w.Table(nil)
	}); err != nil {
		return err
	}
	_, _, _, err := c.readMethod(id)
	return err
}

func (c *client) publish(id uint16, exchange, key string, body []byte) error {
	if err := c.method(id, amqp.ClassBasic, amqp.BasicPublish, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(exchange)
		w.ShortStr(key)
		w.U8(0)
	}); err != nil {
		return err
	}
	msg := &model.Message{Properties: model.Properties{DeliveryMode: 1}}
	header := amqp.EncodeFrame(amqp.FrameHeader, id, amqp.EncodeContentHeader(msg, uint64(len(body))))
	if _, err := c.conn.Write(header); err != nil {
		return err
	}
	_, err := c.conn.Write(amqp.EncodeFrame(amqp.FrameBody, id, body))
	return err
}

func (c *client) get(id uint16, queue string, noAck bool) (uint64, *model.Message, bool, error) {
	if err := c.method(id, amqp.ClassBasic, amqp.BasicGet, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(queue)
		if noAck {
			w.U8(1)
		} else {
			w.U8(0)
		}
	}); err != nil {
		return 0, nil, false, err
	}
	classID, methodID, r, err := c.readMethod(id)
	if err != nil {
		return 0, nil, false, err
	}
	if classID != amqp.ClassBasic {
		return 0, nil, false, fmt.Errorf("unexpected class %d", classID)
	}
	if methodID == amqp.BasicGetEmpty {
		return 0, nil, false, nil
	}
	tag := r.U64()
	_ = r.U8()
	exchange := r.ShortStr()
	key := r.ShortStr()
	_ = r.U32()
	f, err := amqp.ReadFrame(c.br, 131072)
	if err != nil {
		return 0, nil, false, err
	}
	if f.Type != amqp.FrameHeader {
		return 0, nil, false, fmt.Errorf("expected header")
	}
	size, props, err := amqp.DecodeContentHeader(f.Payload)
	if err != nil {
		return 0, nil, false, err
	}
	var body []byte
	for uint64(len(body)) < size {
		f, err = amqp.ReadFrame(c.br, 131072)
		if err != nil {
			return 0, nil, false, err
		}
		body = append(body, f.Payload...)
	}
	return tag, &model.Message{Exchange: exchange, RoutingKey: key, Properties: props, Body: body}, true, nil
}

func (c *client) method(id uint16, classID, methodID uint16, fn func(*amqp.Writer)) error {
	w := amqp.NewWriter()
	fn(w)
	_, err := c.conn.Write(amqp.EncodeFrame(amqp.FrameMethod, id, amqp.EncodeMethod(classID, methodID, w.Bytes())))
	return err
}

func (c *client) readMethod(id uint16) (uint16, uint16, *amqp.Reader, error) {
	for {
		f, err := amqp.ReadFrame(c.br, 131072)
		if err != nil {
			return 0, 0, nil, err
		}
		if f.Type == amqp.FrameHeartbeat {
			continue
		}
		if f.Type != amqp.FrameMethod || f.Channel != id {
			return 0, 0, nil, fmt.Errorf("unexpected frame type=%d channel=%d", f.Type, f.Channel)
		}
		classID, methodID, r, err := amqp.DecodeMethod(f.Payload)
		return classID, methodID, r, err
	}
}
