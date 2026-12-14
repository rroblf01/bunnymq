package amqpclient

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Error is an AMQP error: a connection or channel the server closed, or a
// failure of the client.
type Error struct {
	Code   uint16
	Text   string
	Server bool // the server closed the connection or channel
}

func (e *Error) Error() string {
	if e.Code != 0 {
		return fmt.Sprintf("%d %s", e.Code, e.Text)
	}
	return e.Text
}

// ErrClosed is returned once the connection is closed.
var ErrClosed = &Error{Text: "connection closed"}

// Delivery is a message delivered to a consumer.
type Delivery struct {
	Tag         uint64
	Redelivered bool
	Exchange    string
	RoutingKey  string
	Properties  model.Properties
	Body        []byte
}

// Options configure a connection.
type Options struct {
	User, Password, VHost string
	ClientProperties      model.Table
	Heartbeat             uint16 // 0: the server's proposal
	FrameMax              uint32
}

// Conn is a client connection.
type Conn struct {
	nc       net.Conn
	br       *bufio.Reader
	writeMu  sync.Mutex
	bw       *bufio.Writer
	frameMax uint32
	hb       time.Duration

	mu       sync.Mutex
	channels map[uint16]*Channel
	next     uint16
	err      error
	done     chan struct{}
	once     sync.Once
	blocked  func(bool)
	lastRead atomic.Int64

	ServerProperties model.Table
}

// Dial connects to the broker of a URI (not a direct one).
func Dial(ctx context.Context, u URI, props model.Table) (*Conn, error) {
	if u.Direct {
		return nil, errors.New("amqpclient: a direct URI has no address")
	}
	d := net.Dialer{Timeout: 30 * time.Second}
	if u.ConnTimeout > 0 {
		d.Timeout = u.ConnTimeout
	}
	nc, err := d.DialContext(ctx, "tcp", u.Addr())
	if err != nil {
		return nil, err
	}
	if u.TLS != nil {
		tc := tls.Client(nc, u.TLS)
		if err := tc.HandshakeContext(ctx); err != nil {
			nc.Close()
			return nil, err
		}
		nc = tc
	}
	hb := uint16(0)
	if u.Heartbeat >= 0 {
		hb = uint16(u.Heartbeat)
	}
	return Open(ctx, nc, Options{User: u.User, Password: u.Password, VHost: u.VHost, ClientProperties: props, Heartbeat: hb})
}

// Open performs the handshake over an established connection.
func Open(ctx context.Context, nc net.Conn, o Options) (*Conn, error) {
	c := &Conn{nc: nc, br: bufio.NewReaderSize(nc, 64<<10), bw: bufio.NewWriterSize(nc, 64<<10),
		channels: map[uint16]*Channel{}, done: make(chan struct{}), frameMax: 131072}
	if dl, ok := ctx.Deadline(); ok {
		_ = nc.SetDeadline(dl)
	} else {
		_ = nc.SetDeadline(time.Now().Add(30 * time.Second))
	}
	if err := c.handshake(o); err != nil {
		nc.Close()
		return nil, err
	}
	_ = nc.SetDeadline(time.Time{})
	c.lastRead.Store(time.Now().UnixNano())
	go c.readLoop()
	if c.hb > 0 {
		go c.heartbeats()
	}
	return c, nil
}

func (c *Conn) readMethod() (uint16, uint16, *amqp.Reader, error) {
	for {
		f, err := amqp.ReadFrame(c.br, 0)
		if err != nil {
			return 0, 0, nil, err
		}
		if f.Type == amqp.FrameHeartbeat {
			continue
		}
		if f.Type != amqp.FrameMethod || f.Channel != 0 {
			return 0, 0, nil, errors.New("amqpclient: unexpected frame during the handshake")
		}
		return amqp.DecodeMethod(f.Payload)
	}
}

func (c *Conn) handshake(o Options) error {
	if _, err := c.nc.Write([]byte(amqp.ProtocolHeader)); err != nil {
		return err
	}
	class, method, r, err := c.readMethod()
	if err != nil {
		return err
	}
	if class != amqp.ClassConnection || method != amqp.ConnectionStart {
		return errors.New("amqpclient: expected connection.start")
	}
	r.U8()
	r.U8()
	c.ServerProperties = r.Table()
	props := model.Table{
		"product": "BunnyMQ", "platform": "Go",
		"capabilities": model.Table{
			"publisher_confirms": true, "exchange_exchange_bindings": true, "basic.nack": true,
			"consumer_cancel_notify": true, "connection.blocked": true, "authentication_failure_close": true,
		},
	}
	for k, v := range o.ClientProperties {
		props[k] = v
	}
	w := amqp.NewWriter()
	w.Table(props)
	w.ShortStr("PLAIN")
	w.LongStr([]byte("\x00" + o.User + "\x00" + o.Password))
	w.ShortStr("en_US")
	if err := c.writeMethod(0, amqp.ClassConnection, amqp.ConnectionStartOk, w.Bytes()); err != nil {
		return err
	}
	class, method, r, err = c.readMethod()
	if err != nil {
		return err
	}
	if class == amqp.ClassConnection && method == amqp.ConnectionClose {
		return closeError(r)
	}
	if class != amqp.ClassConnection || method != amqp.ConnectionTune {
		return errors.New("amqpclient: expected connection.tune")
	}
	channelMax := r.U16()
	frameMax := r.U32()
	heartbeat := r.U16()
	if frameMax != 0 && frameMax < c.frameMax || o.FrameMax != 0 && o.FrameMax < c.frameMax {
		c.frameMax = min(nonZero(frameMax), nonZero(o.FrameMax))
	}
	if o.Heartbeat != 0 || heartbeat == 0 {
		if heartbeat == 0 || o.Heartbeat < heartbeat {
			heartbeat = o.Heartbeat
		}
	}
	c.hb = time.Duration(heartbeat) * time.Second
	w = amqp.NewWriter()
	w.U16(channelMax)
	w.U32(c.frameMax)
	w.U16(heartbeat)
	if err := c.writeMethod(0, amqp.ClassConnection, amqp.ConnectionTuneOk, w.Bytes()); err != nil {
		return err
	}
	w = amqp.NewWriter()
	w.ShortStr(o.VHost)
	w.ShortStr("")
	w.U8(0)
	if err := c.writeMethod(0, amqp.ClassConnection, amqp.ConnectionOpen, w.Bytes()); err != nil {
		return err
	}
	class, method, r, err = c.readMethod()
	if err != nil {
		return err
	}
	if class == amqp.ClassConnection && method == amqp.ConnectionClose {
		return closeError(r)
	}
	if class != amqp.ClassConnection || method != amqp.ConnectionOpenOk {
		return errors.New("amqpclient: expected connection.open-ok")
	}
	return nil
}

func nonZero(n uint32) uint32 {
	if n == 0 {
		return 1 << 31
	}
	return n
}

func closeError(r *amqp.Reader) error {
	code := r.U16()
	text := r.ShortStr()
	return &Error{Code: code, Text: text, Server: true}
}

func (c *Conn) writeFrames(frames ...[]byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	for _, f := range frames {
		if _, err := c.bw.Write(f); err != nil {
			return err
		}
	}
	return c.bw.Flush()
}

func (c *Conn) writeMethod(ch uint16, class, method uint16, args []byte) error {
	return c.writeFrames(amqp.EncodeFrame(amqp.FrameMethod, ch, amqp.EncodeMethod(class, method, args)))
}

// NotifyBlocked sets a function called when the server blocks or unblocks
// the connection (connection.blocked).
func (c *Conn) NotifyBlocked(fn func(blocked bool)) {
	c.mu.Lock()
	c.blocked = fn
	c.mu.Unlock()
}

// Done is closed when the connection ends; Err then says why.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err is the reason the connection ended.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *Conn) shutdown(err error) {
	c.once.Do(func() {
		c.mu.Lock()
		c.err = err
		chans := c.channels
		c.channels = map[uint16]*Channel{}
		c.mu.Unlock()
		c.nc.Close()
		for _, ch := range chans {
			ch.shutdown(err)
		}
		close(c.done)
	})
}

// Close closes the connection cleanly.
func (c *Conn) Close() error {
	select {
	case <-c.done:
		return nil
	default:
	}
	w := amqp.NewWriter()
	w.U16(amqp.ReplySuccess)
	w.ShortStr("Goodbye")
	w.U16(0)
	w.U16(0)
	_ = c.writeMethod(0, amqp.ClassConnection, amqp.ConnectionClose, w.Bytes())
	select {
	case <-c.done:
	case <-time.After(5 * time.Second):
	}
	c.shutdown(ErrClosed)
	return nil
}

func (c *Conn) heartbeats() {
	t := time.NewTicker(c.hb / 2)
	defer t.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-t.C:
		}
		if time.Since(time.Unix(0, c.lastRead.Load())) > 2*c.hb {
			c.shutdown(&Error{Text: "missed heartbeats from the server"})
			return
		}
		if err := c.writeFrames(amqp.EncodeFrame(amqp.FrameHeartbeat, 0, nil)); err != nil {
			c.shutdown(err)
			return
		}
	}
}

func (c *Conn) readLoop() {
	var content *pendingContent
	for {
		f, err := amqp.ReadFrame(c.br, c.frameMax)
		if err != nil {
			c.shutdown(&Error{Text: err.Error()})
			return
		}
		c.lastRead.Store(time.Now().UnixNano())
		switch f.Type {
		case amqp.FrameHeartbeat:
			continue
		case amqp.FrameHeader, amqp.FrameBody:
			if content == nil || content.ch != f.Channel {
				c.shutdown(&Error{Text: "unexpected content frame"})
				return
			}
			if done, err := content.add(f); err != nil {
				c.shutdown(err)
				return
			} else if done {
				content.deliver()
				content = nil
			}
			continue
		}
		class, method, r, err := amqp.DecodeMethod(f.Payload)
		if err != nil {
			c.shutdown(err)
			return
		}
		if f.Channel == 0 {
			if !c.connectionMethod(class, method, r) {
				return
			}
			continue
		}
		c.mu.Lock()
		ch := c.channels[f.Channel]
		c.mu.Unlock()
		if ch == nil {
			continue
		}
		if class == amqp.ClassBasic && method == amqp.BasicDeliver {
			d := &Delivery{}
			r.ShortStr() // consumer tag
			d.Tag = r.U64()
			d.Redelivered = r.U8()&1 != 0
			d.Exchange = r.ShortStr()
			d.RoutingKey = r.ShortStr()
			content = &pendingContent{ch: f.Channel, channel: ch, d: d}
			continue
		}
		ch.method(class, method, r)
	}
}

func (c *Conn) connectionMethod(class, method uint16, r *amqp.Reader) bool {
	switch {
	case class == amqp.ClassConnection && method == amqp.ConnectionClose:
		err := closeError(r)
		_ = c.writeMethod(0, amqp.ClassConnection, amqp.ConnectionCloseOk, nil)
		c.shutdown(err)
		return false
	case class == amqp.ClassConnection && method == amqp.ConnectionCloseOk:
		c.shutdown(ErrClosed)
		return false
	case class == amqp.ClassConnection && (method == amqp.ConnectionBlocked || method == amqp.ConnectionUnblocked):
		c.mu.Lock()
		fn := c.blocked
		c.mu.Unlock()
		if fn != nil {
			fn(method == amqp.ConnectionBlocked)
		}
	}
	return true
}

type pendingContent struct {
	ch      uint16
	channel *Channel
	d       *Delivery
	size    uint64
	header  bool
}

func (p *pendingContent) add(f *amqp.Frame) (bool, error) {
	if f.Type == amqp.FrameHeader {
		size, props, err := amqp.DecodeContentHeader(f.Payload)
		if err != nil {
			return false, err
		}
		p.size, p.d.Properties, p.header = size, props, true
		p.d.Body = make([]byte, 0, size)
	} else {
		if !p.header {
			return false, errors.New("body frame before the content header")
		}
		p.d.Body = append(p.d.Body, f.Payload...)
	}
	return uint64(len(p.d.Body)) >= p.size, nil
}

func (p *pendingContent) deliver() {
	p.channel.mu.Lock()
	fn := p.channel.consumer
	p.channel.mu.Unlock()
	if fn != nil {
		fn(*p.d)
	}
}

// ---- channels ------------------------------------------------------------------

// Channel is a client channel. Its synchronous methods are not to be called
// concurrently.
type Channel struct {
	c  *Conn
	id uint16

	callMu  sync.Mutex
	replies chan reply

	mu       sync.Mutex
	err      error
	done     chan struct{}
	consumer func(Delivery)
	confirm  func(tag uint64, multiple, ack bool)
	cancel   func()

	pubMu  sync.Mutex
	pubSeq uint64
}

type reply struct {
	class, method uint16
	r             *amqp.Reader
}

// Channel opens a channel.
func (c *Conn) Channel() (*Channel, error) {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return nil, c.err
	}
	c.next++
	ch := &Channel{c: c, id: c.next, replies: make(chan reply, 1), done: make(chan struct{})}
	c.channels[ch.id] = ch
	c.mu.Unlock()
	w := amqp.NewWriter()
	w.ShortStr("")
	if _, err := ch.call(amqp.ClassChannel, amqp.ChannelOpen, w.Bytes(), amqp.ChannelOpenOk); err != nil {
		return nil, err
	}
	return ch, nil
}

// Done is closed when the channel closes; Err says why.
func (ch *Channel) Done() <-chan struct{} { return ch.done }

// Err is the reason the channel closed.
func (ch *Channel) Err() error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	return ch.err
}

func (ch *Channel) shutdown(err error) {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	if ch.err != nil {
		return
	}
	ch.err = err
	close(ch.done)
}

func (ch *Channel) method(class, method uint16, r *amqp.Reader) {
	switch {
	case class == amqp.ClassChannel && method == amqp.ChannelClose:
		err := closeError(r)
		_ = ch.c.writeMethod(ch.id, amqp.ClassChannel, amqp.ChannelCloseOk, nil)
		ch.c.mu.Lock()
		delete(ch.c.channels, ch.id)
		ch.c.mu.Unlock()
		ch.shutdown(err)
		return
	case class == amqp.ClassBasic && (method == amqp.BasicAck || method == amqp.BasicNack):
		tag := r.U64()
		multiple := r.U8()&1 != 0
		ch.mu.Lock()
		fn := ch.confirm
		ch.mu.Unlock()
		if fn != nil {
			fn(tag, multiple, method == amqp.BasicAck)
		}
		return
	case class == amqp.ClassBasic && method == amqp.BasicCancel:
		ch.mu.Lock()
		fn := ch.cancel
		ch.mu.Unlock()
		if fn != nil {
			fn()
		}
		return
	case class == amqp.ClassChannel && method == amqp.ChannelFlow:
		active := r.U8()
		w := amqp.NewWriter()
		w.U8(active)
		_ = ch.c.writeMethod(ch.id, amqp.ClassChannel, amqp.ChannelFlowOk, w.Bytes())
		return
	}
	select {
	case ch.replies <- reply{class, method, r}:
	default:
	}
}

func (ch *Channel) call(class, method uint16, args []byte, expect uint16) (*amqp.Reader, error) {
	ch.callMu.Lock()
	defer ch.callMu.Unlock()
	if err := ch.Err(); err != nil {
		return nil, err
	}
	if err := ch.c.writeMethod(ch.id, class, method, args); err != nil {
		return nil, err
	}
	select {
	case rep := <-ch.replies:
		if rep.class != class || rep.method != expect {
			return nil, &Error{Text: fmt.Sprintf("unexpected reply %d.%d", rep.class, rep.method)}
		}
		return rep.r, nil
	case <-ch.done:
		return nil, ch.Err()
	case <-ch.c.done:
		return nil, ch.c.Err()
	}
}

// Close closes the channel.
func (ch *Channel) Close() error {
	w := amqp.NewWriter()
	w.U16(amqp.ReplySuccess)
	w.ShortStr("Goodbye")
	w.U16(0)
	w.U16(0)
	_, err := ch.call(amqp.ClassChannel, amqp.ChannelClose, w.Bytes(), amqp.ChannelCloseOk)
	ch.c.mu.Lock()
	delete(ch.c.channels, ch.id)
	ch.c.mu.Unlock()
	ch.shutdown(ErrClosed)
	return err
}

func bits(b ...bool) uint8 {
	var v uint8
	for i, x := range b {
		if x {
			v |= 1 << i
		}
	}
	return v
}

// QueueDeclare declares a queue and returns its name.
func (ch *Channel) QueueDeclare(name string, passive, durable, exclusive, autoDelete bool, args model.Table) (string, error) {
	w := amqp.NewWriter()
	w.U16(0)
	w.ShortStr(name)
	w.U8(bits(passive, durable, exclusive, autoDelete, false))
	w.Table(args)
	r, err := ch.call(amqp.ClassQueue, amqp.QueueDeclare, w.Bytes(), amqp.QueueDeclareOk)
	if err != nil {
		return "", err
	}
	return r.ShortStr(), nil
}

// QueueDeclarePassive checks a queue and returns its message count.
func (ch *Channel) QueueDeclarePassive(name string) (uint32, error) {
	w := amqp.NewWriter()
	w.U16(0)
	w.ShortStr(name)
	w.U8(bits(true))
	w.Table(nil)
	r, err := ch.call(amqp.ClassQueue, amqp.QueueDeclare, w.Bytes(), amqp.QueueDeclareOk)
	if err != nil {
		return 0, err
	}
	r.ShortStr()
	return r.U32(), nil
}

// ExchangeDeclare declares an exchange.
func (ch *Channel) ExchangeDeclare(name, typ string, passive, durable, autoDelete, internal bool, args model.Table) error {
	w := amqp.NewWriter()
	w.U16(0)
	w.ShortStr(name)
	w.ShortStr(typ)
	w.U8(bits(passive, durable, autoDelete, internal, false))
	w.Table(args)
	_, err := ch.call(amqp.ClassExchange, amqp.ExchangeDeclare, w.Bytes(), amqp.ExchangeDeclareOk)
	return err
}

// ExchangeDelete deletes an exchange.
func (ch *Channel) ExchangeDelete(name string) error {
	w := amqp.NewWriter()
	w.U16(0)
	w.ShortStr(name)
	w.U8(0)
	_, err := ch.call(amqp.ClassExchange, amqp.ExchangeDelete, w.Bytes(), amqp.ExchangeDeleteOk)
	return err
}

// QueueDelete deletes a queue.
func (ch *Channel) QueueDelete(name string) error {
	w := amqp.NewWriter()
	w.U16(0)
	w.ShortStr(name)
	w.U8(0)
	_, err := ch.call(amqp.ClassQueue, amqp.QueueDelete, w.Bytes(), amqp.QueueDeleteOk)
	return err
}

// QueueBind binds a queue to an exchange.
func (ch *Channel) QueueBind(queue, exchange, key string, args model.Table) error {
	w := amqp.NewWriter()
	w.U16(0)
	w.ShortStr(queue)
	w.ShortStr(exchange)
	w.ShortStr(key)
	w.U8(0)
	w.Table(args)
	_, err := ch.call(amqp.ClassQueue, amqp.QueueBind, w.Bytes(), amqp.QueueBindOk)
	return err
}

// ExchangeBind binds an exchange to another.
func (ch *Channel) ExchangeBind(destination, source, key string, args model.Table) error {
	return ch.exchangeBinding(amqp.ExchangeBind, amqp.ExchangeBindOk, destination, source, key, args)
}

// ExchangeUnbind removes an exchange-to-exchange binding.
func (ch *Channel) ExchangeUnbind(destination, source, key string, args model.Table) error {
	return ch.exchangeBinding(amqp.ExchangeUnbind, amqp.ExchangeUnbindOk, destination, source, key, args)
}

func (ch *Channel) exchangeBinding(method, ok uint16, destination, source, key string, args model.Table) error {
	w := amqp.NewWriter()
	w.U16(0)
	w.ShortStr(destination)
	w.ShortStr(source)
	w.ShortStr(key)
	w.U8(0)
	w.Table(args)
	_, err := ch.call(amqp.ClassExchange, method, w.Bytes(), ok)
	return err
}

// Qos sets the prefetch count.
func (ch *Channel) Qos(prefetch uint16) error {
	w := amqp.NewWriter()
	w.U32(0)
	w.U16(prefetch)
	w.U8(0)
	_, err := ch.call(amqp.ClassBasic, amqp.BasicQos, w.Bytes(), amqp.BasicQosOk)
	return err
}

// Consume starts a consumer; fn is called for each delivery, in order, on
// the connection's reader. cancelled is called if the server cancels it.
func (ch *Channel) Consume(queue, tag string, noAck, exclusive bool, args model.Table, fn func(Delivery), cancelled func()) (string, error) {
	ch.mu.Lock()
	ch.consumer, ch.cancel = fn, cancelled
	ch.mu.Unlock()
	w := amqp.NewWriter()
	w.U16(0)
	w.ShortStr(queue)
	w.ShortStr(tag)
	w.U8(bits(false, noAck, exclusive, false))
	w.Table(args)
	r, err := ch.call(amqp.ClassBasic, amqp.BasicConsume, w.Bytes(), amqp.BasicConsumeOk)
	if err != nil {
		return "", err
	}
	return r.ShortStr(), nil
}

// Ack acknowledges deliveries.
func (ch *Channel) Ack(tag uint64, multiple bool) error {
	w := amqp.NewWriter()
	w.U64(tag)
	w.U8(bits(multiple))
	return ch.c.writeMethod(ch.id, amqp.ClassBasic, amqp.BasicAck, w.Bytes())
}

// Nack negatively acknowledges deliveries.
func (ch *Channel) Nack(tag uint64, multiple, requeue bool) error {
	w := amqp.NewWriter()
	w.U64(tag)
	w.U8(bits(multiple, requeue))
	return ch.c.writeMethod(ch.id, amqp.ClassBasic, amqp.BasicNack, w.Bytes())
}

// Cancel cancels a consumer and waits for the broker's confirmation.
func (ch *Channel) Cancel(tag string) error {
	w := amqp.NewWriter()
	w.ShortStr(tag)
	w.U8(0)
	_, err := ch.call(amqp.ClassBasic, amqp.BasicCancel, w.Bytes(), amqp.BasicCancelOk)
	return err
}

// Reject rejects a delivery.
func (ch *Channel) Reject(tag uint64, requeue bool) error {
	w := amqp.NewWriter()
	w.U64(tag)
	w.U8(bits(requeue))
	return ch.c.writeMethod(ch.id, amqp.ClassBasic, amqp.BasicReject, w.Bytes())
}

// ConfirmSelect puts the channel in confirm mode; fn receives the broker's
// acks and nacks.
func (ch *Channel) ConfirmSelect(fn func(tag uint64, multiple, ack bool)) error {
	ch.mu.Lock()
	ch.confirm = fn
	ch.mu.Unlock()
	w := amqp.NewWriter()
	w.U8(0)
	_, err := ch.call(amqp.ClassConfirm, amqp.ConfirmSelect, w.Bytes(), amqp.ConfirmSelectOk)
	return err
}

// Publish publishes a message and returns its sequence number (for
// confirms).
func (ch *Channel) Publish(exchange, key string, mandatory bool, props model.Properties, body []byte) (uint64, error) {
	if err := ch.Err(); err != nil {
		return 0, err
	}
	w := amqp.NewWriter()
	w.U16(0)
	w.ShortStr(exchange)
	w.ShortStr(key)
	w.U8(bits(mandatory, false))
	frames := [][]byte{amqp.EncodeFrame(amqp.FrameMethod, ch.id, amqp.EncodeMethod(amqp.ClassBasic, amqp.BasicPublish, w.Bytes()))}
	msg := &model.Message{Properties: props}
	frames = append(frames, amqp.EncodeFrame(amqp.FrameHeader, ch.id, amqp.EncodeContentHeader(msg, uint64(len(body)))))
	max := int(ch.c.frameMax) - 8
	for off := 0; off < len(body); off += max {
		end := min(off+max, len(body))
		frames = append(frames, amqp.EncodeFrame(amqp.FrameBody, ch.id, body[off:end]))
	}
	// The sequence number follows the order of the publishes on the wire.
	ch.pubMu.Lock()
	defer ch.pubMu.Unlock()
	ch.pubSeq++
	return ch.pubSeq, ch.c.writeFrames(frames...)
}
