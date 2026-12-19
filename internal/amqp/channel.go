package amqp

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

type channelDelivery struct {
	consumer *broker.Consumer
	entry    model.Entry
	queue    *broker.Queue
	tag      uint64
	// stale deliveries were returned to their queue by a consumer timeout:
	// acknowledging them is accepted and does nothing.
	stale bool
}

type pendingPublish struct {
	exchange   string
	routingKey string
	mandatory  bool
	immediate  bool
	bodySize   uint64
	props      model.Properties
	hasExpiry  bool // the expiration property was sent, even empty
	body       []byte
}

// txSettle is an acknowledgement deferred until tx.commit. Its deliveries
// have left the unacked map but still count against the prefetch window.
type txSettle struct {
	deliveries []*channelDelivery
	requeue    bool
	reject     bool
	nack       bool
}

type channel struct {
	// pid names the channel in the event exchange's events; closedEvent is
	// set once channel.closed is published.
	pid         string
	closedEvent atomic.Bool
	id          uint16
	conn        *amqpConn

	// permCache holds the latest successful permission checks, as
	// RabbitMQ's channels do, so that repeated operations do not query the
	// authorization backend again.
	permMu     sync.Mutex
	permCache  []string
	topicCache []string

	mu         sync.Mutex
	closed     bool
	closedFlag atomic.Bool
	paused     bool
	pausedFlag atomic.Bool
	consumers  map[string]*broker.Consumer
	unacked    map[uint64]*channelDelivery
	unackedN   atomic.Int64
	nextTag    uint64
	consumerN  uint64

	perConsumerPrefetch uint16
	globalPrefetch      atomic.Uint32

	confirm    bool
	confirms   *confirmTracker
	publishSeq uint64
	tx         bool
	txPending  []pendingPublish
	txSettles  []txSettle

	pending *pendingPublish

	// Direct reply-to: replyPrefix is the channel's registered address
	// prefix, replyAddr the address of its current reply consumer (tagged
	// replyTag), which replaces reply_to "amq.rabbitmq.reply-to" on publish.
	replyPrefix string
	replyAddr   string
	replyTag    string
}

func newChannel(c *amqpConn, id uint16) *channel {
	return &channel{
		id:        id,
		conn:      c,
		consumers: make(map[string]*broker.Consumer),
		unacked:   make(map[uint64]*channelDelivery),
		// Delivery tags start at 1: tag 0 with multiple=true means "all".
		nextTag: 1,
	}
}

// clearPermCache forgets the cached checks, when the user's credentials
// change.
func (ch *channel) clearPermCache() {
	ch.permMu.Lock()
	ch.permCache, ch.topicCache = nil, nil
	ch.permMu.Unlock()
}

// permCacheSize is RabbitMQ's MAX_PERMISSION_CACHE_SIZE.
const permCacheSize = 12

// The cache is kept for users of external backends only: checks of
// internal users are cheap and see permission changes at once.
func (ch *channel) cached(key string) bool { return ch.inCache(&ch.permCache, key) }

func (ch *channel) cache(key string) { ch.addCache(&ch.permCache, key) }

func (ch *channel) inCache(list *[]string, key string) bool {
	if ch.conn.srv.Broker.Auth().IsInternal(ch.conn.user) {
		return false
	}
	ch.permMu.Lock()
	defer ch.permMu.Unlock()
	return slices.Contains(*list, key)
}

func (ch *channel) addCache(list *[]string, key string) {
	if ch.conn.srv.Broker.Auth().IsInternal(ch.conn.user) {
		return
	}
	ch.permMu.Lock()
	defer ch.permMu.Unlock()
	if len(*list) >= permCacheSize {
		*list = (*list)[:permCacheSize-1]
	}
	*list = slices.Insert(*list, 0, key)
}

// allowed checks an action (configure, write or read) on an exchange or
// queue; on a refusal it closes the channel with RabbitMQ's message. The
// default exchange is checked as "amq.default", as in RabbitMQ.
func (ch *channel) allowed(kind, name, action string) bool {
	if kind == "exchange" && name == "" {
		name = "amq.default"
	}
	if ch.conn.direct {
		return true
	}
	key := kind + "\x00" + name + "\x00" + action
	if ch.cached(key) {
		return true
	}
	c := ch.conn
	ok, berr := c.srv.Broker.Auth().Check(c.user, c.vhostName, kind, name, action)
	if ok {
		ch.cache(key)
		return true
	}
	ch.refuse(kind, name, action, berr)
	return false
}

func (ch *channel) refuse(kind, name, action string, berr *auth.BackendError) {
	if berr != nil && berr.Err == auth.ErrBackendCrash {
		ch.fail(ReplyInternalError, "INTERNAL_ERROR")
		return
	}
	c := ch.conn
	msg := fmt.Sprintf("%s access to %s '%s' in vhost '%s' refused for user '%s'", action, kind, name, c.vhostName, c.user)
	if berr != nil {
		msg = berr.Describe(msg, 0)
	}
	ch.fail(ReplyAccessRefused, msg)
}

// allowedAny is the check of a passive declare: any permission on the
// resource will do, tried in the order read, write, configure. A refusal
// is reported as a configure refusal, as in RabbitMQ.
func (ch *channel) allowedAny(kind, name string) bool {
	if kind == "exchange" && name == "" {
		name = "amq.default"
	}
	if ch.conn.direct {
		return true
	}
	actions := []string{"read", "write", "configure"}
	for _, action := range actions {
		if ch.cached(kind + "\x00" + name + "\x00" + action) {
			return true
		}
	}
	c := ch.conn
	var berr *auth.BackendError
	for _, action := range actions {
		ok, err := c.srv.Broker.Auth().Check(c.user, c.vhostName, kind, name, action)
		if ok {
			ch.cache(kind + "\x00" + name + "\x00" + action)
			return true
		}
		if err != nil {
			berr = err
		}
	}
	ch.refuse(kind, name, "configure", berr)
	return false
}

// topicAllowed checks the user's topic permission for a routing or binding
// key on a topic exchange; other exchange types are not restricted. On a
// refusal it closes the channel like RabbitMQ.
func (ch *channel) topicAllowed(exchange, key, action string) bool {
	c := ch.conn
	a := c.srv.Broker.Auth()
	if c.direct || !a.HasTopicPermissions(c.user, c.vhostName) {
		return true
	}
	if ex, ok := c.vhost.Exchange(exchange); !ok || ex.Type != "topic" {
		return true
	}
	ckey := "topic\x00" + exchange + "\x00" + key + "\x00" + action
	if ch.inCache(&ch.topicCache, ckey) {
		return true
	}
	ok, berr := a.CheckTopic(c.user, c.vhostName, exchange, key, action, nil)
	if ok {
		ch.addCache(&ch.topicCache, ckey)
		return true
	}
	if berr != nil && berr.Err == auth.ErrBackendCrash {
		ch.fail(ReplyInternalError, "INTERNAL_ERROR")
		return false
	}
	msg := fmt.Sprintf("%s access to topic '%s' in exchange '%s' in vhost '%s' refused for user '%s'", action, key, exchange, c.vhostName, c.user)
	if berr != nil {
		msg = berr.Describe(msg, 0)
	}
	ch.fail(ReplyAccessRefused, msg)
	return false
}

func (ch *channel) sendMethod(classID, methodID uint16, args []byte) error {
	return ch.conn.send([][]byte{EncodeFrame(FrameMethod, ch.id, EncodeMethod(classID, methodID, args))})
}

func (ch *channel) sendContent(prefix []byte, msg *model.Message) error {
	batch := make([][]byte, 0, 3)
	batch = append(batch, prefix)
	header := EncodeFrame(FrameHeader, ch.id, EncodeContentHeader(msg, uint64(len(msg.Body))))
	batch = append(batch, header)
	maxBody := int(ch.conn.frameMax) - 8
	if maxBody <= 0 {
		maxBody = 131064
	}
	for off := 0; off < len(msg.Body); off += maxBody {
		end := off + maxBody
		if end > len(msg.Body) {
			end = len(msg.Body)
		}
		batch = append(batch, EncodeFrame(FrameBody, ch.id, msg.Body[off:end]))
	}
	return ch.conn.send(batch)
}

func (ch *channel) fail(code uint16, text string) {
	if code == ReplyInternalError {
		// A hard error: RabbitMQ closes the connection, not the channel.
		ch.conn.protocolError(code, text)
		return
	}
	ch.mu.Lock()
	if ch.closed {
		ch.mu.Unlock()
		return
	}
	ch.closed = true
	ch.closedFlag.Store(true)
	ch.mu.Unlock()

	w := NewWriter()
	w.U16(code)
	w.ShortStr(replyText(code, text))
	w.U16(0)
	w.U16(0)
	_ = ch.conn.send([][]byte{EncodeFrame(FrameMethod, ch.id, EncodeMethod(ClassChannel, ChannelClose, w.Bytes()))})
	// The channel stays registered, ignoring frames already in flight, until
	// the client answers with channel.close-ok.
	ch.cleanup()
}

func (ch *channel) cleanup() {
	ch.mu.Lock()
	if ch.confirms != nil {
		ch.confirms.close()
	}
	if ch.replyPrefix != "" {
		ch.conn.vhost.UnregisterReplyTo(ch.replyPrefix)
		ch.replyPrefix, ch.replyAddr, ch.replyTag = "", "", ""
	}
	if ch.closed && len(ch.unacked) == 0 && len(ch.consumers) == 0 {
		ch.mu.Unlock()
		return
	}
	ch.closed = true
	ch.closedFlag.Store(true)
	unacked := ch.unacked
	consumers := ch.consumers
	settles := ch.txSettles
	ch.unacked = make(map[uint64]*channelDelivery)
	ch.consumers = make(map[string]*broker.Consumer)
	ch.txSettles = nil
	ch.txPending = nil
	ch.pending = nil
	ch.unackedN.Store(0)
	ch.mu.Unlock()

	for _, d := range unacked {
		if d.queue != nil && !d.stale {
			d.queue.Requeue(d.consumer, d.entry.ID)
		}
	}
	for _, st := range settles {
		for _, d := range st.deliveries {
			if d.queue != nil && !d.stale {
				d.queue.Requeue(d.consumer, d.entry.ID)
			}
		}
	}
	for _, c := range consumers {
		if c.Queue != nil {
			c.Queue.RemoveConsumer(c)
			ch.emitConsumerDeleted(c)
		}
	}
}

func (ch *channel) CanDeliver(c *broker.Consumer) bool {
	if ch.closedFlag.Load() || ch.pausedFlag.Load() {
		return false
	}
	gp := ch.globalPrefetch.Load()
	if gp > 0 && ch.unackedN.Load() >= int64(gp) {
		return false
	}
	return ch.conn.writable()
}

// traceSource identifies the channel in firehose trace messages.
func (ch *channel) traceSource() broker.TraceSource {
	return broker.TraceSource{
		Connection: ch.conn.connName(),
		User:       ch.conn.user, Channel: int(ch.id),
	}
}

func (ch *channel) Deliver(c *broker.Consumer, e model.Entry) error {
	ch.mu.Lock()
	if ch.closed {
		ch.mu.Unlock()
		return errors.New("amqp: channel closed")
	}
	tag := ch.nextTag
	ch.nextTag++
	if !c.NoAck {
		ch.unacked[tag] = &channelDelivery{consumer: c, entry: e, queue: c.Queue}
		ch.unackedN.Add(1)
	}
	ch.mu.Unlock()

	w := NewWriter()
	w.ShortStr(c.Tag)
	w.U64(tag)
	if e.Redelivered {
		w.U8(1)
	} else {
		w.U8(0)
	}
	w.ShortStr(e.Message.Exchange)
	w.ShortStr(e.Message.RoutingKey)
	prefix := EncodeFrame(FrameMethod, ch.id, EncodeMethod(ClassBasic, BasicDeliver, w.Bytes()))
	if ch.conn.vhost.Tracing() {
		ch.conn.vhost.TraceDeliver(ch.traceSource(), c.Queue.Name, e.Message, e.Redelivered)
	}
	if err := ch.sendContent(prefix, e.Message); err != nil {
		ch.mu.Lock()
		if _, ok := ch.unacked[tag]; ok {
			delete(ch.unacked, tag)
			ch.unackedN.Add(-1)
		}
		ch.mu.Unlock()
		return err
	}
	st := ch.conn.srv.Broker.Stats()
	st.Delivered.Add(1)
	if e.Redelivered {
		st.Redelivered.Add(1)
	}
	return nil
}

// ConsumerCancelled is called by a queue when it is deleted or becomes
// unavailable; it sends basic.cancel to the client.
func (ch *channel) ConsumerCancelled(c *broker.Consumer, tag string) {
	ch.mu.Lock()
	delete(ch.consumers, tag)
	ch.mu.Unlock()
	w := NewWriter()
	w.ShortStr(tag)
	w.U8(0)
	_ = ch.sendMethod(ClassBasic, BasicCancel, w.Bytes())
}

func (ch *channel) handleFrame(f *Frame) bool {
	ch.mu.Lock()
	closed := ch.closed
	ch.mu.Unlock()
	if closed {
		// The broker has sent channel.close: discard everything except the
		// client's channel.close-ok (or a crossing channel.close).
		if f.Type == FrameMethod {
			classID, methodID, _, err := DecodeMethod(f.Payload)
			if err == nil && classID == ClassChannel {
				switch methodID {
				case ChannelCloseOk:
					ch.conn.removeChannel(ch.id)
				case ChannelClose:
					_ = ch.sendMethod(ClassChannel, ChannelCloseOk, nil)
					ch.conn.removeChannel(ch.id)
				}
			}
		}
		return true
	}
	switch f.Type {
	case FrameMethod:
		classID, methodID, r, err := DecodeMethod(f.Payload)
		if err != nil {
			ch.fail(ReplySyntaxError, err.Error())
			return false
		}
		return ch.handleMethod(classID, methodID, r)
	case FrameHeader:
		return ch.handleHeader(f.Payload)
	case FrameBody:
		return ch.handleBody(f.Payload)
	default:
		ch.fail(ReplyFrameError, "unexpected frame type")
		return false
	}
}

func (ch *channel) handleMethod(classID, methodID uint16, r *Reader) bool {
	if classID == ClassConnection {
		ch.fail(ReplyCommandInvalid, "connection method on a channel")
		return false
	}
	switch classID {
	case ClassChannel:
		switch methodID {
		case ChannelFlow:
			active := r.U8()&1 != 0
			ch.mu.Lock()
			ch.paused = !active
			ch.pausedFlag.Store(!active)
			consumers := make([]*broker.Consumer, 0, len(ch.consumers))
			for _, c := range ch.consumers {
				consumers = append(consumers, c)
			}
			ch.mu.Unlock()
			if active {
				for _, c := range consumers {
					c.Queue.Notify()
				}
			}
			w := NewWriter()
			if active {
				w.U8(1)
			} else {
				w.U8(0)
			}
			_ = ch.sendMethod(ClassChannel, ChannelFlowOk, w.Bytes())
			return true
		case ChannelClose:
			_ = r.U16()
			_ = r.ShortStr()
			_ = r.U16()
			_ = r.U16()
			w := NewWriter()
			_ = ch.sendMethod(ClassChannel, ChannelCloseOk, w.Bytes())
			ch.cleanup()
			ch.conn.removeChannel(ch.id)
			return false
		case ChannelCloseOk:
			ch.cleanup()
			ch.conn.removeChannel(ch.id)
			return false
		default:
			ch.fail(ReplyCommandInvalid, "unknown channel method")
			return false
		}
	case ClassExchange:
		return ch.handleExchange(methodID, r)
	case ClassQueue:
		return ch.handleQueue(methodID, r)
	case ClassBasic:
		return ch.handleBasic(methodID, r)
	case ClassConfirm:
		return ch.handleConfirm(methodID, r)
	case ClassTx:
		return ch.handleTx(methodID, r)
	case ClassAccess:
		if methodID == AccessRequest {
			_ = r.ShortStr()
			w := NewWriter()
			w.U16(1)
			_ = ch.sendMethod(ClassAccess, AccessRequestOk, w.Bytes())
			return true
		}
	}
	ch.fail(ReplyCommandInvalid, "unknown method")
	return false
}

func (ch *channel) handleExchange(methodID uint16, r *Reader) bool {
	v := ch.conn.vhost
	switch methodID {
	case ExchangeDeclare:
		_ = r.U16()
		name := r.ShortStr()
		typ := r.ShortStr()
		bits := r.U8()
		passive := bits&1 != 0
		durable := bits&2 != 0
		autoDelete := bits&4 != 0
		internal := bits&8 != 0
		noWait := bits&16 != 0
		args := r.Table()
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if passive && !ch.allowedAny("exchange", name) || !passive && !ch.allowed("exchange", name, "configure") {
			return false
		}
		_, err := v.As(ch.conn.user).DeclareExchange(name, typ, passive, durable, autoDelete, internal, args)
		if err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		if !noWait {
			w := NewWriter()
			if e := ch.sendMethod(ClassExchange, ExchangeDeclareOk, w.Bytes()); e != nil {
				return false
			}
		}
		return true
	case ExchangeDelete:
		_ = r.U16()
		name := r.ShortStr()
		bits := r.U8()
		ifUnused := bits&1 != 0
		noWait := bits&2 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.allowed("exchange", name, "configure") {
			return false
		}
		if name == "" {
			ch.fail(ReplyAccessRefused, "operation not permitted on the default exchange")
			return false
		}
		// Deleting a missing exchange succeeds, as in RabbitMQ.
		if err := v.As(ch.conn.user).DeleteExchange(name, ifUnused); err != nil && err.Code != ReplyNotFound {
			ch.fail(err.Code, err.Text)
			return false
		}
		if !noWait {
			_ = ch.sendMethod(ClassExchange, ExchangeDeleteOk, nil)
		}
		return true
	case ExchangeBind:
		_ = r.U16()
		destination := r.ShortStr()
		source := r.ShortStr()
		key := r.ShortStr()
		noWait := r.U8()&1 != 0
		args := r.Table()
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.allowed("exchange", destination, "write") || !ch.allowed("exchange", source, "read") {
			return false
		}
		if !ch.topicAllowed(source, key, "read") {
			return false
		}
		if err := v.As(ch.conn.user).BindExchange(destination, source, key, args); err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		if !noWait {
			_ = ch.sendMethod(ClassExchange, ExchangeBindOk, nil)
		}
		return true
	case ExchangeUnbind:
		_ = r.U16()
		destination := r.ShortStr()
		source := r.ShortStr()
		key := r.ShortStr()
		noWait := r.U8()&1 != 0
		args := r.Table()
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.allowed("exchange", destination, "write") || !ch.allowed("exchange", source, "read") {
			return false
		}
		if !ch.topicAllowed(source, key, "read") {
			return false
		}
		if err := v.As(ch.conn.user).UnbindExchange(destination, source, key, args); err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		if !noWait {
			_ = ch.sendMethod(ClassExchange, ExchangeUnbindOk, nil)
		}
		return true
	}
	ch.fail(ReplyCommandInvalid, "unknown exchange method")
	return false
}

func (ch *channel) handleQueue(methodID uint16, r *Reader) bool {
	v := ch.conn.vhost
	switch methodID {
	case QueueDeclare:
		_ = r.U16()
		name := r.ShortStr()
		bits := r.U8()
		passive := bits&1 != 0
		durable := bits&2 != 0
		exclusive := bits&4 != 0
		autoDelete := bits&8 != 0
		noWait := bits&16 != 0
		args := r.Table()
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if name == broker.ReplyToQueue || broker.IsReplyTo(name) && ch.replyToExists(name) {
			// Like RabbitMQ, whatever the flags: no messages, one consumer.
			if !noWait {
				w := NewWriter()
				w.ShortStr(name)
				w.U32(0)
				w.U32(1)
				return ch.sendMethod(ClassQueue, QueueDeclareOk, w.Bytes()) == nil
			}
			return true
		}
		resource := name
		if resource == "" {
			resource = "amq.gen"
		}
		if passive && !ch.allowedAny("queue", resource) || !passive && !ch.allowed("queue", resource, "configure") {
			return false
		}
		q, err := v.As(ch.conn.user).DeclareQueue(name, passive, durable, exclusive, autoDelete, args, ch.conn.baseCtx)
		if err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		if !noWait {
			ready, _ := q.DepthNow()
			consumers := len(q.Consumers())
			w := NewWriter()
			w.ShortStr(q.Name)
			w.U32(uint32(ready))
			w.U32(uint32(consumers))
			if e := ch.sendMethod(ClassQueue, QueueDeclareOk, w.Bytes()); e != nil {
				return false
			}
		}
		return true
	case QueueBind:
		_ = r.U16()
		queue := r.ShortStr()
		exchange := r.ShortStr()
		key := r.ShortStr()
		noWait := r.U8()&1 != 0
		args := r.Table()
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.allowed("queue", queue, "write") || !ch.allowed("exchange", exchange, "read") {
			return false
		}
		if !ch.topicAllowed(exchange, key, "read") {
			return false
		}
		if _, err := v.QueueFor(queue, ch.conn.baseCtx); err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		if err := v.As(ch.conn.user).BindQueue(queue, exchange, key, args); err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		if !noWait {
			_ = ch.sendMethod(ClassQueue, QueueBindOk, nil)
		}
		return true
	case QueueUnbind:
		_ = r.U16()
		queue := r.ShortStr()
		exchange := r.ShortStr()
		key := r.ShortStr()
		args := r.Table()
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.allowed("queue", queue, "write") || !ch.allowed("exchange", exchange, "read") {
			return false
		}
		if !ch.topicAllowed(exchange, key, "read") {
			return false
		}
		if _, err := v.QueueFor(queue, ch.conn.baseCtx); err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		if err := v.As(ch.conn.user).UnbindQueue(queue, exchange, key, args); err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		_ = ch.sendMethod(ClassQueue, QueueUnbindOk, nil)
		return true
	case QueuePurge:
		_ = r.U16()
		queue := r.ShortStr()
		noWait := r.U8()&1 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.allowed("queue", queue, "read") {
			return false
		}
		pq, err := v.QueueForUse(queue, ch.conn.baseCtx)
		if err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		if pq.IsStream() {
			ch.conn.protocolError(ReplyNotImplemented, fmt.Sprintf("queue.purge not supported by stream queues queue '%s' in vhost '%s'", queue, ch.conn.vhostName))
			return false
		}
		n, err := v.PurgeQueue(queue)
		if err != nil {
			ch.fail(err.Code, err.Text)
			return false
		}
		if !noWait {
			w := NewWriter()
			w.U32(uint32(n))
			_ = ch.sendMethod(ClassQueue, QueuePurgeOk, w.Bytes())
		}
		return true
	case QueueDelete:
		_ = r.U16()
		queue := r.ShortStr()
		bits := r.U8()
		ifUnused := bits&1 != 0
		ifEmpty := bits&2 != 0
		noWait := bits&4 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.allowed("queue", queue, "configure") {
			return false
		}
		var count int
		q, qerr := v.QueueFor(queue, ch.conn.baseCtx)
		switch {
		case qerr != nil && qerr.Code == ReplyNotFound:
			// Deleting a missing queue succeeds, as in RabbitMQ.
		case qerr != nil:
			ch.fail(qerr.Code, qerr.Text)
			return false
		default:
			if !q.IsStream() { // RabbitMQ reports 0 for streams
				count, _ = q.DepthNow()
			}
			if err := v.As(ch.conn.user).DeleteQueue(queue, ifUnused, ifEmpty); err != nil && err.Code != ReplyNotFound {
				ch.fail(err.Code, err.Text)
				return false
			}
		}
		if !noWait {
			w := NewWriter()
			w.U32(uint32(count))
			_ = ch.sendMethod(ClassQueue, QueueDeleteOk, w.Bytes())
		}
		return true
	}
	ch.fail(ReplyCommandInvalid, "unknown queue method")
	return false
}

func (ch *channel) handleBasic(methodID uint16, r *Reader) bool {
	switch methodID {
	case BasicQos:
		prefetchSize := r.U32()
		prefetchCount := r.U16()
		global := r.U8()&1 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if prefetchSize != 0 {
			ch.fail(ReplyNotImplemented, "prefetch-size is not supported")
			return false
		}
		ch.mu.Lock()
		if global {
			ch.globalPrefetch.Store(uint32(prefetchCount))
		} else {
			ch.perConsumerPrefetch = prefetchCount
			for _, c := range ch.consumers {
				c.Prefetch = int(prefetchCount)
			}
		}
		consumers := make([]*broker.Consumer, 0, len(ch.consumers))
		for _, c := range ch.consumers {
			consumers = append(consumers, c)
		}
		ch.mu.Unlock()
		for _, c := range consumers {
			c.Queue.Notify()
		}
		_ = ch.sendMethod(ClassBasic, BasicQosOk, nil)
		return true

	case BasicConsume:
		_ = r.U16()
		queueName := r.ShortStr()
		tag := r.ShortStr()
		bits := r.U8()
		noAck := bits&2 != 0
		exclusive := bits&4 != 0
		noWait := bits&8 != 0
		args := r.Table()
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if queueName == broker.ReplyToQueue {
			return ch.consumeReplyTo(tag, noAck, noWait)
		}
		if !ch.allowed("queue", queueName, "read") {
			return false
		}
		q, qerr := ch.conn.vhost.QueueForUse(queueName, ch.conn.baseCtx)
		if qerr != nil {
			ch.fail(qerr.Code, qerr.Text)
			return false
		}
		if tag == "" {
			ch.mu.Lock()
			ch.consumerN++
			tag = fmt.Sprintf("ctag-%s-%d-%d", ch.conn.baseCtx, ch.id, ch.consumerN)
			ch.mu.Unlock()
		}
		ch.mu.Lock()
		if _, exists := ch.consumers[tag]; exists {
			ch.mu.Unlock()
			ch.fail(ReplyPreconditionFail, "consumer tag already in use")
			return false
		}
		ch.mu.Unlock()
		var stream *broker.StreamSpec
		if q.IsStream() {
			// As in RabbitMQ: stream consumers need a prefetch count and
			// manual acknowledgements.
			where := fmt.Sprintf("stream queue '%s' in vhost '%s'", q.Name, ch.conn.vhostName)
			if ch.perConsumerPrefetch == 0 && ch.globalPrefetch.Load() == 0 {
				ch.fail(ReplyPreconditionFail, "consumer prefetch count is not set for "+where)
				return false
			}
			if noAck {
				ch.conn.protocolError(ReplyNotImplemented, "automatic acknowledgement not supported by "+where)
				return false
			}
			var serr *broker.Error
			if stream, serr = q.ParseStreamConsumerArgs(args); serr != nil {
				ch.fail(serr.Code, serr.Text)
				return false
			}
		}
		timeout, hasTimeout, terr := q.ConsumerTimeoutArg(args)
		if terr != nil {
			ch.fail(terr.Code, terr.Text)
			return false
		}
		c := &broker.Consumer{
			Tag: tag, Queue: q, NoAck: noAck, Exclusive: exclusive,
			Priority: int(argInt(args["x-priority"])), Prefetch: int(ch.perConsumerPrefetch), Sink: ch,
			Timeout: timeout, HasTimeout: hasTimeout, Stream: stream,
		}
		ch.mu.Lock()
		ch.consumers[tag] = c
		ch.mu.Unlock()
		if err := q.AddConsumer(c); err != nil {
			ch.mu.Lock()
			delete(ch.consumers, tag)
			ch.mu.Unlock()
			ch.fail(err.Code, err.Text)
			return false
		}
		if !noWait {
			w := NewWriter()
			w.ShortStr(tag)
			if err := ch.sendMethod(ClassBasic, BasicConsumeOk, w.Bytes()); err != nil {
				return false
			}
		}
		c.Ready.Store(true)
		ch.emitConsumerCreated(c, args)
		q.Notify()
		return true

	case BasicCancel:
		tag := r.ShortStr()
		noWait := r.U8()&1 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		ch.mu.Lock()
		c, ok := ch.consumers[tag]
		if ok {
			delete(ch.consumers, tag)
		}
		reply := !ok && tag != "" && tag == ch.replyTag
		if reply {
			ch.replyTag, ch.replyAddr = "", ""
		}
		ch.mu.Unlock()
		if reply {
			if !noWait {
				w := NewWriter()
				w.ShortStr(tag)
				_ = ch.sendMethod(ClassBasic, BasicCancelOk, w.Bytes())
			}
			return true
		}
		if !ok {
			ch.fail(ReplyNotFound, "consumer tag not found")
			return false
		}
		// Outstanding deliveries stay unacked: after basic.cancel the client
		// may still acknowledge them, as in RabbitMQ.
		c.Queue.RemoveConsumer(c)
		ch.emitConsumerDeleted(c)
		if !noWait {
			w := NewWriter()
			w.ShortStr(tag)
			_ = ch.sendMethod(ClassBasic, BasicCancelOk, w.Bytes())
		}
		return true

	case BasicPublish:
		_ = r.U16()
		exchange := r.ShortStr()
		key := r.ShortStr()
		bits := r.U8()
		mandatory := bits&1 != 0
		immediate := bits&2 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if immediate {
			ch.fail(ReplyNotImplemented, "immediate delivery is not supported")
			return false
		}
		ch.mu.Lock()
		if ch.pending != nil {
			ch.mu.Unlock()
			ch.fail(ReplyUnexpectedFrame, "publish already in progress")
			return false
		}
		ch.pending = &pendingPublish{exchange: exchange, routingKey: key, mandatory: mandatory, immediate: immediate}
		ch.mu.Unlock()
		return true

	case BasicGet:
		_ = r.U16()
		queueName := r.ShortStr()
		noAck := r.U8()&1 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.allowed("queue", queueName, "read") {
			return false
		}
		q, qerr := ch.conn.vhost.QueueForUse(queueName, ch.conn.baseCtx)
		if qerr != nil {
			ch.fail(qerr.Code, qerr.Text)
			return false
		}
		if q.IsStream() {
			ch.conn.protocolError(ReplyNotImplemented, fmt.Sprintf("basic.get not supported by stream queues queue '%s' in vhost '%s'", queueName, ch.conn.vhostName))
			return false
		}
		e, remaining, ok := q.Get(noAck)
		if !ok {
			w := NewWriter()
			w.ShortStr("")
			_ = ch.sendMethod(ClassBasic, BasicGetEmpty, w.Bytes())
			ch.conn.srv.Broker.Stats().GetEmpty.Add(1)
			return true
		}
		var tag uint64
		if !noAck {
			ch.mu.Lock()
			tag = ch.nextTag
			ch.nextTag++
			ch.unacked[tag] = &channelDelivery{entry: e, queue: q}
			ch.unackedN.Add(1)
			ch.mu.Unlock()
		}
		w := NewWriter()
		w.U64(tag)
		if e.Redelivered {
			w.U8(1)
		} else {
			w.U8(0)
		}
		w.ShortStr(e.Message.Exchange)
		w.ShortStr(e.Message.RoutingKey)
		w.U32(uint32(remaining))
		prefix := EncodeFrame(FrameMethod, ch.id, EncodeMethod(ClassBasic, BasicGetOk, w.Bytes()))
		_ = ch.sendContent(prefix, e.Message)
		if ch.conn.vhost.Tracing() {
			ch.conn.vhost.TraceDeliver(ch.traceSource(), q.Name, e.Message, e.Redelivered)
		}
		st := ch.conn.srv.Broker.Stats()
		st.Delivered.Add(1)
		st.Gets.Add(1)
		if e.Redelivered {
			st.Redelivered.Add(1)
		}
		return true

	case BasicAck:
		tag := r.U64()
		multiple := r.U8()&1 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.settle(tag, multiple, false, false, false) {
			ch.fail(ReplyPreconditionFail, fmt.Sprintf("unknown delivery tag %d", tag))
			return false
		}
		return true

	case BasicReject:
		tag := r.U64()
		requeue := r.U8()&1 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.settle(tag, false, requeue, true, false) {
			ch.fail(ReplyPreconditionFail, fmt.Sprintf("unknown delivery tag %d", tag))
			return false
		}
		return true

	case BasicNack:
		tag := r.U64()
		bits := r.U8()
		multiple := bits&1 != 0
		requeue := bits&2 != 0
		if r.Err() != nil {
			ch.fail(ReplySyntaxError, r.Err().Error())
			return false
		}
		if !ch.settle(tag, multiple, requeue, true, true) {
			ch.fail(ReplyPreconditionFail, fmt.Sprintf("unknown delivery tag %d", tag))
			return false
		}
		return true

	case BasicRecover, BasicRecoverAsync:
		_ = r.U8()
		ch.requeueAll()
		if methodID == BasicRecover {
			_ = ch.sendMethod(ClassBasic, BasicRecoverOk, nil)
		}
		return true
	}
	ch.fail(ReplyCommandInvalid, "unknown basic method")
	return false
}

func (ch *channel) handleConfirm(methodID uint16, r *Reader) bool {
	if methodID != ConfirmSelect {
		ch.fail(ReplyCommandInvalid, "unknown confirm method")
		return false
	}
	noWait := r.U8()&1 != 0
	ch.mu.Lock()
	if ch.tx {
		ch.mu.Unlock()
		ch.fail(ReplyPreconditionFail, "cannot use publisher confirms with transactions")
		return false
	}
	ch.confirm = true
	if ch.confirms == nil {
		ch.confirms = newConfirmTracker(ch)
	}
	ch.mu.Unlock()
	if !noWait {
		_ = ch.sendMethod(ClassConfirm, ConfirmSelectOk, nil)
	}
	return true
}

func (ch *channel) handleTx(methodID uint16, r *Reader) bool {
	switch methodID {
	case TxSelect:
		ch.mu.Lock()
		if ch.confirm {
			ch.mu.Unlock()
			ch.fail(ReplyPreconditionFail, "cannot use transactions with publisher confirms")
			return false
		}
		ch.tx = true
		ch.mu.Unlock()
		_ = ch.sendMethod(ClassTx, TxSelectOk, nil)
		return true
	case TxCommit:
		ch.mu.Lock()
		if !ch.tx {
			ch.mu.Unlock()
			ch.fail(ReplyPreconditionFail, "channel is not transactional")
			return false
		}
		batch := ch.txPending
		settles := ch.txSettles
		ch.txPending = nil
		ch.txSettles = nil
		ch.mu.Unlock()
		// Like RabbitMQ, tx.commit-ok is sent once the published messages
		// are on disk.
		var durable sync.WaitGroup
		for i := range batch {
			if !ch.routePublish(&batch[i], &durable) {
				return false
			}
		}
		for _, st := range settles {
			ch.applySettle(st.deliveries, st.requeue, st.reject, st.nack)
		}
		durable.Wait()
		_ = ch.sendMethod(ClassTx, TxCommitOk, nil)
		return true
	case TxRollback:
		ch.mu.Lock()
		if !ch.tx {
			ch.mu.Unlock()
			ch.fail(ReplyPreconditionFail, "channel is not transactional")
			return false
		}
		ch.txPending = nil
		// Rolled-back acknowledgements become outstanding deliveries again.
		for _, st := range ch.txSettles {
			for _, d := range st.deliveries {
				ch.unacked[d.tag] = d
			}
		}
		ch.txSettles = nil
		ch.mu.Unlock()
		_ = ch.sendMethod(ClassTx, TxRollbackOk, nil)
		return true
	}
	ch.fail(ReplyCommandInvalid, "unknown tx method")
	return false
}

func (ch *channel) handleHeader(payload []byte) bool {
	ch.mu.Lock()
	p := ch.pending
	ch.mu.Unlock()
	if p == nil {
		ch.fail(ReplyUnexpectedFrame, "content header without publish")
		return false
	}
	bodySize, props, err := DecodeContentHeader(payload)
	if err != nil {
		ch.fail(ReplySyntaxError, err.Error())
		return false
	}
	if int64(bodySize) > ch.conn.srv.Config.MaxMessageSize {
		ch.mu.Lock()
		ch.pending = nil
		ch.mu.Unlock()
		ch.fail(ReplyContentTooLarge, "message too large")
		return false
	}
	ch.mu.Lock()
	p.bodySize = bodySize
	p.props = props
	p.hasExpiry = len(payload) >= 14 && ParsePropertyFlags(payload[12:])&flagExpiration != 0
	p.body = make([]byte, 0, int(bodySize))
	ch.mu.Unlock()
	if bodySize == 0 {
		return ch.finishPublish()
	}
	return true
}

func (ch *channel) handleBody(payload []byte) bool {
	ch.mu.Lock()
	p := ch.pending
	ch.mu.Unlock()
	if p == nil {
		ch.fail(ReplyUnexpectedFrame, "content body without publish")
		return false
	}
	ch.mu.Lock()
	if uint64(len(p.body)+len(payload)) > p.bodySize {
		ch.pending = nil
		ch.mu.Unlock()
		ch.fail(ReplyUnexpectedFrame, "content body exceeds announced size")
		return false
	}
	p.body = append(p.body, payload...)
	done := uint64(len(p.body)) == p.bodySize
	ch.mu.Unlock()
	if done {
		return ch.finishPublish()
	}
	return true
}

func (ch *channel) finishPublish() bool {
	ch.mu.Lock()
	p := ch.pending
	ch.pending = nil
	if p == nil {
		ch.mu.Unlock()
		return true
	}
	ch.conn.published = true
	if ch.tx {
		copyP := *p
		copyP.body = append([]byte(nil), p.body...)
		ch.txPending = append(ch.txPending, copyP)
		ch.mu.Unlock()
		return true
	}
	ch.mu.Unlock()
	return ch.routePublish(p, nil)
}

// routePublish routes a complete message. With confirms, the basic.ack (or
// nack) is sent by the confirm tracker once the message is durable; durable,
// when not nil, is used by transactions to wait for the disk instead.
func (ch *channel) routePublish(p *pendingPublish, durable *sync.WaitGroup) bool {
	// basic.publish needs write permission on the exchange.
	if !ch.allowed("exchange", p.exchange, "write") {
		return false
	}
	if !ch.topicAllowed(p.exchange, p.routingKey, "write") {
		return false
	}
	if p.props.ReplyTo == broker.ReplyToQueue {
		ch.mu.Lock()
		addr := ch.replyAddr
		ch.mu.Unlock()
		if addr == "" {
			ch.fail(ReplyPreconditionFail, "fast reply consumer does not exist")
			return false
		}
		p.props.ReplyTo = addr
	}
	if err := broker.CheckPublishProperties(p.props.UserID, ch.conn.user,
		p.props.UserID != "" && (ch.conn.direct || ch.conn.srv.Broker.Auth().HasTag(ch.conn.user, "impersonator")),
		p.props.Expiration, p.hasExpiry || p.props.Expiration != ""); err != nil {
		ch.fail(err.Code, err.Text)
		return false
	}
	ch.mu.Lock()
	confirms := ch.confirms
	var seq uint64
	if confirms != nil {
		// Publishes before confirm.select are not numbered: the first
		// confirmed publish is delivery tag 1.
		ch.publishSeq++
		seq = ch.publishSeq
	}
	ch.mu.Unlock()

	msg := &model.Message{Exchange: p.exchange, RoutingKey: p.routingKey, Properties: p.props, Body: p.body}
	var onDurable func()
	var pc *publishConfirm
	switch {
	case confirms != nil:
		pc = &publishConfirm{}
		pc.pending.Store(2)
		onDurable = func() { ch.confirmed(confirms, seq, pc) }
	case durable != nil && msg.Persistent():
		durable.Add(1)
		onDurable = durable.Done
	}
	var onReject func()
	if pc != nil {
		onReject = func() { pc.rejected.Store(true) }
	}
	res, err := ch.conn.vhost.PublishConfirmed(p.exchange, p.routingKey, msg, onDurable, onReject)
	if err != nil {
		ch.fail(err.Code, err.Text)
		return false
	}
	if ch.conn.vhost.Tracing() {
		ch.conn.vhost.TracePublish(ch.traceSource(), p.exchange, p.routingKey, msg, res.Queues)
	}
	if res.Routed == 0 && p.mandatory {
		w := NewWriter()
		w.U16(ReplyNoRoute)
		w.ShortStr("NO_ROUTE")
		w.ShortStr(p.exchange)
		w.ShortStr(p.routingKey)
		prefix := EncodeFrame(FrameMethod, ch.id, EncodeMethod(ClassBasic, BasicReturn, w.Bytes()))
		if e := ch.sendContent(prefix, msg); e != nil {
			return false
		}
		ch.conn.srv.Broker.Stats().Returned.Add(1)
	}
	if pc != nil {
		// A queue with x-overflow=reject-publish refused the message.
		if res.Rejected > 0 {
			pc.rejected.Store(true)
		}
		ch.confirmed(confirms, seq, pc)
	}
	return true
}

// confirmed is called twice per confirmed publish, once routed and once
// durable; the second call hands the outcome to the tracker.
func (ch *channel) confirmed(t *confirmTracker, seq uint64, pc *publishConfirm) {
	if pc.pending.Add(-1) == 0 {
		t.complete(seq, !pc.rejected.Load())
	}
}

// settle acknowledges (reject false), rejects or nacks deliveries.
func (ch *channel) settle(tag uint64, multiple, requeue, reject, nack bool) bool {
	ch.mu.Lock()
	var tags []uint64
	if multiple {
		for t := range ch.unacked {
			if tag == 0 || t <= tag {
				tags = append(tags, t)
			}
		}
	} else if _, ok := ch.unacked[tag]; ok {
		tags = append(tags, tag)
	}
	if len(tags) == 0 {
		ch.mu.Unlock()
		return false
	}
	deliveries := make([]*channelDelivery, 0, len(tags))
	for _, t := range tags {
		d := ch.unacked[t]
		d.tag = t
		deliveries = append(deliveries, d)
		delete(ch.unacked, t)
	}
	if ch.tx {
		// Acknowledgements on a transactional channel take effect on commit.
		ch.txSettles = append(ch.txSettles, txSettle{deliveries: deliveries, requeue: requeue, reject: reject, nack: nack})
		ch.mu.Unlock()
		return true
	}
	ch.mu.Unlock()
	ch.applySettle(deliveries, requeue, reject, nack)
	return true
}

// applySettle settles deliveries. A requeued nack is not a failed delivery
// for quorum queues, while a requeued reject is, as in RabbitMQ 4.3.
func (ch *channel) applySettle(deliveries []*channelDelivery, requeue, reject, nack bool) {
	for _, d := range deliveries {
		if d.stale {
			continue
		}
		ch.unackedN.Add(-1)
		switch {
		case nack && requeue:
			d.queue.Release(d.consumer, d.entry.ID)
		case reject:
			d.queue.Reject(d.consumer, d.entry.ID, requeue)
		default:
			d.queue.Ack(d.consumer, d.entry.ID)
			ch.conn.srv.Broker.Stats().Acked.Add(1)
		}
	}
}

func (ch *channel) requeueAll() {
	ch.mu.Lock()
	deliveries := make([]*channelDelivery, 0, len(ch.unacked))
	for t, d := range ch.unacked {
		deliveries = append(deliveries, d)
		delete(ch.unacked, t)
	}
	ch.unackedN.Store(0)
	ch.mu.Unlock()
	for _, d := range deliveries {
		if !d.stale {
			d.queue.Release(d.consumer, d.entry.ID)
		}
	}
}

// ConsumerTimedOut implements broker.TimeoutSink. With closeChannel the
// channel is closed as RabbitMQ's close_channel response does; otherwise the
// queue already returned the consumer's deliveries, so they are marked stale
// and the client receives basic.cancel. Like RabbitMQ, the consumer stays
// registered, so the client may still cancel it.
func (ch *channel) ConsumerTimedOut(c *broker.Consumer, closeChannel bool) {
	if closeChannel {
		ch.fail(ReplyPreconditionFail, fmt.Sprintf("delivery acknowledgement on channel %d timed out. "+
			"This timeout value can be configured, see consumers doc guide to learn more", ch.id))
		return
	}
	ch.mu.Lock()
	for _, d := range ch.unacked {
		if d.consumer == c && !d.stale {
			d.stale = true
			ch.unackedN.Add(-1)
		}
	}
	for _, st := range ch.txSettles {
		for _, d := range st.deliveries {
			if d.consumer == c && !d.stale {
				// Deferred acknowledgements still count against prefetch.
				d.stale = true
				ch.unackedN.Add(-1)
			}
		}
	}
	active := ch.consumers[c.Tag] == c
	closed := ch.closed
	ch.mu.Unlock()
	if active && !closed {
		w := NewWriter()
		w.ShortStr(c.Tag)
		w.U8(0)
		_ = ch.sendMethod(ClassBasic, BasicCancel, w.Bytes())
	}
}

func argInt(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case uint:
		return int64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case uint64:
		return int64(x)
	case float32:
		return int64(x)
	case float64:
		return int64(x)
	}
	return 0
}

// ChannelRef identifies the channel for the management API.
func (ch *channel) ChannelRef() (uint64, int) { return ch.conn.id, int(ch.id) }

// consumeReplyTo starts the channel's direct reply-to consumer.
func (ch *channel) consumeReplyTo(tag string, noAck, noWait bool) bool {
	if !noAck {
		ch.fail(ReplyPreconditionFail, "reply consumer cannot acknowledge")
		return false
	}
	ch.mu.Lock()
	if ch.replyTag != "" {
		ch.mu.Unlock()
		ch.fail(ReplyPreconditionFail, "reply consumer already set")
		return false
	}
	if tag == "" {
		ch.consumerN++
		tag = fmt.Sprintf("ctag-%s-%d-%d", ch.conn.baseCtx, ch.id, ch.consumerN)
	}
	if _, exists := ch.consumers[tag]; exists {
		ch.mu.Unlock()
		ch.fail(ReplyPreconditionFail, "consumer tag already in use")
		return false
	}
	if ch.replyPrefix == "" {
		ch.replyPrefix = ch.conn.vhost.RegisterReplyTo(ch)
	}
	ch.replyTag = tag
	ch.replyAddr = ch.replyPrefix + "." + broker.NewReplyKey()
	ch.mu.Unlock()
	if !noWait {
		w := NewWriter()
		w.ShortStr(tag)
		return ch.sendMethod(ClassBasic, BasicConsumeOk, w.Bytes()) == nil
	}
	return true
}

// replyToExists reports whether a direct reply-to address has a consumer.
func (ch *channel) replyToExists(address string) bool {
	_, ok := ch.conn.vhost.ReplyTo(address)
	return ok
}

// DeliverReply implements broker.ReplySink: replies skip the queues and go
// straight to the reply consumer, which never acknowledges them. As in
// RabbitMQ, the address routes for as long as the channel is open: a reply
// arriving after basic.cancel is dropped, not returned.
func (ch *channel) DeliverReply(msg *model.Message) bool {
	ch.mu.Lock()
	if ch.closed {
		ch.mu.Unlock()
		return false
	}
	if ch.replyTag == "" {
		ch.mu.Unlock()
		return true
	}
	ctag := ch.replyTag
	tag := ch.nextTag
	ch.nextTag++
	ch.mu.Unlock()
	w := NewWriter()
	w.ShortStr(ctag)
	w.U64(tag)
	w.U8(0)
	w.ShortStr(msg.Exchange)
	w.ShortStr(msg.RoutingKey)
	prefix := EncodeFrame(FrameMethod, ch.id, EncodeMethod(ClassBasic, BasicDeliver, w.Bytes()))
	if ch.sendContent(prefix, msg) != nil {
		return false
	}
	ch.conn.srv.Broker.Stats().Delivered.Add(1)
	return true
}
