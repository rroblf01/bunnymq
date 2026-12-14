package amqp10

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// session is an AMQP 1.0 session. The reader goroutine owns links, pairs
// and the incoming side; mu guards the outgoing side, which queue
// goroutines use to deliver. Lock order: queue lock, then mu, then the
// connection's write lock.
type session struct {
	c       *conn
	channel uint16
	pid     string // names the session in events
	ending  bool   // ended with an error, waiting for the client's end

	links map[uint32]*link // by handle
	pairs map[string]*mgmtPair
	// closing holds handles the server detached, waiting for the client's
	// detach.
	closing map[uint32]bool

	nextIncomingID uint32
	incomingWindow uint32

	mu                   sync.Mutex
	ended                bool
	nextOutgoingID       uint32
	remoteIncomingWindow uint32
	nextDeliveryID       uint32
	unsettled            map[uint32]*outDelivery // by delivery id
}

// outDelivery is a delivery to a client waiting for its settlement.
type outDelivery struct {
	l  *link
	id uint64 // the queue's entry id
}

// link is an attached link. role is the client's role: true when the client
// receives (we send from a queue).
type link struct {
	s      *session
	handle uint32
	name   string
	role   bool

	// Outgoing links (guarded by s.mu).
	queue         *broker.Queue
	consumer      *broker.Consumer
	settled       bool
	credit        uint32
	deliveryCount uint32
	drain         bool
	detached      bool
	// serverDetached is set once the server sent its detach.
	serverDetached bool
	registryID     string
	tempQueue      string // a v1 exchange source's server-named queue
	dynamicQueue   string // the queue of a temporary-queue terminus
	replyPrefix    string // the direct reply-to prefix of a volatile source

	// Incoming links (reader goroutine).
	dest       destination
	anonymous  bool
	inCredit   uint32
	inCount    uint32
	assembly   []byte
	assembling bool
	asmID      uint32
	asmSettled bool

	mgmt *mgmtPair
}

func (s *session) send(desc uint64, fields []any, payload []byte) error {
	return s.c.send(FrameAMQP, s.channel, desc, fields, payload)
}

// endWith ends the session with an error.
func (s *session) endWith(err *amqpError) {
	if s.ending {
		return
	}
	s.teardown()
	s.ending = true
	_ = s.send(perfEnd, []any{err.value()}, nil)
}

// teardown releases every link of the session.
func (s *session) teardown() {
	for h, l := range s.links {
		s.releaseLink(l)
		delete(s.links, h)
	}
	s.mu.Lock()
	s.ended = true
	s.mu.Unlock()
}

// releaseLink stops a link's consumer and returns its unsettled deliveries
// to the queue.
func (s *session) releaseLink(l *link) {
	s.mu.Lock()
	l.detached = true
	consumer, q := l.consumer, l.queue
	var ids []uint64
	for id, d := range s.unsettled {
		if d.l == l {
			ids = append(ids, d.id)
			delete(s.unsettled, id)
		}
	}
	reg := l.registryID
	l.registryID = ""
	s.mu.Unlock()
	if reg != "" {
		s.c.srv.Broker.UnregisterSubscription(reg)
	}
	if consumer != nil && q != nil {
		q.RemoveConsumer(consumer)
		s.emitConsumer(false, l)
		for _, id := range ids {
			q.Requeue(consumer, id)
		}
	}
	if l.tempQueue != "" {
		_ = s.c.v.DeleteQueue(l.tempQueue, false, false)
	}
	if l.dynamicQueue != "" {
		_ = s.c.v.As(s.c.user).DeleteQueue(l.dynamicQueue, false, false)
	}
	if l.replyPrefix != "" {
		s.c.v.UnregisterReplyTo(l.replyPrefix)
	}
	if l.mgmt != nil {
		if l.mgmt.in == l {
			l.mgmt.in = nil
		} else if l.mgmt.out == l {
			l.mgmt.out = nil
		}
		if l.mgmt.in == nil && l.mgmt.out == nil {
			delete(s.pairs, l.mgmt.name)
		}
	}
}

// refuseAttach answers an attach the session cannot accept: an attach with
// a null terminus, then a closing detach with the error.
func (s *session) refuseAttach(f *frame, err *amqpError) {
	name := field(f.Fields, 0)
	handle := asUint(field(f.Fields, 1))
	role := asBool(field(f.Fields, 2))
	var source, target any
	if role {
		target = field(f.Fields, 6)
	} else {
		source = field(f.Fields, 5)
	}
	fields := []any{name, handle, !role, field(f.Fields, 3), field(f.Fields, 4), source, target}
	if role {
		// We would be the sender: an initial delivery count.
		fields = append(fields, nil, nil, uint32(0))
	}
	// Both frames in one write, so the client sees the refusal with the
	// attach.
	out := encodeFrame(FrameAMQP, s.channel, perfAttach, trimList(fields), nil)
	out = append(out, encodeFrame(FrameAMQP, s.channel, perfDetach, []any{handle, true, err.value()}, nil)...)
	_ = s.c.writeRaw(out)
	s.closing[handle] = true
}

func (s *session) handleAttach(f *frame) *amqpError {
	name := asString(field(f.Fields, 0))
	handle := asUint(field(f.Fields, 1))
	role := asBool(field(f.Fields, 2))
	if _, ok := s.links[handle]; ok {
		return newError(condHandleInUse, "handle %d already in use", handle)
	}
	if handle > handleMax {
		return newError("amqp:connection:framing-error", "link handle %d exceeds handle-max %d", handle, handleMax)
	}
	source, target := field(f.Fields, 5), field(f.Fields, 6)
	l := &link{s: s, handle: handle, name: name, role: role}
	if role {
		if asString(describedField(source, 0)) == mgmtAddress {
			return s.attachMgmt(f, l)
		}
		return s.attachConsumer(f, l)
	}
	if t, ok := target.(described); ok && asString(field(asList(t.Value), 0)) == mgmtAddress {
		return s.attachMgmt(f, l)
	}
	return s.attachPublisher(f, l)
}

// attachPublisher attaches a link on which the client publishes.
func (s *session) attachPublisher(f *frame, l *link) *amqpError {
	c := s.c
	target := field(f.Fields, 6)
	addrVal := describedField(target, 0)
	addr, isStr := addrVal.(string)
	switch {
	case asBool(describedField(target, 4)):
		reply, err := s.dynamicTarget(l, target)
		if err != nil {
			s.refuseAttach(f, err)
			return nil
		}
		target = reply
	case target == nil || addrVal == nil:
		l.anonymous = true
	case isStr && isV2Target(addr):
		dest, ok := parseTargetV2(addr)
		if !ok {
			s.refuseAttach(f, newError(condInvalidField, "%s", attachRefused("bad_address_string", erlBinary(addr, 22))))
			return nil
		}
		if dest.queue != "" {
			if _, ok := c.v.Queue(dest.queue); !ok {
				s.refuseAttach(f, newError(condNotFound, "no queue '%s' in vhost '%s'", dest.queue, c.vhost))
				return nil
			}
		} else {
			if _, ok := c.v.Exchange(dest.exchange); !ok {
				s.refuseAttach(f, newError(condNotFound, "no exchange '%s' in vhost '%s'", dest.exchange, c.vhost))
				return nil
			}
		}
		if err := s.checkAccess(dest.exchange, dest.queue, "write"); err != nil {
			return err
		}
		l.dest = dest
	case isStr && c.srv.PermitV1Addresses:
		dest, err := s.v1Target(addr, f)
		if err != nil {
			s.refuseAttach(f, err)
			return nil
		}
		l.dest = dest
	case isStr:
		s.refuseAttach(f, newError(condInvalidField, "%s", attachRefused("amqp_address_v1_not_permitted", "{utf8,"+erlBinary(addr, 20)+"}")))
		return nil
	default:
		s.refuseAttach(f, newError(condInvalidField, "Attach refused: {bad_address,%v}", addrVal))
		return nil
	}
	l.inCount = asUint(field(f.Fields, 9))
	l.inCredit = maxLinkCredit
	s.links[l.handle] = l
	_ = s.send(perfAttach, []any{
		l.name, l.handle, true, field(f.Fields, 3), uint8(0), field(f.Fields, 5), target,
		nil, nil, nil, uint64(c.srv.maxMessageSize()),
	}, nil)
	s.sendLinkFlow(l, l.inCount, l.inCredit, false)
	return nil
}

// v1Target resolves a RabbitMQ 3 target address.
func (s *session) v1Target(addr string, f *frame) (destination, *amqpError) {
	c := s.c
	ep, ok := parseV1(addr)
	if !ok {
		return destination{}, newError(condInvalidField, "%s", attachRefused("bad_address", "{utf8,"+erlBinary(addr, 20)+"}"))
	}
	switch ep.kind {
	case "exchange", "topic":
		if _, ok := c.v.Exchange(ep.name); !ok {
			return destination{}, newError(condNotFound, "no exchange '%s' in vhost '%s'", ep.name, c.vhost)
		}
		if err := s.checkAccess(ep.name, "", "write"); err != nil {
			return destination{}, err
		}
		return destination{exchange: ep.name, key: ep.key, subjectKey: !ep.hasKey}, nil
	case "amqqueue", "queue":
		if ep.name == "" {
			return destination{subjectKey: true}, nil
		}
		if _, ok := c.v.Queue(ep.name); !ok {
			if ep.kind == "amqqueue" {
				return destination{}, newError(condNotFound, "no queue '%s' in vhost '%s'", ep.name, c.vhost)
			}
			if err := s.declareV1Queue(ep.name, field(f.Fields, 6)); err != nil {
				return destination{}, err
			}
		}
		if err := s.checkAccess("", ep.name, "write"); err != nil {
			return destination{}, err
		}
		return destination{key: ep.name, queue: ep.name}, nil
	}
	return destination{}, newError(condInvalidField, "bad address %q", addr)
}

// declareV1Queue declares the queue of a /queue/:q address, durable when
// the terminus is.
func (s *session) declareV1Queue(name string, terminus any) *amqpError {
	if !s.c.srv.Broker.Auth().Can(s.c.user, s.c.vhost, "queue", name, "configure") {
		return s.accessRefused("configure", "queue", name)
	}
	durable := asUint(describedField(terminus, 1)) != 0
	if _, err := s.c.v.DeclareQueue(name, false, durable, false, false, nil, ""); err != nil {
		return brokerError(err)
	}
	return nil
}

// checkAccess checks a permission on a queue (queue set) or exchange.
func (s *session) checkAccess(exchange, queue, perm string) *amqpError {
	kind, name := "exchange", exchange
	if queue != "" {
		kind, name = "queue", queue
	}
	if !s.c.srv.Broker.Auth().Can(s.c.user, s.c.vhost, kind, name, perm) {
		return s.accessRefused(perm, kind, name)
	}
	return nil
}

func (s *session) accessRefused(perm, kind, name string) *amqpError {
	return newError(condUnauthorized, "%s access to %s '%s' in vhost '%s' refused for user '%s'",
		perm, kind, name, s.c.vhost, s.c.user)
}

// brokerError converts a broker error.
func brokerError(err *broker.Error) *amqpError {
	cond := condInternalError
	switch err.Code {
	case broker.CodeNotFound:
		cond = condNotFound
	case broker.CodePreconditionFail:
		cond = condPreconditionFail
	case broker.CodeAccessRefused:
		cond = condUnauthorized
	case broker.CodeResourceLocked:
		cond = condResourceLocked
	case broker.CodeNotImplemented:
		cond = condNotImplemented
	case broker.CodeCommandInvalid, broker.CodeSyntaxError:
		cond = condInvalidField
	}
	return &amqpError{cond: cond, desc: err.Text}
}

// attachConsumer attaches a link on which the client receives from a queue.
func (s *session) attachConsumer(f *frame, l *link) *amqpError {
	c := s.c
	source := field(f.Fields, 5)
	addrVal := describedField(source, 0)
	addr, isStr := addrVal.(string)
	var queueName string
	replySource := source
	dynamic := asBool(describedField(source, 4))
	switch {
	case dynamic:
		name, reply, volatile, err := s.dynamicSource(f, l, source)
		if err != nil {
			s.refuseAttach(f, err)
			return nil
		}
		if volatile {
			return s.attachVolatile(f, l, reply)
		}
		queueName, replySource, l.dynamicQueue = name, reply, name
		addr = "/queues/" + quoteURI(name)
	case isStr && strings.HasPrefix(addr, "/queues/"):
		q, err := urldecode(strings.TrimPrefix(addr, "/queues/"))
		if err != nil {
			s.refuseAttach(f, newError(condInvalidField, "Attach refused: {bad_address,{utf8,%s}}", erlBinary(addr, 20)))
			return nil
		}
		if _, ok := c.v.Queue(q); !ok {
			s.refuseAttach(f, newError(condNotFound, "no queue '%s' in vhost '%s'", q, c.vhost))
			return nil
		}
		queueName = q
	case isStr && c.srv.PermitV1Addresses:
		name, temp, err := s.v1Source(addr, source)
		if err != nil {
			s.refuseAttach(f, err)
			return nil
		}
		queueName, l.tempQueue = name, temp
	case isStr:
		s.refuseAttach(f, newError(condInvalidField, "%s", attachRefused("amqp_address_v1_not_permitted", "{utf8,"+erlBinary(addr, 20)+"}")))
		return nil
	case source == nil:
		s.refuseAttach(f, newError(condInvalidField, "Attach refused: source_required"))
		return nil
	default:
		s.refuseAttach(f, newError(condInvalidField, "Attach refused: {bad_address,undefined}"))
		return nil
	}
	if err := s.checkAccess("", queueName, "read"); err != nil {
		return err
	}
	q, ok := c.v.Queue(queueName)
	if !ok {
		s.refuseAttach(f, newError(condNotFound, "no queue '%s' in vhost '%s'", queueName, c.vhost))
		return nil
	}
	l.queue = q
	l.settled = asUint(field(f.Fields, 3)) == 1
	priority := 0
	if props, ok := field(f.Fields, 13).(map[string]any); ok {
		switch p := props["rabbitmq:priority"].(type) {
		case int32:
			priority = int(p)
		case int64:
			priority = int(p)
		}
	}
	l.consumer = &broker.Consumer{
		Tag: fmt.Sprintf("ctag-%d-%d-%d", c.connID, s.channel, l.handle), Queue: q,
		NoAck: l.settled, Priority: priority, Sink: l,
	}
	fs, hasFilter := orderedFilterSet(f)
	if !dynamic {
		replySource = replyTerminus(source, q.IsStream(), fs.effective, hasFilter)
	}
	if q.IsStream() {
		args := streamFilterArgs(describedField(source, 7))
		spec, err := q.ParseStreamConsumerArgs(args)
		if err != nil {
			if _, isStr := args["x-stream-offset"].(string); isStr {
				// RabbitMQ reads an unknown offset string as an interval.
				err = &broker.Error{Code: broker.CodePreconditionFail, Text: fmt.Sprintf(
					"failed consuming from stream queue '%s' in vhost '%s': invalid_max_age", q.Name, c.vhost)}
			}
			s.refuseAttach(f, brokerError(err))
			return nil
		}
		if len(fs.props) > 0 {
			props := fs.props
			spec.Match = func(m *model.Message) bool { return matchesPropFilters(props, m) }
		}
		l.consumer.Stream = spec
	}
	if err := q.AddConsumer(l.consumer); err != nil {
		s.refuseAttach(f, brokerError(err))
		return nil
	}
	s.emitConsumer(true, l)
	s.links[l.handle] = l
	sndSettle := uint8(0)
	if l.settled {
		sndSettle = 1
	}
	_ = s.send(perfAttach, []any{
		l.name, l.handle, false, sndSettle, uint8(0), replySource, field(f.Fields, 6),
		nil, false, uint32(0), field(f.Fields, 10),
	}, nil)
	reg := c.srv.Broker.RegisterSubscription(broker.SubscriptionInfo{
		Protocol: "AMQP 1.0", ConnectionID: c.connID, User: c.user, VHost: c.vhost,
		Queue: queueName, Destination: addr, ConsumerTag: l.consumer.Tag,
	})
	// The queue may have been deleted meanwhile (ConsumerCancelled runs on
	// the queue's goroutine), so the link state is updated under the lock.
	s.mu.Lock()
	detached := l.detached
	if !detached {
		l.registryID = reg
	}
	s.mu.Unlock()
	if detached {
		c.srv.Broker.UnregisterSubscription(reg)
		return nil
	}
	l.consumer.Ready.Store(true)
	return nil
}

// v1Source resolves a RabbitMQ 3 source address to a queue: exchange and
// topic sources consume from a new exclusive queue bound to the exchange.
func (s *session) v1Source(addr string, source any) (name, temp string, err *amqpError) {
	c := s.c
	ep, ok := parseV1(addr)
	if !ok || ep.name == "" {
		return "", "", newError(condInvalidField, "%s", attachRefused("bad_address", "{utf8,"+erlBinary(addr, 20)+"}"))
	}
	switch ep.kind {
	case "amqqueue":
		if _, ok := c.v.Queue(ep.name); !ok {
			return "", "", newError(condNotFound, "no queue '%s' in vhost '%s'", ep.name, c.vhost)
		}
		return ep.name, "", nil
	case "queue":
		if _, ok := c.v.Queue(ep.name); !ok {
			if err := s.declareV1Queue(ep.name, source); err != nil {
				return "", "", err
			}
		}
		return ep.name, "", nil
	}
	if _, ok := c.v.Exchange(ep.name); !ok {
		return "", "", newError(condNotFound, "no exchange '%s' in vhost '%s'", ep.name, c.vhost)
	}
	if err := s.checkAccess(ep.name, "", "read"); err != nil {
		return "", "", err
	}
	q, berr := c.v.DeclareQueue("", false, false, true, true, nil, c.owner())
	if berr != nil {
		return "", "", brokerError(berr)
	}
	if berr := c.v.BindQueue(q.Name, ep.name, ep.key, nil); berr != nil {
		_ = c.v.DeleteQueue(q.Name, false, false)
		return "", "", brokerError(berr)
	}
	return q.Name, q.Name, nil
}

func (s *session) handleDetach(f *frame) *amqpError {
	handle := asUint(field(f.Fields, 0))
	l := s.links[handle]
	if l == nil {
		if s.closing[handle] {
			delete(s.closing, handle)
			return nil
		}
		return newError(condUnattachedHandle, "Unknown link handle: %d", handle)
	}
	delete(s.links, handle)
	s.mu.Lock()
	already := l.serverDetached
	s.mu.Unlock()
	s.releaseLink(l)
	if already {
		return nil
	}
	_ = s.send(perfDetach, []any{handle, true}, nil)
	return nil
}

// detachWith detaches a link with an error.
func (s *session) detachWith(l *link, err *amqpError) {
	delete(s.links, l.handle)
	s.releaseLink(l)
	_ = s.send(perfDetach, []any{l.handle, true, err.value()}, nil)
	s.closing[l.handle] = true
}

// sendLinkFlow sends a link flow frame.
func (s *session) sendLinkFlow(l *link, deliveryCount, credit uint32, drain bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sendLinkFlowLocked(l, deliveryCount, credit, drain)
}

func (s *session) sendLinkFlowLocked(l *link, deliveryCount, credit uint32, drain bool) {
	_ = s.send(perfFlow, []any{
		s.nextIncomingID, s.incomingWindow, s.nextOutgoingID, uint32(0xffffffff),
		l.handle, deliveryCount, credit, nil, drain,
	}, nil)
}

func (s *session) sendSessionFlow() {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.send(perfFlow, []any{
		s.nextIncomingID, s.incomingWindow, s.nextOutgoingID, uint32(0xffffffff),
	}, nil)
}

func (s *session) handleFlow(f *frame) *amqpError {
	nextIncoming := field(f.Fields, 0)
	window := asUint(field(f.Fields, 1))
	s.mu.Lock()
	wasClosed := s.remoteIncomingWindow == 0
	if nextIncoming != nil {
		s.remoteIncomingWindow = asUint(nextIncoming) + window - s.nextOutgoingID
	} else {
		s.remoteIncomingWindow = window - s.nextOutgoingID
	}
	reopened := wasClosed && s.remoteIncomingWindow > 0
	s.mu.Unlock()
	if reopened {
		for _, l := range s.links {
			if l.queue != nil {
				l.queue.Notify()
			}
		}
	}
	hv := field(f.Fields, 4)
	if hv == nil {
		if asBool(field(f.Fields, 9)) {
			s.sendSessionFlow()
		}
		return nil
	}
	l := s.links[asUint(hv)]
	if l == nil {
		return newError(condUnattachedHandle, "Unknown link handle: %d", asUint(hv))
	}
	echo := asBool(field(f.Fields, 9))
	if !l.role {
		// A link the client publishes on.
		if echo {
			if l.mgmt != nil {
				s.sendLinkFlow(l, l.mgmt.inCount, l.mgmt.inCredit, false)
			} else {
				s.sendLinkFlow(l, l.inCount, l.inCredit, false)
			}
		}
		return nil
	}
	// A link we send on: the client grants credit.
	dcRcv := l.deliveryCountSnd()
	if v := field(f.Fields, 5); v != nil {
		dcRcv = asUint(v)
	}
	creditRcv := asUint(field(f.Fields, 6))
	drain := asBool(field(f.Fields, 8))
	if l.mgmt != nil {
		return s.mgmtFlow(l, dcRcv, creditRcv, drain, echo)
	}
	s.mu.Lock()
	l.credit = dcRcv + creditRcv - l.deliveryCount
	if int32(l.credit) < 0 {
		l.credit = 0
	}
	l.drain = drain
	s.mu.Unlock()
	if l.queue != nil {
		l.queue.Notify()
		if drain {
			l.maybeDrained()
		}
	} else if l.replyPrefix != "" && drain {
		// A volatile source buffers nothing: a drain ends at once.
		s.mu.Lock()
		l.deliveryCount += l.credit
		l.credit = 0
		l.drain = false
		s.sendLinkFlowLocked(l, l.deliveryCount, 0, true)
		s.mu.Unlock()
	}
	if echo {
		s.mu.Lock()
		s.sendLinkFlowLocked(l, l.deliveryCount, l.credit, l.drain)
		s.mu.Unlock()
	}
	return nil
}

func (l *link) deliveryCountSnd() uint32 {
	l.s.mu.Lock()
	defer l.s.mu.Unlock()
	if l.mgmt != nil {
		return l.mgmt.outCount
	}
	return l.deliveryCount
}

// maybeDrained ends a drain once the queue has nothing ready: the
// remaining credit is consumed and reported.
func (l *link) maybeDrained() {
	ready, _ := l.queue.Depth()
	if ready > 0 {
		return
	}
	s := l.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if !l.drain || l.detached || s.ended {
		return
	}
	l.deliveryCount += l.credit
	l.credit = 0
	l.drain = false
	s.sendLinkFlowLocked(l, l.deliveryCount, 0, true)
}

// CanDeliver implements broker.DeliverySink.
func (l *link) CanDeliver(*broker.Consumer) bool {
	if l.s.c.closed.Load() {
		return false
	}
	l.s.mu.Lock()
	defer l.s.mu.Unlock()
	return l.credit > 0 && !l.detached && !l.s.ended && l.s.remoteIncomingWindow > 0
}

// Deliver implements broker.DeliverySink.
func (l *link) Deliver(consumer *broker.Consumer, e model.Entry) error {
	s := l.s
	payload := encodeDelivery(e)
	s.mu.Lock()
	if l.credit == 0 || l.detached || s.ended || s.remoteIncomingWindow == 0 {
		s.mu.Unlock()
		return errors.New("amqp10: no link credit")
	}
	id := s.nextDeliveryID
	var tag [4]byte
	binary.BigEndian.PutUint32(tag[:], id)
	if err := s.transferLocked(l.handle, id, tag[:], l.settled, payload); err != nil {
		s.mu.Unlock()
		return err
	}
	s.nextDeliveryID++
	l.credit--
	l.deliveryCount++
	if !l.settled {
		s.unsettled[id] = &outDelivery{l: l, id: e.ID}
	}
	drain := l.drain && l.credit > 0
	s.mu.Unlock()
	if s.c.v.Tracing() {
		s.c.v.TraceDeliver(s.traceSource(), consumer.Queue.Name, e.Message, e.Redelivered)
	}
	s.c.srv.Broker.Stats().Delivered.Add(1)
	if drain {
		l.maybeDrained()
	}
	return nil
}

// transferLocked sends a message in transfer frames no larger than the
// client's max frame size.
func (s *session) transferLocked(handle, id uint32, tag []byte, settled bool, payload []byte) error {
	c := s.c
	first := []any{handle, id, tag, uint32(0), settled, false}
	head := &encoder{}
	head.value(described{Desc: uint64(perfTransfer), Value: first})
	room := int(c.peerMaxFrame) - 8 - len(head.b) - 1
	if len(payload) <= room {
		if err := c.writeRaw(encodeFrame(FrameAMQP, s.channel, perfTransfer, first, payload)); err != nil {
			return err
		}
		s.nextOutgoingID++
		s.remoteIncomingWindow--
		return nil
	}
	var out []byte
	frames := uint32(0)
	for off := 0; off < len(payload); {
		fields := []any{handle, id, tag, uint32(0), settled, true}
		if frames > 0 {
			fields = []any{handle, nil, nil, nil, settled, true}
		}
		end := off + room
		if end >= len(payload) {
			end = len(payload)
			fields[5] = false
		}
		out = append(out, encodeFrame(FrameAMQP, s.channel, perfTransfer, trimList(fields), payload[off:end])...)
		frames++
		off = end
	}
	if err := c.writeRaw(out); err != nil {
		return err
	}
	s.nextOutgoingID += frames
	if s.remoteIncomingWindow > frames {
		s.remoteIncomingWindow -= frames
	} else {
		s.remoteIncomingWindow = 0
	}
	return nil
}

// ConsumerCancelled implements the queue callback for a deleted queue: the
// link is detached with resource-deleted, as in RabbitMQ.
func (l *link) ConsumerCancelled(consumer *broker.Consumer, tag string) {
	s := l.s
	s.mu.Lock()
	if l.detached || s.ended {
		s.mu.Unlock()
		return
	}
	l.detached = true
	l.serverDetached = true
	reg := l.registryID
	l.registryID = ""
	for id, d := range s.unsettled {
		if d.l == l {
			delete(s.unsettled, id)
		}
	}
	err := newError(condResourceDeleted, "deleted queue '%s' in vhost '%s'", l.queue.Name, s.c.vhost)
	_ = s.send(perfDetach, []any{l.handle, true, err.value()}, nil)
	s.mu.Unlock()
	if reg != "" {
		s.c.srv.Broker.UnregisterSubscription(reg)
	}
}

func (s *session) handleDisposition(f *frame) *amqpError {
	if !asBool(field(f.Fields, 0)) {
		// Dispositions from a sender settle our dispositions: nothing to do.
		return nil
	}
	first := asUint(field(f.Fields, 1))
	last := first
	if v := field(f.Fields, 2); v != nil {
		last = asUint(v)
	}
	state := field(f.Fields, 4)
	s.mu.Lock()
	var done []*outDelivery
	if last-first < uint32(len(s.unsettled))+1 {
		for id := first; ; id++ {
			if d, ok := s.unsettled[id]; ok {
				done = append(done, d)
				delete(s.unsettled, id)
			}
			if id == last {
				break
			}
		}
	} else {
		for id, d := range s.unsettled {
			if id-first <= last-first {
				done = append(done, d)
				delete(s.unsettled, id)
			}
		}
	}
	s.mu.Unlock()
	code := uint64(descAccepted)
	var failed, undeliverable bool
	if d, ok := state.(described); ok {
		code = asUlong(d.Desc)
		if code == descModified {
			fields := asList(d.Value)
			failed = asBool(field(fields, 0))
			undeliverable = asBool(field(fields, 1))
		}
	}
	for _, d := range done {
		q, consumer := d.l.queue, d.l.consumer
		switch code {
		case descAccepted:
			q.Ack(consumer, d.id)
		case descRejected:
			q.Reject(consumer, d.id, false)
		case descReleased:
			q.Release(consumer, d.id)
		case descModified:
			switch {
			case undeliverable:
				q.Reject(consumer, d.id, false)
			case failed:
				q.Requeue(consumer, d.id)
			default:
				q.Release(consumer, d.id)
			}
		default:
			q.Ack(consumer, d.id)
		}
	}
	return nil
}

// sendDisposition settles publishes first..last.
func (s *session) sendDisposition(first, last uint32, state any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	fields := []any{true, first, nil, true, stateValue(state)}
	if last != first {
		fields[2] = last
	}
	_ = s.send(perfDisposition, fields, nil)
}

func (s *session) handleTransfer(f *frame) *amqpError {
	s.nextIncomingID++
	if s.incomingWindow > 0 {
		s.incomingWindow--
	}
	if s.incomingWindow < maxIncomingWindow/2 {
		s.incomingWindow = maxIncomingWindow
		s.sendSessionFlow()
	}
	handle := asUint(field(f.Fields, 0))
	l := s.links[handle]
	if l == nil {
		return newError(condUnattachedHandle, "Unknown link handle: %d", handle)
	}
	if l.role {
		return newError("amqp:connection:framing-error", "transfer on a link the server sends on")
	}
	if l.mgmt != nil {
		return s.mgmtTransfer(l, f)
	}
	more := asBool(field(f.Fields, 5))
	if asBool(field(f.Fields, 9)) { // aborted
		l.assembly, l.assembling = nil, false
		return nil
	}
	if !l.assembling {
		if l.inCredit == 0 {
			return newError(condTransferLimit, "insufficient credit (0) for delivery on link %q", l.name)
		}
		l.assembling = true
		l.asmID = asUint(field(f.Fields, 1))
		l.asmSettled = asBool(field(f.Fields, 4))
		l.assembly = l.assembly[:0]
	} else if v := field(f.Fields, 4); v != nil {
		l.asmSettled = asBool(v)
	}
	if len(l.assembly)+len(f.Payload) > s.c.srv.maxMessageSize() {
		return newError(condMessageSizeExceed, "message size exceeds the limit of %d bytes", s.c.srv.maxMessageSize())
	}
	l.assembly = append(l.assembly, f.Payload...)
	if more {
		return nil
	}
	payload := append([]byte(nil), l.assembly...)
	l.assembling = false
	l.assembly = l.assembly[:0]
	l.inCredit--
	l.inCount++
	id, settled := l.asmID, l.asmSettled

	if err := s.publish(l, id, settled, payload); err != nil {
		return err
	}
	if l.inCredit < maxLinkCredit/2 {
		l.inCredit = maxLinkCredit
		s.sendLinkFlow(l, l.inCount, l.inCredit, false)
	}
	return nil
}

// publish routes a message published on l.
func (s *session) publish(l *link, id uint32, settled bool, payload []byte) *amqpError {
	c := s.c
	msg, addr, perr := parseMessage(payload)
	if perr != nil {
		return newError(condDecodeError, "malformed message: %v", perr)
	}
	dest := l.dest
	var failure *amqpError
	if l.anonymous {
		switch {
		case !addr.hasTo:
			failure = newError(condPreconditionFail, "anonymous terminus requires 'to' address to be set")
		default:
			d, ok := parseTargetV2(addr.to)
			if !ok {
				failure = newError(condPreconditionFail, "bad 'to' address string: %s", addr.to)
			} else {
				dest = d
				if dest.queue == "" {
					if _, ok := c.v.Exchange(dest.exchange); !ok {
						failure = newError(condNotFound, "no exchange '%s' in vhost '%s'", dest.exchange, c.vhost)
					}
				}
				if failure == nil {
					if err := s.checkAccess(dest.exchange, dest.queue, "write"); err != nil {
						return err
					}
				}
			}
		}
	} else if dest.queue == "" {
		if _, ok := c.v.Exchange(dest.exchange); !ok {
			// The exchange was deleted after the attach.
			err := newError(condNotFound, "no exchange '%s' in vhost '%s'", dest.exchange, c.vhost)
			s.detachWith(l, err)
			return nil
		}
	}
	if failure != nil {
		if settled {
			s.detachWith(l, failure)
			return nil
		}
		s.sendDisposition(id, id, failure)
		return nil
	}
	key := dest.key
	if dest.subjectKey {
		key = addr.subject
	}
	msg.Exchange, msg.RoutingKey = dest.exchange, key
	if settled {
		res, err := c.v.PublishAsync(dest.exchange, key, msg, nil)
		if err == nil {
			s.tracePublish(dest.exchange, key, msg, res)
		}
		return nil
	}
	p := &pubOutcome{s: s, id: id}
	res, err := c.v.PublishAsync(dest.exchange, key, msg, p.step)
	if err == nil {
		s.tracePublish(dest.exchange, key, msg, res)
	}
	switch {
	case err != nil:
		s.sendDisposition(id, id, brokerError(err))
		return nil
	case res.Rejected > 0:
		p.state = newError(condResourceLimit, "queue '%s' exceeded maximum length", res.RejectedQueue)
	case res.Routed == 0:
		p.state = nil // released
	default:
		p.state = acceptedState{}
	}
	p.step()
	c.flushPending()
	return nil
}

// traceSource identifies the session in firehose trace messages.
func (s *session) traceSource() broker.TraceSource {
	return broker.TraceSource{Connection: s.c.nc.RemoteAddr().String() + " -> " + s.c.nc.LocalAddr().String(),
		User: s.c.user, Channel: int(s.channel)}
}

func (s *session) tracePublish(exchange, key string, msg *model.Message, res broker.PublishResult) {
	if s.c.v.Tracing() {
		s.c.v.TracePublish(s.traceSource(), exchange, key, msg, res.Queues)
	}
}

func (s *Server) maxMessageSize() int { return 128 << 20 }

// streamFilterArgs converts the stream filters of a source filter set to the
// AMQP 0-9-1 consumer arguments, as RabbitMQ does; a filter of another type
// is ignored.
func streamFilterArgs(v any) model.Table {
	args := model.Table{}
	filters, _ := v.(map[string]any)
	for _, f := range filters {
		d, ok := f.(described)
		if !ok {
			continue
		}
		desc, _ := d.Desc.(symbol)
		switch desc {
		case "rabbitmq:stream-offset-spec":
			switch x := d.Value.(type) {
			case timestamp:
				args["x-stream-offset"] = time.Unix(int64(x)/1000, 0) // 0-9-1 uses seconds
			case string:
				args["x-stream-offset"] = x
			case symbol:
				args["x-stream-offset"] = string(x)
			default:
				if n, ok := nonNegative(x); ok {
					args["x-stream-offset"] = n
				}
			}
		case "rabbitmq:stream-filter":
			switch x := d.Value.(type) {
			case string:
				args["x-stream-filter"] = x
			case []any:
				var vals []any
				for _, e := range x {
					if s, ok := e.(string); ok {
						vals = append(vals, s)
					}
				}
				args["x-stream-filter"] = vals
			}
		case "rabbitmq:stream-match-unfiltered":
			if b, ok := d.Value.(bool); ok {
				args["x-stream-match-unfiltered"] = b
			}
		}
	}
	return args
}

func nonNegative(v any) (int64, bool) {
	switch x := v.(type) {
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		return int64(x), x <= 1<<63-1
	case int8:
		return int64(x), x >= 0
	case int16:
		return int64(x), x >= 0
	case int32:
		return int64(x), x >= 0
	case int64:
		return x, x >= 0
	}
	return 0, false
}

// attachVolatile attaches a link on a volatile source: it has no queue, the
// messages sent to its direct reply-to address reach it while it has credit.
func (s *session) attachVolatile(f *frame, l *link, source any) *amqpError {
	l.settled = true
	s.links[l.handle] = l
	_ = s.send(perfAttach, []any{
		l.name, l.handle, false, uint8(1), uint8(0), source, field(f.Fields, 6),
		nil, false, uint32(0), field(f.Fields, 10),
	}, nil)
	return nil
}
