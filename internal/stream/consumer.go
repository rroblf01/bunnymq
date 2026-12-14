package stream

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp10"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/store"
)

// offsetSpec is where a subscription starts.
type offsetSpec struct {
	kind  uint16
	value uint64
}

// readOffsetSpec reads an offset specification; ok is false for an unknown
// type (RabbitMQ then drops the connection).
func readOffsetSpec(r *reader) (offsetSpec, bool) {
	spec := offsetSpec{kind: r.u16()}
	switch spec.kind {
	case offsetFirst, offsetLast, offsetNext:
	case offsetAbsolute, offsetTimestamp:
		spec.value = r.u64()
	default:
		return spec, false
	}
	return spec, true
}

// subscription is a consumer of a stream. Credit counts chunks.
type subscription struct {
	c      *conn
	id     uint8
	stream string
	q      *broker.Queue
	log    *store.StreamLog
	filter *store.StreamFilter

	// Single active consumer: the group name and super stream.
	sacName     string
	superStream string

	props map[string]string
	// consumed counts the messages delivered and lastOffset is the last one's
	// offset, for the management API.
	consumed, lastOffset atomic.Uint64

	mu      sync.Mutex
	credit  int
	wake    chan struct{}
	stop    chan struct{} // nil while not reading
	done    chan struct{}
	removed bool
}

func (c *conn) subscribe(corr uint32, r *reader) bool {
	id, name := r.u8(), r.str()
	spec, ok := readOffsetSpec(r)
	if !ok {
		c.close()
		return false
	}
	credit := int(r.u16())
	props := r.optStrMap()
	if r.bad {
		return true
	}
	s := &subscription{c: c, id: id, stream: name, credit: credit, props: props, wake: make(chan struct{}, 1)}
	if props["single-active-consumer"] == "true" {
		s.sacName = props["name"]
		s.superStream = props["super-stream"]
		if s.sacName == "" {
			c.respond(cmdSubscribe, corr, codePreconditionFailed)
			return true
		}
	}
	var values []string
	for k, v := range props {
		if strings.HasPrefix(k, "filter.") {
			values = append(values, v)
		}
	}
	if len(values) > 0 {
		s.filter = &store.StreamFilter{Values: values, MatchUnfiltered: props["match-unfiltered"] == "true"}
	}
	c.mu.Lock()
	_, exists := c.subs[id]
	c.mu.Unlock()
	if exists {
		c.respond(cmdSubscribe, corr, codeSubscriptionExists)
		return true
	}
	q, ok := c.stream(name)
	if !ok {
		c.respond(cmdSubscribe, corr, codeStreamDoesNotExist)
		return true
	}
	if !c.allowed("queue", name, "read") {
		c.respond(cmdSubscribe, corr, codeAccessRefused)
		return true
	}
	s.q, s.log = q, q.StreamLog()
	c.mu.Lock()
	c.subs[id] = s
	c.mu.Unlock()
	// Join the group in subscription order; the ConsumerUpdate follows the
	// response.
	var actions []func()
	if s.sacName != "" {
		actions = c.srv.sacJoin(s)
	}
	c.respond(cmdSubscribe, corr, codeOK)
	c.emitConsumer(true, s)
	c.watch(name, s.log)
	if s.sacName != "" {
		run(actions)
	} else {
		s.start(spec)
	}
	return true
}

func (c *conn) unsubscribe(corr uint32, r *reader) {
	id := r.u8()
	c.mu.Lock()
	s, ok := c.subs[id]
	delete(c.subs, id)
	c.mu.Unlock()
	if !ok {
		c.respond(cmdUnsubscribe, corr, codeSubscriptionNotExist)
		return
	}
	c.removeSubscription(s)
	c.respond(cmdUnsubscribe, corr, codeOK)
}

// removeSubscription stops a subscription that left the connection's map.
func (c *conn) removeSubscription(s *subscription) {
	s.mu.Lock()
	s.removed = true
	s.mu.Unlock()
	s.stopReading()
	if s.sacName != "" {
		c.srv.sacLeave(s)
	}
	c.emitConsumer(false, s)
}

func (c *conn) credit(r *reader) {
	id, n := r.u8(), r.u16()
	c.mu.Lock()
	s, ok := c.subs[id]
	c.mu.Unlock()
	if !ok {
		w := newFrame(cmdCredit|response, 1)
		w.u16(codeSubscriptionNotExist)
		w.u8(id)
		c.send(w.bytesOut())
		return
	}
	s.mu.Lock()
	s.credit += int(n)
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// start begins reading from an offset specification.
// startOffset is the offset a reader of spec starts at.
func startOffset(log *store.StreamLog, spec offsetSpec) uint64 {
	switch spec.kind {
	case offsetFirst:
		first, _, _ := log.Bounds()
		return first
	case offsetLast:
		return log.LastChunk()
	case offsetAbsolute:
		first, next, _ := log.Bounds()
		return min(max(spec.value, first), next)
	case offsetTimestamp:
		return log.OffsetAt(time.UnixMilli(int64(spec.value)))
	}
	_, next, _ := log.Bounds()
	return next
}

// resolveOffsetSpec answers ResolveOffsetSpec: the offset a reader of the
// spec starts at, as an absolute offset; an offset inside a chunk resolves
// to the chunk's first offset, as osiris does.
func (c *conn) resolveOffsetSpec(corr uint32, r *reader) bool {
	name := r.str()
	spec, ok := readOffsetSpec(r)
	if !ok {
		c.close() // RabbitMQ fails to parse the frame and drops the connection
		return false
	}
	_ = r.optStrMap() // reader options (chunk_selector, filters)
	if r.bad {
		return true
	}
	code, offset := uint16(codeOK), uint64(0)
	if !c.allowed("queue", name, "read") {
		code = codeAccessRefused
	} else if q, exists := c.stream(name); !exists {
		code = codeStreamDoesNotExist
	} else {
		log := q.StreamLog()
		offset = startOffset(log, spec)
		if spec.kind == offsetAbsolute {
			offset = log.ChunkOf(offset)
		}
	}
	w := reply(cmdResolveOffsetSpec, corr)
	w.u16(code)
	w.u16(offsetAbsolute)
	w.u64(offset)
	c.send(w.bytesOut())
	return true
}

func (s *subscription) start(spec offsetSpec) {
	offset := startOffset(s.log, spec)
	s.mu.Lock()
	if s.removed || s.stop != nil {
		s.mu.Unlock()
		return
	}
	stop, done := make(chan struct{}), make(chan struct{})
	s.stop, s.done = stop, done
	s.mu.Unlock()
	r := s.log.NewReader(offset, s.filter)
	r.RawMessages() // the bytes are sent as they were published
	go s.read(r, stop, done)
}

// stopReading stops the reader, if any, and waits for it.
func (s *subscription) stopReading() {
	s.mu.Lock()
	stop, done := s.stop, s.done
	s.stop, s.done = nil, nil
	s.mu.Unlock()
	if stop != nil {
		close(stop)
		<-done
	}
}

// read delivers chunks while the subscription has credit.
func (s *subscription) read(r *store.StreamReader, stop, done chan struct{}) {
	defer close(done)
	defer r.Close()
	for {
		for {
			s.mu.Lock()
			ok := s.credit > 0
			s.mu.Unlock()
			if ok {
				break
			}
			select {
			case <-s.wake:
			case <-stop:
				return
			}
		}
		chunk, err := r.NextChunk(stop)
		if err != nil {
			if !errors.Is(err, store.ErrStreamClosed) {
				slog.Error("cannot read stream", "stream", s.stream, "error", err)
			}
			return
		}
		if chunk == nil {
			return
		}
		s.mu.Lock()
		s.credit--
		s.mu.Unlock()
		if !s.c.deliver(s, chunk, stop) {
			return
		}
	}
}

// deliverOverhead is the size of a Deliver frame before its messages.
const deliverOverhead = 4 + 2 + 2 + 1 + 8 + 48

// deliver sends a chunk as Deliver frames: the chunk header RabbitMQ sends
// (osiris' format) and the messages, split when they exceed the frame size
// or 65535 entries.
func (c *conn) deliver(s *subscription, chunk *store.StreamChunk, stop chan struct{}) bool {
	c.mu.Lock()
	v2 := c.deliverV2
	c.mu.Unlock()
	var committed uint64
	if v2 {
		_, last, _ := s.log.ChunkStats()
		committed = uint64(last)
	}
	msgs := chunk.Messages
	for len(msgs) > 0 {
		size, n := 0, 0
		for n < len(msgs) && n < 0xffff {
			l := 4 + len(amqp10.EncodeStream(msgs[n].Message))
			if n > 0 && c.frameMax != 0 && uint32(deliverOverhead+size+l) > c.frameMax {
				break
			}
			size += l
			n++
		}
		version := uint16(1)
		if v2 {
			version = 2
		}
		w := &writer{b: getDeliverBuf(deliverOverhead + size)[:8]}
		binary.BigEndian.PutUint16(w.b[4:], cmdDeliver)
		binary.BigEndian.PutUint16(w.b[6:], version)
		w.u8(s.id)
		if v2 {
			w.u64(committed)
		}
		w.u8(0x50) // magic and version
		w.u8(0)    // chunk type: user
		w.u16(uint16(n))
		w.u32(uint32(n))
		w.u64(uint64(chunk.Timestamp))
		w.u64(1) // epoch
		w.u64(msgs[0].Offset)
		crcAt := len(w.b)
		w.u32(0) // data CRC, set below
		w.u32(uint32(size))
		w.u32(0) // trailer
		w.u32(0) // bloom filter size and reserved bytes
		start := len(w.b)
		for _, m := range msgs[:n] {
			b := amqp10.EncodeStream(m.Message)
			w.b = binary.BigEndian.AppendUint32(w.b, uint32(len(b)))
			w.b = append(w.b, b...)
		}
		binary.BigEndian.PutUint32(w.b[crcAt:], crc32.ChecksumIEEE(w.b[start:]))
		select {
		case c.out <- w.bytesOut():
		case <-stop:
			return false
		case <-c.done:
			return false
		}
		s.lastOffset.Store(msgs[n-1].Offset)
		s.consumed.Add(uint64(n))
		msgs = msgs[n:]
	}
	return true
}

// Single active consumer: among the subscriptions of a group (vhost, stream
// and name), one at a time receives messages. On a stream the first one is
// active; on a partition of a super stream the active one is the
// partition's index modulo the group's size, as RabbitMQ spreads
// partitions. A subscription learns it is active from a ConsumerUpdate, and
// starts at the offset its response gives; one that loses its turn is told
// first, and the next becomes active once it responds.

type sacGroup struct {
	partition int
	members   []*subscription
	active    *subscription
	switching bool // waiting for active's response to a deactivation
}

type consumerUpdate struct {
	sub    *subscription
	active bool
}

func sacKey(s *subscription) string {
	return s.c.v.Name + "\x00" + s.stream + "\x00" + s.sacName
}

// sacJoin adds a subscription to its group and returns what to send.
func (srv *Server) sacJoin(s *subscription) []func() {
	partition := 0
	if s.superStream != "" {
		if parts, ok := partitions(s.c.v, s.superStream); ok {
			for i, p := range parts {
				if p == s.stream {
					partition = i
				}
			}
		}
	}
	srv.sacMu.Lock()
	if srv.groups == nil {
		srv.groups = map[string]*sacGroup{}
	}
	key := sacKey(s)
	g := srv.groups[key]
	if g == nil {
		g = &sacGroup{partition: partition}
		srv.groups[key] = g
	}
	g.members = append(g.members, s)
	actions := srv.rebalance(g)
	srv.sacMu.Unlock()
	return actions
}

func (srv *Server) sacLeave(s *subscription) {
	srv.sacMu.Lock()
	key := sacKey(s)
	g := srv.groups[key]
	if g == nil {
		srv.sacMu.Unlock()
		return
	}
	for i, m := range g.members {
		if m == s {
			g.members = append(g.members[:i], g.members[i+1:]...)
			break
		}
	}
	if g.active == s {
		g.active, g.switching = nil, false
	}
	if len(g.members) == 0 {
		delete(srv.groups, key)
	}
	actions := srv.rebalance(g)
	srv.sacMu.Unlock()
	run(actions)
}

// sacDeactivated handles the response to a deactivation.
func (srv *Server) sacDeactivated(s *subscription) {
	srv.sacMu.Lock()
	g := srv.groups[sacKey(s)]
	if g == nil || g.active != s || !g.switching {
		srv.sacMu.Unlock()
		return
	}
	g.active, g.switching = nil, false
	actions := srv.rebalance(g)
	srv.sacMu.Unlock()
	run(actions)
}

// isActive reports whether a subscription is its group's active one.
func (srv *Server) isActive(s *subscription) bool {
	srv.sacMu.Lock()
	defer srv.sacMu.Unlock()
	g := srv.groups[sacKey(s)]
	return g != nil && g.active == s && !g.switching
}

// rebalance returns what to send for the group to have its due active
// subscription (sacMu held).
func (srv *Server) rebalance(g *sacGroup) []func() {
	if g.switching || len(g.members) == 0 {
		return nil
	}
	want := g.members[g.partition%len(g.members)]
	if g.active == want {
		return nil
	}
	if old := g.active; old != nil {
		g.switching = true
		return []func(){func() {
			old.stopReading()
			old.c.requestUpdate(old, false)
		}}
	}
	g.active = want
	return []func(){func() { want.c.requestUpdate(want, true) }}
}

func run(actions []func()) {
	for _, a := range actions {
		a()
	}
}

// requestUpdate sends a ConsumerUpdate.
func (c *conn) requestUpdate(s *subscription, active bool) {
	c.mu.Lock()
	corr := c.corr
	c.corr++
	c.updates[corr] = &consumerUpdate{sub: s, active: active}
	c.mu.Unlock()
	w := newFrame(cmdConsumerUpdate, 1)
	w.u32(corr)
	w.u8(s.id)
	if active {
		w.u8(1)
	} else {
		w.u8(0)
	}
	c.send(w.bytesOut())
}

func (c *conn) consumerUpdateResponse(r *reader) {
	corr := r.u32()
	_ = r.u16() // response code
	spec, ok := readOffsetSpec(r)
	c.mu.Lock()
	u := c.updates[corr]
	delete(c.updates, corr)
	c.mu.Unlock()
	if u == nil {
		return
	}
	if !u.active {
		c.srv.sacDeactivated(u.sub)
		return
	}
	if !ok {
		spec = offsetSpec{kind: offsetNext}
	}
	if c.srv.isActive(u.sub) {
		u.sub.start(spec)
	}
}

// streamClients reports the connection's publishers and subscriptions to the
// management API.
func (c *conn) streamClients() ([]broker.StreamPublisherInfo, []broker.StreamConsumerInfo) {
	c.mu.Lock()
	pubs := make([]*publisher, 0, len(c.publishers))
	for _, p := range c.publishers {
		pubs = append(pubs, p)
	}
	subs := make([]*subscription, 0, len(c.subs))
	for _, s := range c.subs {
		subs = append(subs, s)
	}
	c.mu.Unlock()
	pout := make([]broker.StreamPublisherInfo, 0, len(pubs))
	for _, p := range pubs {
		pout = append(pout, broker.StreamPublisherInfo{ID: p.id, Reference: p.ref, Stream: p.stream,
			Published: p.published.Load(), Confirmed: p.confirmed.Load(), Errored: p.errored.Load()})
	}
	sort.Slice(pout, func(i, j int) bool { return pout[i].ID < pout[j].ID })
	sout := make([]broker.StreamConsumerInfo, 0, len(subs))
	for _, s := range subs {
		s.mu.Lock()
		credits := s.credit
		s.mu.Unlock()
		info := broker.StreamConsumerInfo{ID: s.id, Stream: s.stream, Credits: credits,
			Consumed: s.consumed.Load(), Offset: s.lastOffset.Load(), Active: true,
			SingleActive: s.sacName != "", Properties: s.props}
		if info.SingleActive {
			info.Active = c.srv.isActive(s)
		}
		if s.log != nil {
			if _, next, _ := s.log.Bounds(); info.Consumed > 0 && next > info.Offset+1 {
				info.OffsetLag = next - 1 - info.Offset
			}
		}
		sout = append(sout, info)
	}
	sort.Slice(sout, func(i, j int) bool { return sout[i].ID < sout[j].ID })
	return pout, sout
}
