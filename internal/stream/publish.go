package stream

import (
	"sort"

	"github.com/rroblf01/bunnymq/internal/model"
)

func (c *conn) declarePublisher(corr uint32, r *reader) {
	id, ref, name := r.u8(), r.str(), r.str()
	if r.bad {
		return
	}
	c.mu.Lock()
	_, exists := c.publishers[id]
	for _, p := range c.publishers {
		if ref != "" && p.ref == ref && p.stream == name {
			exists = true
		}
	}
	c.mu.Unlock()
	if exists {
		c.respond(cmdDeclarePublisher, corr, codePreconditionFailed)
		return
	}
	q, ok := c.stream(name)
	if !ok {
		c.respond(cmdDeclarePublisher, corr, codeStreamDoesNotExist)
		return
	}
	if !c.allowed("queue", name, "write") {
		c.respond(cmdDeclarePublisher, corr, codeAccessRefused)
		return
	}
	c.mu.Lock()
	c.publishers[id] = &publisher{id: id, ref: ref, stream: name, q: q}
	c.mu.Unlock()
	c.watch(name, q.StreamLog())
	c.respond(cmdDeclarePublisher, corr, codeOK)
}

func (c *conn) deletePublisher(corr uint32, r *reader) {
	id := r.u8()
	c.mu.Lock()
	_, ok := c.publishers[id]
	delete(c.publishers, id)
	c.mu.Unlock()
	if !ok {
		c.respond(cmdDeletePublisher, corr, codePublisherDoesNotExist)
		return
	}
	c.respond(cmdDeletePublisher, corr, codeOK)
}

func (c *conn) queryPublisherSequence(corr uint32, r *reader) {
	ref, name := r.str(), r.str()
	w := reply(cmdQueryPublisherSequence, corr)
	q, ok := c.stream(name)
	switch {
	case !ok:
		w.u16(codeStreamDoesNotExist)
		w.u64(0)
	case !c.allowed("queue", name, "read"):
		w.u16(codeAccessRefused)
		w.u64(0)
	default:
		w.u16(codeOK)
		w.u64(q.StreamLog().WriterSequence(ref))
	}
	c.send(w.bytesOut())
}

type publishError struct {
	seq  uint64
	code uint16
}

// publish appends the messages of a Publish frame (version 2 adds a filter
// value to every message). Messages are stored as published: AMQP 1.0
// messages, routed with the stream's name as for the default exchange.
func (c *conn) publish(version uint16, r *reader) {
	id := r.u8()
	n := r.count()
	c.mu.Lock()
	p := c.publishers[id]
	c.mu.Unlock()
	var errs []publishError
	for i := 0; i < n && !r.bad; i++ {
		seq := r.u64()
		var filter string
		if version >= 2 {
			filter = r.str()
		}
		raw := r.bytes()
		if r.bad {
			break
		}
		if p == nil {
			errs = append(errs, publishError{seq, codePublisherDoesNotExist})
			continue
		}
		// Only the raw message is stored: it is parsed when read, by readers
		// that need its fields.
		msg := &model.Message{RoutingKey: p.stream, AMQP10: &model.AMQP10{Raw: raw, Priority: -1, TTL: -1}}
		dup, err := p.q.PublishStream(msg, filter, p.ref, seq, func() { c.confirm(id, seq) },
			func() { c.publishFailed(id, seq) })
		switch {
		case err != nil:
			p.errored.Add(1)
			errs = append(errs, publishError{seq, codeStreamNotAvailable})
		case dup:
			p.published.Add(1)
			c.confirm(id, seq) // RabbitMQ confirms a duplicate without storing it
		default:
			p.published.Add(1)
		}
	}
	if len(errs) > 0 {
		w := newFrame(cmdPublishError, 1)
		w.u8(id)
		w.u32(uint32(len(errs)))
		for _, e := range errs {
			w.u64(e.seq)
			w.u16(e.code)
		}
		c.send(w.bytesOut())
	}
}

// publishFailed tells a publisher that a message it published could not be
// written (a replicated stream that lost its majority).
func (c *conn) publishFailed(id uint8, seq uint64) {
	w := newFrame(cmdPublishError, 1)
	w.u8(id)
	w.u32(1)
	w.u64(seq)
	w.u16(codeStreamNotAvailable)
	c.send(w.bytesOut())
}

// confirm queues a publishing id for the next PublishConfirm.
func (c *conn) confirm(id uint8, seq uint64) {
	c.cmu.Lock()
	c.confirms[id] = append(c.confirms[id], seq)
	c.cmu.Unlock()
	select {
	case c.cwake <- struct{}{}:
	default:
	}
}

// confirmLoop sends the queued confirms, one frame per publisher.
func (c *conn) confirmLoop() {
	for {
		select {
		case <-c.cwake:
		case <-c.done:
			return
		}
		c.cmu.Lock()
		pending := c.confirms
		c.confirms = map[uint8][]uint64{}
		c.cmu.Unlock()
		ids := make([]int, 0, len(pending))
		for id := range pending {
			ids = append(ids, int(id))
		}
		sort.Ints(ids)
		for _, id := range ids {
			seqs := pending[uint8(id)]
			c.mu.Lock()
			if p := c.publishers[uint8(id)]; p != nil {
				p.confirmed.Add(uint64(len(seqs)))
			}
			c.mu.Unlock()
			w := newFrame(cmdPublishConfirm, 1)
			w.u8(uint8(id))
			w.u32(uint32(len(seqs)))
			for _, s := range seqs {
				w.u64(s)
			}
			c.send(w.bytesOut())
		}
	}
}

func (c *conn) storeOffset(r *reader) {
	ref, name, offset := r.str(), r.str(), r.u64()
	if r.bad || ref == "" {
		return
	}
	q, ok := c.stream(name)
	if !ok || !c.allowed("queue", name, "read") {
		return
	}
	_ = q.StoreStreamOffset(ref, offset)
}

func (c *conn) queryOffset(corr uint32, r *reader) {
	ref, name := r.str(), r.str()
	w := reply(cmdQueryOffset, corr)
	q, ok := c.stream(name)
	if !ok {
		w.u16(codeStreamDoesNotExist)
		w.u64(0)
		c.send(w.bytesOut())
		return
	}
	if !c.allowed("queue", name, "read") {
		w.u16(codeAccessRefused)
		w.u64(0)
		c.send(w.bytesOut())
		return
	}
	offset, found := q.StreamLog().QueryOffset(ref)
	if !found {
		w.u16(codeNoOffset)
		w.u64(0)
	} else {
		w.u16(codeOK)
		w.u64(offset)
	}
	c.send(w.bytesOut())
}
