package amqp10

import (
	"strconv"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Events of the event exchange about AMQP 1.0 connections and consumers,
// with RabbitMQ 4.3's headers.

func (c *conn) connName() string {
	return c.nc.RemoteAddr().String() + " -> " + c.nc.LocalAddr().String()
}

func (c *conn) emitAuthentication(ok bool, user string) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	name := "user.authentication.success"
	if !ok {
		name = "user.authentication.failure"
	}
	b.Emit(name, "", broker.NetworkHeaders(c.nc, model.Table{
		"name": user, "connection_name": c.connName(), "protocol": "{1,0}", "auth_mechanism": c.mechanism,
	}))
}

// clientProperties are the client's open properties in AMQP 0-9-1 form.
func (c *conn) clientProperties() []any {
	t := model.Table{}
	for k, v := range c.clientProps {
		switch v.(type) {
		case string, bool, int8, int16, int32, int64, uint8, uint16, uint32, float32, float64:
			t[k] = v
		}
	}
	return broker.ErlangTable(t)
}

func (c *conn) emitConnectionCreated() {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	b.Emit("connection.created", "", broker.TLSHeaders(broker.NetworkHeaders(c.nc, model.Table{
		"name": c.connName(), "pid": c.pid, "node": b.NodeName(), "type": "network", "protocol": "{1,0}",
		"user": c.user, "vhost": c.vhost, "auth_mechanism": c.mechanism, "container_id": c.container,
		"client_properties": c.clientProperties(), "channel_max": int32(c.channelMaxEff),
		"frame_max": int64(c.clientMaxFrame), "timeout": int32(c.srv.heartbeat()),
		"connected_at": c.connectedAt.UnixMilli(),
	})))
}

func (c *conn) emitConnectionClosed() {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	b.Emit("connection.closed", "", model.Table{
		"name": c.connName(), "pid": c.pid, "node": b.NodeName(), "client_properties": c.clientProperties(),
	})
}

// emitConsumer publishes consumer.created or consumer.deleted for an
// outgoing link; RabbitMQ tags it with the link's handle.
func (s *session) emitConsumer(created bool, l *link) {
	b := s.c.srv.Broker
	if !b.EventsEnabled() || l.consumer == nil || l.queue == nil {
		return
	}
	ev := broker.ConsumerEvent{Tag: strconv.FormatUint(uint64(l.handle), 10), Queue: l.queue.Name,
		VHost: s.c.vhost, Channel: s.pid, AckRequired: !l.settled}
	if created {
		b.EmitConsumerCreated(s.c.user, ev)
		return
	}
	b.EmitConsumerDeleted(s.c.user, ev)
}
