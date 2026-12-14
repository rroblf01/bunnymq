package stream

import (
	"strconv"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Events of the event exchange about stream protocol connections and
// consumers, with RabbitMQ 4.3's headers.

func (c *conn) connName() string {
	return c.nc.RemoteAddr().String() + " -> " + c.nc.LocalAddr().String()
}

func (c *conn) emitAuthentication(ok bool, user, mechanism string) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	name := "user.authentication.success"
	if !ok {
		name = "user.authentication.failure"
	}
	h := broker.NetworkHeaders(c.nc, model.Table{
		"name": user, "connection_name": c.connName(), "connection_type": "network",
		"protocol": "stream", "auth_mechanism": mechanism,
	})
	delete(h, "port") // RabbitMQ leaves the local port out here
	b.Emit(name, "", h)
}

func (c *conn) emitConnectionCreated(mechanism string) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	b.Emit("connection.created", c.user, broker.TLSHeaders(broker.NetworkHeaders(c.nc, model.Table{
		"name": c.connName(), "pid": c.pid, "node": b.NodeName(), "protocol": "stream",
		"user": c.user, "vhost": c.v.Name, "auth_mechanism": mechanism,
		"client_properties": broker.ErlangTable(stringTable(c.props)), "channel_max": int32(0),
		"frame_max": int64(c.frameMax), "timeout": int32(c.heartbeat),
		"connected_at": c.connectedAt.UnixMilli(),
	})))
}

func (c *conn) emitConnectionClosed() {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	b.Emit("connection.closed", "", model.Table{
		"name": c.connName(), "pid": c.pid, "node": b.NodeName(),
		"client_properties": broker.ErlangTable(stringTable(c.props)),
	})
}

// emitConsumer publishes consumer.created or consumer.deleted for a
// subscription; RabbitMQ tags it with the subscription id and reports its
// properties as arguments.
func (c *conn) emitConsumer(created bool, s *subscription) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	ev := broker.ConsumerEvent{Tag: "stream.subid-" + strconv.Itoa(int(s.id)), Queue: s.stream, VHost: c.v.Name,
		Channel: c.pid, Args: stringTable(s.props)}
	if created {
		b.EmitConsumerCreated(c.user, ev)
		return
	}
	b.EmitConsumerDeleted(c.user, ev)
}
