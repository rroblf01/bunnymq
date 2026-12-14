package amqp

import (
	"crypto/tls"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Events of the event exchange (rabbitmq_event_exchange) about AMQP 0-9-1
// connections, channels and consumers, with RabbitMQ 4.3's headers.

var pidSeq atomic.Uint64

// newPid names a connection or channel; it is set before any event about it.
func (c *amqpConn) newPid() string { return c.srv.Broker.Pid(pidSeq.Add(1)) }

func (c *amqpConn) connPid() string { return c.pid }

func (c *amqpConn) connName() string {
	return c.nc.RemoteAddr().String() + " -> " + c.nc.LocalAddr().String()
}

// addressHeaders are the network headers of authentication and connection
// events.
func (c *amqpConn) addressHeaders(h model.Table) model.Table {
	host, port := broker.ErlangIP(c.nc.LocalAddr())
	peerHost, peerPort := broker.ErlangIP(c.nc.RemoteAddr())
	h["host"], h["peer_host"], h["peer_port"] = host, peerHost, int32(peerPort)
	if _, ok := h["port"]; ok {
		h["port"] = int32(port)
	}
	_, isTLS := c.nc.(*tls.Conn)
	h["ssl"] = isTLS
	h["protocol"] = "{0,9,1}"
	h["auth_mechanism"] = c.mechanism
	return h
}

func (c *amqpConn) emitAuthentication(ok bool, user string) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	h := c.addressHeaders(model.Table{"name": user, "connection_name": c.connName(), "connection_type": "network"})
	if ok {
		b.Emit("user.authentication.success", "", h)
		return
	}
	h["error"] = broker.ErlangCharList(fmt.Sprintf("user '%s' - invalid credentials", user))
	b.Emit("user.authentication.failure", "", h)
}

func (c *amqpConn) clientProperties() []any {
	return broker.ErlangFields(c.clientPropKeys, c.clientProps)
}

func (c *amqpConn) emitConnectionCreated() {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	h := c.addressHeaders(model.Table{
		"name": c.connName(), "pid": c.connPid(), "node": b.NodeName(), "type": "network",
		"user": c.user, "vhost": c.vhostName, "client_properties": c.clientProperties(),
		"channel_max": int32(c.channelMax), "frame_max": int32(c.frameMax), "timeout": int32(c.heartbeat),
		"connected_at": time.Now().UnixMilli(), "port": int32(0),
		"peer_cert_issuer": "", "peer_cert_subject": "", "peer_cert_serial_number": "", "peer_cert_validity": "",
		"ssl_protocol": "", "ssl_key_exchange": "", "ssl_cipher": "", "ssl_hash": "",
	})
	if name, ok := c.clientProps["connection_name"].(string); ok {
		h["user_provided_name"] = name
	}
	b.Emit("connection.created", c.user, h)
}

func (c *amqpConn) emitConnectionClosed() {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	h := model.Table{"name": c.connName(), "pid": c.connPid(), "node": b.NodeName(), "client_properties": c.clientProperties()}
	if name, ok := c.clientProps["connection_name"].(string); ok {
		h["user_provided_name"] = name
	}
	b.Emit("connection.closed", "", h)
}

func (ch *channel) chanPid() string { return ch.pid }

func (ch *channel) emitCreated() {
	c := ch.conn
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	b.Emit("channel.created", c.user, model.Table{
		"name": fmt.Sprintf("%s (%d)", c.connName(), ch.id), "number": int32(ch.id),
		"pid": ch.chanPid(), "connection": c.connPid(), "user": c.user, "vhost": c.vhostName,
	})
}

func (ch *channel) emitClosed() {
	b := ch.conn.srv.Broker
	if !b.EventsEnabled() || ch.closedEvent.Swap(true) {
		return
	}
	ch.mu.Lock()
	n := len(ch.consumers)
	ch.mu.Unlock()
	b.Emit("channel.closed", ch.conn.user, model.Table{"pid": ch.chanPid(), "consumer_count": int32(n)})
}

func (ch *channel) emitConsumerCreated(c *broker.Consumer, args model.Table) {
	b := ch.conn.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	b.Emit("consumer.created", ch.conn.user, model.Table{
		"consumer_tag": c.Tag, "queue": c.Queue.Name, "vhost": ch.conn.vhostName, "channel": ch.chanPid(),
		"exclusive": c.Exclusive, "ack_required": !c.NoAck, "prefetch_count": int32(c.Prefetch),
		"arguments": broker.ErlangTable(args),
	})
}

func (ch *channel) emitConsumerDeleted(c *broker.Consumer) {
	b := ch.conn.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	b.Emit("consumer.deleted", ch.conn.user, model.Table{
		"consumer_tag": c.Tag, "queue": c.Queue.Name, "vhost": ch.conn.vhostName, "channel": ch.chanPid(),
	})
}
