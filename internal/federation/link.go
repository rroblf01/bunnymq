package federation

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"net"
	"strings"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqpclient"
	"github.com/rroblf01/bunnymq/internal/model"
)

// link runs the federation link of one exchange or queue and one upstream,
// reconnecting after failures as the link supervisor does.
type link struct {
	m           *Manager
	key         linkKey
	up          upstream
	policy      string
	fingerprint string
	// safeURI is the upstream URI in use, without its credentials.
	safeURI string
	// lastArgs are the arguments of the bindings an exchange link federated.
	lastArgs map[bindingKey]model.Table
	// redelivered is the redelivered flag of the delivery being forwarded.
	redelivered bool
	// origin is the exchange and routing key of the delivery being
	// forwarded by a queue link.
	origin [2]string

	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	restartCh chan struct{}
	bindCh    chan struct{}
}

func newLink(m *Manager, k linkKey, d desired) *link {
	ctx, cancel := context.WithCancel(context.Background())
	return &link{m: m, key: k, up: d.up, policy: d.policy, fingerprint: d.fingerprint,
		ctx: ctx, cancel: cancel, done: make(chan struct{}),
		restartCh: make(chan struct{}, 1), bindCh: make(chan struct{}, 1)}
}

func (l *link) stop() {
	l.cancel()
	<-l.done
}

func (l *link) restart() {
	select {
	case l.restartCh <- struct{}{}:
	default:
	}
}

func (l *link) bindingsChanged() {
	select {
	case l.bindCh <- struct{}{}:
	default:
	}
}

// linkError is why a link session ended, as rabbit_federation_status
// records it: a status and, for most, an Erlang-printed error.
type linkError struct {
	status string
	err    string
}

func (e *linkError) Error() string { return e.status + " " + e.err }

var errRestart = errors.New("restart")

func (l *link) run() {
	defer close(l.done)
	for {
		if l.safeURI == "" && len(l.up.URIs) > 0 {
			l.safeURI = amqpclient.Redacted(l.up.URIs[rand.Intn(len(l.up.URIs))])
		}
		l.m.report(l.key, l.up, l.safeURI, "starting", "", "")
		var err error
		if l.key.kind == "exchange" {
			err = l.exchangeSession()
		} else {
			err = l.queueSession()
		}
		if l.ctx.Err() != nil {
			return
		}
		if errors.Is(err, errRestart) {
			continue
		}
		var le *linkError
		if !errors.As(err, &le) {
			le = &linkError{status: "error", err: fmt.Sprintf("%q", err.Error())}
		}
		l.m.report(l.key, l.up, l.safeURI, le.status, "", le.err)
		l.m.log().Warn(fmt.Sprintf("Federation %s '%s' in vhost '%s' did not connect to upstream '%s': %s %s",
			l.key.kind, l.key.name, l.key.vhost, l.up.Name, le.status, le.err))
		delay := time.Duration(l.up.ReconnectDelay * float64(time.Second))
		if delay < 100*time.Millisecond {
			delay = 100 * time.Millisecond
		}
		select {
		case <-l.ctx.Done():
			return
		case <-time.After(delay):
		case <-l.restartCh:
		}
	}
}

// connectionName is the connection_name client property of a link's
// connections (rabbit_federation_link_util:get_connection_name).
func (l *link) connectionName() string {
	if l.policy == "" {
		return "Federation link"
	}
	return "Federation link (upstream: " + l.up.Name + ", policy: " + l.policy + ")"
}

// endpoint is one side of a link: a connection and its channel.
type endpoint struct {
	conn *amqpclient.Conn
	ch   *amqpclient.Channel
	name string // the local connection's name, for the downstream
}

func (e *endpoint) close() {
	if e != nil && e.conn != nil {
		e.conn.Close()
	}
}

// local opens the direct connection to the downstream vhost.
func (l *link) local() (*endpoint, error) {
	client, server := net.Pipe()
	named := make(chan string, 1)
	go l.m.AMQP.ServeDirectNamed(server, "none", func(n string) { named <- n })
	ctx, cancel := context.WithTimeout(l.ctx, 30*time.Second)
	defer cancel()
	c, err := amqpclient.Open(ctx, client, amqpclient.Options{VHost: l.key.vhost,
		ClientProperties: model.Table{"connection_name": l.connectionName()}})
	if err != nil {
		return nil, &linkError{status: "error", err: errText(err)}
	}
	ch, err := c.Channel()
	if err != nil {
		c.Close()
		return nil, &linkError{status: "error", err: errText(err)}
	}
	e := &endpoint{conn: c, ch: ch}
	select {
	case e.name = <-named:
	default:
	}
	return e, nil
}

// remote opens a connection to one of the upstream's URIs, tried in random
// order.
func (l *link) remote() (*endpoint, amqpclient.URI, error) {
	var last error = &linkError{status: "error", err: "no_uris"}
	for _, i := range rand.Perm(len(l.up.URIs)) {
		raw := l.up.URIs[i]
		u, err := amqpclient.ParseURIIn(raw, l.key.vhost)
		if err != nil {
			last = &linkError{status: "invalid_upstream_uri", err: fmt.Sprintf("{%s,<<%q>>}", err.Error(), amqpclient.Redacted(raw))}
			continue
		}
		l.safeURI = amqpclient.Redacted(raw)
		props := model.Table{"connection_name": l.connectionName()}
		ctx, cancel := context.WithTimeout(l.ctx, 30*time.Second)
		var c *amqpclient.Conn
		if u.Direct {
			client, server := net.Pipe()
			go l.m.AMQP.ServeDirect(server, "none")
			c, err = amqpclient.Open(ctx, client, amqpclient.Options{VHost: u.VHost, ClientProperties: props})
		} else {
			c, err = amqpclient.Dial(ctx, u, props)
		}
		cancel()
		if err != nil {
			last = &linkError{status: "error", err: errText(err)}
			continue
		}
		ch, err := c.Channel()
		if err != nil {
			c.Close()
			last = closeError(err)
			continue
		}
		return &endpoint{conn: c, ch: ch}, u, nil
	}
	return nil, amqpclient.URI{}, last
}

// errText renders a connection error as the Erlang client's reason.
func errText(err error) string {
	var ae *amqpclient.Error
	if errors.As(err, &ae) {
		switch ae.Code {
		case 403:
			return fmt.Sprintf("{auth_failure,%q}", ae.Text)
		case 530:
			return "not_allowed"
		}
		return fmt.Sprintf("{server_initiated_close,%d,<<%q>>}", ae.Code, ae.Text)
	}
	s := err.Error()
	switch {
	case strings.Contains(s, "connection refused"):
		return "econnrefused"
	case strings.Contains(s, "no such host"), strings.Contains(s, "server misbehaving"):
		return "unknown_host"
	case strings.Contains(s, "timeout"), strings.Contains(s, "deadline exceeded"):
		return "timeout"
	case strings.Contains(s, "no route to host"):
		return "ehostunreach"
	}
	return fmt.Sprintf("%q", s)
}

// closeError maps an error of a channel operation: a channel or connection
// closed by the server is a {shutdown, ...} status, as RabbitMQ reports it.
func closeError(err error) error {
	var ae *amqpclient.Error
	if errors.As(err, &ae) {
		return &linkError{status: "shutdown", err: fmt.Sprintf("{server_initiated_close,%d,<<%q>>}", ae.Code, ae.Text)}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) || strings.Contains(err.Error(), "closed") {
		return &linkError{status: "socket_closed_unexpectedly"}
	}
	return &linkError{status: "error", err: fmt.Sprintf("%q", err.Error())}
}

// disposable runs fn on a fresh channel of c, closed afterwards, and returns
// the server's error, if any (disposable_channel_call).
func disposable(c *amqpclient.Conn, fn func(ch *amqpclient.Channel) error) error {
	ch, err := c.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	return fn(ch)
}

func errCode(err error) uint16 {
	var ae *amqpclient.Error
	if errors.As(err, &ae) {
		return ae.Code
	}
	return 0
}

// forwarder moves deliveries from the upstream channel to the downstream
// one with the link's acknowledgement mode (rabbit_federation_link_util:forward).
type forwarder struct {
	up      upstream
	src     *amqpclient.Channel
	dst     *amqpclient.Channel
	unacked map[uint64]uint64 // publish seq -> upstream delivery tag
	seqs    []uint64
}

type confirm struct {
	seq      uint64
	multiple bool
	ack      bool
}

func (f *forwarder) forward(d amqpclient.Delivery, exchange, key string, headers func(model.Table) model.Table, ok func(model.Table) bool) error {
	if !ok(d.Properties.Headers) {
		if f.up.AckMode != "no-ack" {
			return f.src.Ack(d.Tag, false)
		}
		return nil
	}
	props := d.Properties
	props.Headers = headers(maps.Clone(d.Properties.Headers))
	if !f.up.TrustUserID {
		props.UserID = ""
	}
	seq, err := f.dst.Publish(exchange, key, false, props, d.Body)
	if err != nil {
		return err
	}
	switch f.up.AckMode {
	case "on-confirm":
		f.unacked[seq] = d.Tag
		f.seqs = append(f.seqs, seq)
	case "on-publish":
		return f.src.Ack(d.Tag, false)
	}
	return nil
}

func (f *forwarder) confirmed(c confirm) error {
	tag, ok := f.unacked[c.seq]
	if !ok {
		return nil
	}
	var err error
	if c.ack {
		err = f.src.Ack(tag, c.multiple)
	} else {
		err = f.src.Nack(tag, c.multiple, true)
	}
	if c.multiple {
		n := 0
		for _, s := range f.seqs {
			if s <= c.seq {
				delete(f.unacked, s)
				n++
			} else {
				break
			}
		}
		f.seqs = f.seqs[n:]
	} else {
		delete(f.unacked, c.seq)
		for i, s := range f.seqs {
			if s == c.seq {
				f.seqs = append(f.seqs[:i], f.seqs[i+1:]...)
				break
			}
		}
	}
	return err
}

// prependHeader puts a table first in an array header, creating it, as
// rabbit_basic:prepend_table_header does.
func prependHeader(h model.Table, key string, t model.Table) model.Table {
	if h == nil {
		h = model.Table{}
	}
	prev, _ := h[key].([]any)
	h[key] = append([]any{t}, prev...)
	return h
}
