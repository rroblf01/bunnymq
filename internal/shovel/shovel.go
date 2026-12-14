package shovel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/amqpclient"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Component is the runtime parameter component of shovels.
const Component = "shovel"

// Manager runs the dynamic shovels of a broker.
type Manager struct {
	Broker *broker.Broker
	// AMQP serves the direct connections of "amqp://" URIs.
	AMQP *amqp.Server
	Log  *slog.Logger

	mu      sync.Mutex
	workers map[key]*worker
}

type key struct{ vhost, name string }

// Register installs the shovel parameter component.
func (m *Manager) Register() {
	m.Broker.RegisterParameterComponent(Component, m)
	m.Broker.OnSingletonsMoved(m.Rebalance)
}

// Notify implements broker.ParameterHandler: it (re)starts the shovel.
func (m *Manager) Notify(v *broker.VHost, name string, value json.RawMessage, user string) {
	d, err := parseDefinition(value)
	if err != nil {
		return
	}
	if !m.Broker.RunsSingletons() {
		// Another node of the cluster runs the shovels.
		return
	}
	k := key{v.Name, name}
	m.mu.Lock()
	if m.workers == nil {
		m.workers = map[key]*worker{}
	}
	old := m.workers[k]
	w := newWorker(m, k, d)
	m.workers[k] = w
	m.mu.Unlock()
	if old != nil {
		old.stop()
	}
	go w.run()
}

// Rebalance starts the shovels when this node runs them and stops them
// when another does, as the cluster's members come and go.
func (m *Manager) Rebalance() {
	if !m.Broker.RunsSingletons() {
		m.mu.Lock()
		workers := m.workers
		m.workers = map[key]*worker{}
		m.mu.Unlock()
		for _, w := range workers {
			w.stop()
		}
		return
	}
	for _, v := range m.Broker.VHosts() {
		for _, p := range v.Parameters(Component) {
			m.mu.Lock()
			_, running := m.workers[key{v.Name, p.Name}]
			m.mu.Unlock()
			if !running {
				m.Notify(v, p.Name, p.Value, broker.InternalActor)
			}
		}
	}
}

// NotifyClear implements broker.ParameterHandler: it stops the shovel.
func (m *Manager) NotifyClear(v *broker.VHost, name string, user string) {
	k := key{v.Name, name}
	m.mu.Lock()
	w := m.workers[k]
	delete(m.workers, k)
	m.mu.Unlock()
	if w != nil {
		w.stop()
	}
}

// Restart restarts a shovel; it reports whether the shovel exists.
func (m *Manager) Restart(vhost, name string) bool {
	v, ok := m.Broker.VHost(vhost)
	if !ok {
		return false
	}
	m.mu.Lock()
	_, running := m.workers[key{vhost, name}]
	m.mu.Unlock()
	value, ok := v.Parameter(Component, name)
	if !ok || !running {
		return false
	}
	m.Notify(v, name, value, broker.InternalActor)
	return true
}

// Exists reports whether a shovel is known (it has a status).
func (m *Manager) Exists(vhost, name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.workers[key{vhost, name}]
	return ok
}

// Status lists the shovels' status as /api/shovels shows it.
func (m *Manager) Status(node string) []map[string]any {
	m.mu.Lock()
	workers := make([]*worker, 0, len(m.workers))
	for _, w := range m.workers {
		workers = append(workers, w)
	}
	m.mu.Unlock()
	slices.SortFunc(workers, func(a, b *worker) int {
		return strings.Compare(a.key.vhost+"\x00"+a.key.name, b.key.vhost+"\x00"+b.key.name)
	})
	out := make([]map[string]any, 0, len(workers))
	for _, w := range workers {
		out = append(out, w.status(node))
	}
	return out
}

// ---- the worker ----------------------------------------------------------------

type worker struct {
	m      *Manager
	key    key
	def    definition
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu        sync.Mutex
	state     string // starting, running, terminated
	reason    string
	at        time.Time
	blocked   bool
	forwarded uint64
	pending   int
	remaining int64 // -1: unlimited
	unacked   int64 // remaining_unacked
	srcURI    string
	destURI   string
}

func newWorker(m *Manager, k key, d definition) *worker {
	ctx, cancel := context.WithCancel(context.Background())
	return &worker{m: m, key: k, def: d, ctx: ctx, cancel: cancel, done: make(chan struct{}),
		state: "starting", at: time.Now()}
}

func (w *worker) stop() {
	w.cancel()
	<-w.done
}

func (w *worker) report(state, reason string) {
	w.mu.Lock()
	w.state, w.reason, w.at = state, reason, time.Now()
	w.mu.Unlock()
}

func (w *worker) status(node string) map[string]any {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string]any{
		"name": w.key.name, "vhost": w.key.vhost, "type": "dynamic", "node": node,
		"timestamp": w.at.Format("2006-01-02 15:04:05"), "state": w.state,
	}
	switch w.state {
	case "terminated":
		out["reason"] = w.reason
	case "running":
		bs := "running"
		if w.blocked {
			bs = "blocked"
		}
		out["state"], out["blocked_status"] = bs, bs
		out["src_protocol"], out["dest_protocol"] = "amqp091", "amqp091"
		out["src_uri"], out["dest_uri"] = w.srcURI, w.destURI
		out["forwarded"], out["pending"] = w.forwarded, w.pending
		out["remaining"], out["remaining_unacked"] = remainingJSON(w.remaining), remainingJSON(w.unacked)
		d := w.def
		if q := d.Str("src-queue", ""); d.Has("src-queue") {
			out["src_queue"] = q
		} else {
			out["src_exchange"] = d.Str("src-exchange", "")
			out["src_exchange_key"] = d.Str("src-exchange-key", "")
		}
		for _, k := range []string{"dest-exchange", "dest-exchange-key", "dest-queue"} {
			if d.Has(k) {
				out[strings.ReplaceAll(k, "-", "_")] = d.Str(k, "")
			}
		}
	}
	return out
}

func remainingJSON(n int64) any {
	if n < 0 {
		return "unlimited"
	}
	return n
}

var errAutodelete = errors.New("autodelete")

// run runs the shovel until it is stopped, reconnecting after
// reconnect-delay (5 seconds by default; 0 does not restart).
func (w *worker) run() {
	defer close(w.done)
	delay := 5 * time.Second
	if v, ok := w.def.Values["reconnect-delay"].(json.Number); ok {
		if f, err := v.Float64(); err == nil {
			delay = time.Duration(f * float64(time.Second))
		}
	}
	for {
		w.report("starting", "")
		err := w.session()
		if w.ctx.Err() != nil {
			return
		}
		if errors.Is(err, errAutodelete) {
			w.m.log().Info(fmt.Sprintf("Shovel '%s' in virtual host '%s' is stopping (it was configured to autodelete and transfer is completed)", w.key.name, w.key.vhost))
			go func() {
				if v, ok := w.m.Broker.VHost(w.key.vhost); ok {
					v.ClearParameter(broker.InternalActor, Component, w.key.name)
				}
			}()
			return
		}
		w.m.log().Warn(fmt.Sprintf("Shovel '%s' in virtual host '%s' is stopping to restart", w.key.name, w.key.vhost), "reason", err)
		w.report("terminated", err.Error())
		if delay <= 0 {
			<-w.ctx.Done()
			return
		}
		select {
		case <-w.ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

type endpoint struct {
	conn *amqpclient.Conn
	ch   *amqpclient.Channel
	uri  string // redacted
}

func (w *worker) uris(k string) []string {
	switch x := w.def.Values[k].(type) {
	case string:
		return []string{x}
	case []any:
		var out []string
		for _, e := range x {
			if s, ok := e.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

// connect connects to one of the URIs, tried in random order.
func (w *worker) connect(uris []string) (*endpoint, error) {
	order := rand.Perm(len(uris))
	var last error = errors.New("no URI")
	for _, i := range order {
		raw := uris[i]
		u, err := amqpclient.ParseURI(raw)
		if err != nil {
			last = err
			continue
		}
		props := model.Table{"connection_name": "Shovel " + w.key.name}
		ctx, cancel := context.WithTimeout(w.ctx, 30*time.Second)
		var c *amqpclient.Conn
		if u.Direct {
			client, server := net.Pipe()
			go w.m.AMQP.ServeDirect(server, "none")
			c, err = amqpclient.Open(ctx, client, amqpclient.Options{VHost: u.VHost, ClientProperties: props})
		} else {
			c, err = amqpclient.Dial(ctx, u, props)
		}
		cancel()
		if err != nil {
			w.m.log().Warn(fmt.Sprintf("Shovel '%s' in vhost '%s' failed to connect (URI: %s): %v", w.key.name, w.key.vhost, amqpclient.Redacted(raw), err))
			last = err
			continue
		}
		ch, err := c.Channel()
		if err != nil {
			c.Close()
			last = err
			continue
		}
		return &endpoint{conn: c, ch: ch, uri: amqpclient.Redacted(raw)}, nil
	}
	return nil, last
}

func (e *endpoint) close() {
	if e != nil {
		e.conn.Close()
	}
}

type confirm struct {
	tag      uint64
	multiple bool
	ack      bool
}

// session runs one connection of the shovel; it returns why it ended.
func (w *worker) session() error {
	d := w.def
	src, err := w.connect(w.uris("src-uri"))
	if err != nil {
		return errors.New("failed to connect to source")
	}
	defer src.close()
	dst, err := w.connect(w.uris("dest-uri"))
	if err != nil {
		return errors.New("failed to connect to destination")
	}
	defer dst.close()

	ackMode := d.Str("ack-mode", "on-confirm")
	confirms := make(chan confirm, 1024)
	blocked := make(chan bool, 8)
	dst.conn.NotifyBlocked(func(b bool) { blocked <- b })
	if err := w.initDest(dst, ackMode, confirms); err != nil {
		return errors.New("failed to set up topology")
	}
	deliveries := make(chan amqpclient.Delivery, 1024)
	cancelled := make(chan struct{}, 1)
	remaining, err := w.initSource(src, ackMode, deliveries, cancelled)
	if err != nil {
		if errors.Is(err, errAutodelete) {
			return err
		}
		return errors.New("failed to set up topology")
	}
	w.mu.Lock()
	w.srcURI, w.destURI = src.uri, dst.uri
	w.remaining, w.unacked = remaining, remaining
	w.forwarded, w.pending, w.blocked = 0, 0, false
	w.mu.Unlock()
	w.report("running", "")
	var expire <-chan time.Time
	if n, ok := isInteger(d.Values["src-delete-after-duration"]); ok && n > 0 {
		expire = time.After(time.Duration(n) * time.Second)
	}

	unacked := map[uint64]uint64{} // destination publish sequence -> source tag
	var pending []amqpclient.Delivery
	isBlocked := false
	forward := func(dl amqpclient.Delivery) error {
		w.mu.Lock()
		if w.unacked == 0 {
			w.mu.Unlock()
			return nil
		}
		w.mu.Unlock()
		exchange, routingKey, props := w.transform(dl, src.uri, dst.uri)
		seq, err := dst.ch.Publish(exchange, routingKey, false, props, dl.Body)
		if err != nil {
			return err
		}
		w.mu.Lock()
		w.forwarded++
		if w.unacked > 0 {
			w.unacked--
		}
		w.mu.Unlock()
		switch ackMode {
		case "on-confirm":
			unacked[seq] = dl.Tag
			return nil
		case "on-publish":
			if err := src.ch.Ack(dl.Tag, false); err != nil {
				return err
			}
		}
		return w.decrRemaining(1)
	}
	for {
		select {
		case <-w.ctx.Done():
			return nil
		case <-expire:
			return errAutodelete
		case <-src.conn.Done():
			return reason(src.conn.Err())
		case <-dst.conn.Done():
			return reason(dst.conn.Err())
		case <-src.ch.Done():
			return reason(src.ch.Err())
		case <-dst.ch.Done():
			return reason(dst.ch.Err())
		case <-cancelled:
			return errors.New("consumer cancelled by the server")
		case b := <-blocked:
			isBlocked = b
			w.mu.Lock()
			w.blocked = b
			w.mu.Unlock()
			for !isBlocked && len(pending) > 0 {
				dl := pending[0]
				pending = pending[1:]
				w.setPending(len(pending))
				if err := forward(dl); err != nil {
					return reasonOr(err)
				}
			}
		case dl := <-deliveries:
			if isBlocked {
				pending = append(pending, dl)
				w.setPending(len(pending))
				continue
			}
			if err := forward(dl); err != nil {
				return reasonOr(err)
			}
		case c := <-confirms:
			var tags []uint64
			if c.multiple {
				var seqs []uint64
				for s := range unacked {
					if s <= c.tag {
						seqs = append(seqs, s)
					}
				}
				slices.Sort(seqs)
				for _, s := range seqs {
					tags = append(tags, unacked[s])
					delete(unacked, s)
				}
			} else if t, ok := unacked[c.tag]; ok {
				tags = []uint64{t}
				delete(unacked, c.tag)
			}
			if len(tags) == 0 {
				continue
			}
			if c.ack {
				if err := src.ch.Ack(tags[len(tags)-1], c.multiple); err != nil {
					return reasonOr(err)
				}
			} else {
				for _, t := range tags {
					_ = src.ch.Reject(t, true)
				}
			}
			if err := w.decrRemaining(int64(len(tags))); err != nil {
				return err
			}
		}
	}
}

func (w *worker) setPending(n int) {
	w.mu.Lock()
	w.pending = n
	w.mu.Unlock()
}

// decrRemaining counts transferred messages; the shovel deletes itself
// once delete-after is reached.
func (w *worker) decrRemaining(n int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.remaining < 0 {
		return nil
	}
	if w.remaining > n {
		w.remaining -= n
		return nil
	}
	w.remaining = 0
	return errAutodelete
}

func reason(err error) error {
	if err == nil {
		return errors.New("connection closed")
	}
	return reasonOr(err)
}

func reasonOr(err error) error {
	var e *amqpclient.Error
	if errors.As(err, &e) && e.Server {
		return errors.New(e.Text)
	}
	return err
}

func (w *worker) initDest(dst *endpoint, ackMode string, confirms chan confirm) error {
	d := w.def
	if q, ok := d.Values["dest-queue"].(string); ok {
		args, _ := d.Values["dest-queue-args"].(map[string]any)
		if err := ensureQueue(dst.conn, q, args, d.Bool("dest-predeclared", false)); err != nil {
			return err
		}
	}
	if ackMode == "on-confirm" {
		return dst.ch.ConfirmSelect(func(tag uint64, multiple, ack bool) {
			confirms <- confirm{tag, multiple, ack}
		})
	}
	return nil
}

// ensureQueue declares a queue unless it exists (or only checks it when it
// is predeclared), on a channel of its own as RabbitMQ does.
func ensureQueue(c *amqpclient.Conn, q string, args map[string]any, predeclared bool) error {
	ch, err := c.Channel()
	if err != nil {
		return err
	}
	_, err = ch.QueueDeclarePassive(q)
	if err == nil {
		return ch.Close()
	}
	var e *amqpclient.Error
	if predeclared || !errors.As(err, &e) || e.Code != 404 {
		return err
	}
	ch2, err := c.Channel()
	if err != nil {
		return err
	}
	if _, err := ch2.QueueDeclare(q, false, true, false, false, tableOf(args)); err != nil {
		return err
	}
	return ch2.Close()
}

func (w *worker) initSource(src *endpoint, ackMode string, deliveries chan amqpclient.Delivery, cancelled chan struct{}) (int64, error) {
	d := w.def
	queue, isQueue := d.Values["src-queue"].(string)
	if isQueue {
		args, _ := d.Values["src-queue-args"].(map[string]any)
		if err := ensureQueue(src.conn, queue, args, d.Bool("src-predeclared", false)); err != nil {
			return 0, err
		}
	} else {
		name, err := src.ch.QueueDeclare("", false, false, true, false, nil)
		if err != nil {
			return 0, err
		}
		if err := src.ch.QueueBind(name, d.Str("src-exchange", ""), d.Str("src-exchange-key", ""), nil); err != nil {
			return 0, err
		}
		queue = name
	}
	noAck := ackMode == "no-ack"
	if !noAck {
		prefetch := int64(1000)
		if v, ok := d.First("src-prefetch-count", "prefetch-count"); ok {
			if n, ok := v.(json.Number); ok {
				if f, err := n.Float64(); err == nil {
					prefetch = int64(f)
				}
			}
		}
		if err := src.ch.Qos(uint16(min(max(prefetch, 0), 65535))); err != nil {
			return 0, err
		}
	}
	remaining := int64(-1)
	if v, ok := d.First("src-delete-after", "delete-after"); ok {
		if s, _ := v.(string); s == "queue-length" {
			n, err := src.ch.QueueDeclarePassive(queue)
			if err != nil {
				return 0, err
			}
			remaining = int64(n)
		} else if n, ok := isInteger(v); ok {
			remaining = n
		}
	}
	if remaining == 0 {
		return 0, errAutodelete
	}
	cargs, _ := d.Values["src-consumer-args"].(map[string]any)
	_, err := src.ch.Consume(queue, d.Str("src-consumer-name", ""), noAck, false, tableOf(cargs),
		func(dl amqpclient.Delivery) {
			select {
			case deliveries <- dl:
			case <-w.ctx.Done():
			}
		},
		func() {
			select {
			case cancelled <- struct{}{}:
			default:
			}
		})
	return remaining, err
}

// transform applies the destination's exchange, routing key and properties.
func (w *worker) transform(dl amqpclient.Delivery, srcURI, destURI string) (string, string, model.Properties) {
	d := w.def
	exchange, routingKey := dl.Exchange, dl.RoutingKey
	if q, ok := d.Values["dest-queue"].(string); ok {
		exchange, routingKey = "", q
	} else {
		if x, ok := d.Values["dest-exchange"].(string); ok {
			exchange = x
		}
		if k, ok := d.Values["dest-exchange-key"].(string); ok {
			routingKey = k
		}
	}
	props := dl.Properties
	if pp, ok := d.First("dest-publish-properties", "publish-properties"); ok {
		if m, ok := pp.(map[string]any); ok {
			setProperties(&props, m)
		}
	}
	if fwd, _ := d.First("dest-add-forward-headers", "add-forward-headers"); fwd == true {
		entry := model.Table{
			"shovelled-by": w.m.Broker.ClusterName(), "shovel-type": "dynamic",
			"shovel-name": w.key.name, "shovel-vhost": w.key.vhost,
			"src-uri": srcURI, "dest-uri": destURI,
		}
		for _, k := range []string{"src-queue", "src-exchange", "src-exchange-key", "dest-exchange", "dest-exchange-key", "dest-queue"} {
			if s, ok := d.Values[k].(string); ok {
				entry[k] = s
			}
		}
		if k := "src-exchange-key"; d.Has("src-exchange") && !d.Has(k) {
			entry[k] = ""
		}
		h := model.Table{}
		for k, v := range props.Headers {
			h[k] = v
		}
		prev, _ := h["x-shovelled"].([]any)
		h["x-shovelled"] = append([]any{entry}, prev...)
		props.Headers = h
	}
	if ts, _ := d.First("dest-add-timestamp-header", "add-timestamp-header"); ts == true {
		h := model.Table{}
		for k, v := range props.Headers {
			h[k] = v
		}
		h["x-shovelled-timestamp"] = time.Now().Unix()
		props.Headers = h
	}
	return exchange, routingKey, props
}

func setProperties(p *model.Properties, m map[string]any) {
	str := func(v any) string { s, _ := v.(string); return s }
	num := func(v any) int64 { n, _ := isInteger(v); return n }
	for k, v := range m {
		switch k {
		case "content_type":
			p.ContentType = str(v)
		case "content_encoding":
			p.ContentEncoding = str(v)
		case "headers":
			if t, ok := v.(map[string]any); ok {
				p.Headers = tableOf(t)
			}
		case "delivery_mode":
			p.DeliveryMode = uint8(num(v))
		case "priority":
			p.Priority = uint8(num(v))
		case "correlation_id":
			p.CorrelationID = str(v)
		case "reply_to":
			p.ReplyTo = str(v)
		case "expiration":
			p.Expiration = str(v)
		case "message_id":
			p.MessageID = str(v)
		case "timestamp":
			p.Timestamp = num(v)
		case "type":
			p.Type = str(v)
		case "user_id":
			p.UserID = str(v)
		case "app_id":
			p.AppID = str(v)
		case "cluster_id":
			p.ClusterID = str(v)
		}
	}
}

// tableOf converts a JSON object to an AMQP table.
func tableOf(m map[string]any) model.Table {
	if m == nil {
		return nil
	}
	b, _ := json.Marshal(m)
	var t map[string]any
	_ = json.Unmarshal(b, &t)
	return model.TableFromJSON(t)
}

func (m *Manager) log() *slog.Logger {
	if m.Log == nil {
		return slog.Default()
	}
	return m.Log
}
