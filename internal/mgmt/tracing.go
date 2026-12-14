package mgmt

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/model"
)

// The /api/traces and /api/trace-files endpoints of RabbitMQ's
// rabbitmq_tracing plugin. A trace consumes the vhost's firehose
// (amq.rabbitmq.trace) through an exclusive queue bound with its pattern and
// appends each message to <tracing.dir>/<name>.log, as JSON lines or as
// RabbitMQ's text records. Like RabbitMQ, traces live in memory: they end
// with the broker, their log files stay.

const traceStartError = "Something went wrong trying to start the trace - check the logs."

type tracer struct {
	s      *Server
	vhost  *broker.VHost
	name   string
	spec   map[string]any // the PUT body, without the password
	order  []string       // its keys in order
	format string
	max    int64 // max_payload_bytes, or -1
	q      *broker.Queue
	c      *broker.Consumer

	mu sync.Mutex
	f  *os.File
}

type traceKey struct{ vhost, name string }

type traces struct {
	mu   sync.Mutex
	byID map[traceKey]*tracer
}

func (s *Server) tracingEnabled() bool {
	return s.Config != nil && slices.Contains(s.Config.EnabledPlugins, config.PluginTracing)
}

func (s *Server) traceRoutes(rt *router) {
	const get, put, del = http.MethodGet, http.MethodPut, http.MethodDelete
	// Paths with a node come first: as in RabbitMQ, they shadow a vhost
	// named "node".
	for _, p := range []string{"/node/{node}", ""} {
		rt.handle(get, "traces"+p, accessAdmin, s.tracing(s.handleTraces))
		rt.handle(get, "trace-files"+p, accessAdmin, s.tracing(s.handleTraceFiles))
	}
	for _, prefix := range []string{"node/{node}/", ""} {
		rt.handle(get, "traces/"+prefix+"{vhost}", accessAdmin, s.tracing(s.handleTraces))
		rt.handle(get, "traces/"+prefix+"{vhost}/{name}", accessAdmin, s.tracing(s.handleTraceGet))
		rt.handle(put, "traces/"+prefix+"{vhost}/{name}", accessAdmin, s.tracing(s.handleTracePut))
		rt.handle(del, "traces/"+prefix+"{vhost}/{name}", accessAdmin, s.tracing(s.handleTraceDelete))
		rt.handle(get, "trace-files/"+prefix+"{name}", accessAdmin, s.tracing(s.handleTraceFile))
		rt.handle(del, "trace-files/"+prefix+"{name}", accessAdmin, s.tracing(s.handleTraceFileDelete))
	}
}

// tracing wraps a handler of the plugin: it exists only while the plugin is
// enabled, and a node in the path must be this one.
func (s *Server) tracing(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.tracingEnabled() {
			notFound(w)
			return
		}
		if n := r.PathValue("node"); n != "" && n != s.node() {
			badRequest(w, "Node is not a cluster member")
			return
		}
		h(w, r)
	}
}

func (s *Server) traceDir() string { return s.Config.TracingDir }

// safeTraceName is rabbit_http_util:safe_relative_path: a relative path
// that stays inside the directory.
func safeTraceName(name string) bool {
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, "\\") {
		return false
	}
	for _, part := range strings.Split(name, "/") {
		if part == ".." {
			return false
		}
	}
	return true
}

func (s *Server) handleTraces(w http.ResponseWriter, r *http.Request) {
	s.traces.mu.Lock()
	list := make([]*tracer, 0, len(s.traces.byID))
	for _, t := range s.traces.byID {
		list = append(list, t)
	}
	s.traces.mu.Unlock()
	slices.SortFunc(list, func(a, b *tracer) int {
		return strings.Compare(a.vhost.Name+"\x00"+a.name, b.vhost.Name+"\x00"+b.name)
	})
	out := make([]map[string]any, len(list))
	for i, t := range list {
		out[i] = t.json()
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) lookupTrace(r *http.Request) *tracer {
	s.traces.mu.Lock()
	defer s.traces.mu.Unlock()
	return s.traces.byID[traceKey{r.PathValue("vhost"), r.PathValue("name")}]
}

func (s *Server) handleTraceGet(w http.ResponseWriter, r *http.Request) {
	t := s.lookupTrace(r)
	if t == nil {
		notFoundError(w, "Not Found")
		return
	}
	writeJSON(w, http.StatusOK, t.json())
}

func (s *Server) handleTracePut(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		// RabbitMQ's handler crashes on a missing vhost.
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	name := r.PathValue("name")
	raw, err := readOrderedObject(r)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	var missing []string
	for _, k := range []string{"format", "pattern"} {
		if _, ok := raw.values[k]; !ok {
			missing = append(missing, "{key_missing,"+k+"}")
		}
	}
	if len(missing) > 0 {
		badRequest(w, "["+strings.Join(missing, ",")+"]")
		return
	}
	if !safeTraceName(name) {
		badRequest(w, "invalid trace name")
		return
	}
	max := int64(-1)
	if m, ok := raw.values["max_payload_bytes"]; ok {
		n, isNum := m.(json.Number)
		i, err := n.Int64()
		if !isNum || err != nil {
			badRequest(w, "max_payload_bytes not integer")
			return
		}
		max = i
	}
	format, _ := raw.values["format"].(string)
	if format != "json" && format != "text" {
		badRequest(w, "format not json or text")
		return
	}
	pattern, _ := raw.values["pattern"].(string)
	t := &tracer{s: s, vhost: v, name: name, format: format, max: max, spec: map[string]any{}}
	for _, k := range raw.order {
		if k == "tracer_connection_password" || k == "vhost" || k == "name" {
			continue
		}
		t.spec[k] = raw.values[k]
		t.order = append(t.order, k)
	}
	user, password := s.Config.TracingUsername, s.Config.TracingPassword
	if u, _ := raw.values["tracer_connection_username"].(string); u != "" {
		user = u
		password, _ = raw.values["tracer_connection_password"].(string)
	}
	if err := s.startTrace(t, user, password, pattern); err != nil {
		s.Log.Warn("cannot start trace", "vhost", v.Name, "name", name, "error", err)
		badRequest(w, traceStartError)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) startTrace(t *tracer, user, password, pattern string) error {
	key := traceKey{t.vhost.Name, t.name}
	s.traces.mu.Lock()
	defer s.traces.mu.Unlock()
	if s.traces.byID[key] != nil {
		return errors.New("already running")
	}
	a := s.Broker.Auth()
	if !a.Authenticate(user, password, nil) || !a.HasVHost(user, t.vhost.Name) {
		return fmt.Errorf("user %q cannot connect to the vhost", user)
	}
	file := filepath.Join(s.traceDir(), filepath.FromSlash(t.name)+".log")
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	q, berr := t.vhost.DeclarePluginQueue("", false, true, model.Table{"x-queue-type": "classic"}, "rabbitmq_tracing", "")
	if berr != nil {
		f.Close()
		return berr
	}
	if berr := t.vhost.BindQueue(q.Name, broker.TraceExchange, pattern, nil); berr != nil {
		f.Close()
		_ = t.vhost.DeleteQueue(q.Name, false, false)
		return berr
	}
	t.f, t.q = f, q
	t.c = &broker.Consumer{Tag: "amq.ctag-tracer", Queue: q, NoAck: true, Sink: t}
	if berr := q.AddConsumer(t.c); berr != nil {
		f.Close()
		_ = t.vhost.DeleteQueue(q.Name, false, false)
		return berr
	}
	t.c.Ready.Store(true)
	q.Notify()
	if s.traces.byID == nil {
		s.traces.byID = map[traceKey]*tracer{}
	}
	if !s.vhostTracedLocked(t.vhost.Name) {
		t.vhost.SetTracing(true)
	}
	s.traces.byID[key] = t
	s.Log.Info(fmt.Sprintf("Tracer opened log file %q with format %s", file, t.format))
	return nil
}

func (s *Server) vhostTracedLocked(vhost string) bool {
	for k := range s.traces.byID {
		if k.vhost == vhost {
			return true
		}
	}
	return false
}

func (s *Server) handleTraceDelete(w http.ResponseWriter, r *http.Request) {
	key := traceKey{r.PathValue("vhost"), r.PathValue("name")}
	s.traces.mu.Lock()
	t := s.traces.byID[key]
	if t == nil {
		s.traces.mu.Unlock()
		notFoundError(w, "Not Found")
		return
	}
	delete(s.traces.byID, key)
	if !s.vhostTracedLocked(key.vhost) {
		t.vhost.SetTracing(false)
	}
	s.traces.mu.Unlock()
	t.stop()
	w.WriteHeader(http.StatusNoContent)
}

func (t *tracer) stop() {
	t.q.RemoveConsumer(t.c)
	_ = t.vhost.DeleteQueue(t.q.Name, false, false)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.f != nil {
		t.f.Close()
		t.f = nil
		t.s.Log.Info(fmt.Sprintf("Tracer closed log file %q", filepath.Join(t.s.traceDir(), t.name+".log")))
	}
}

// json is the trace as /api/traces lists it: its queue, then what it was
// created with.
func (t *tracer) json() map[string]any {
	out := map[string]any{"vhost": t.vhost.Name, "name": t.name}
	for _, k := range t.order {
		out[k] = t.spec[k]
	}
	out["queue"] = map[string]any{
		"name": t.q.Name, "vhost": t.vhost.Name, "node": t.s.node(),
		"arguments": nonNilTable(t.q.Args), "durable": false, "auto_delete": false,
		"exclusive": true, "internal": false, "internal_owner": false,
		"state": "running", "type": "classic",
	}
	return out
}

// ---- the log ------------------------------------------------------------------

func (t *tracer) CanDeliver(*broker.Consumer) bool { return true }

func (t *tracer) Deliver(_ *broker.Consumer, e model.Entry) error {
	rec := t.record(e.Message)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.f != nil {
		_, _ = t.f.Write(rec)
	}
	return nil
}

// traceRecord is a JSON log line, its keys in RabbitMQ's order.
type traceRecord struct {
	Node         string         `json:"node"`
	Timestamp    string         `json:"timestamp"`
	Type         string         `json:"type"`
	Exchange     string         `json:"exchange"`
	User         string         `json:"user"`
	Queue        string         `json:"queue"`
	Connection   string         `json:"connection"`
	VHost        string         `json:"vhost"`
	Channel      int64          `json:"channel"`
	RoutingKeys  []string       `json:"routing_keys"`
	Properties   map[string]any `json:"properties"`
	Payload      string         `json:"payload"`
	RoutedQueues any            `json:"routed_queues"`
}

// The order of the properties in RabbitMQ's text records.
var tracePropertyOrder = []string{"cluster_id", "app_id", "user_id", "type", "timestamp",
	"message_id", "expiration", "reply_to", "correlation_id", "priority", "delivery_mode",
	"headers", "content_encoding", "content_type"}

func (t *tracer) record(msg *model.Message) []byte {
	h := msg.Properties.Headers
	str := func(k string) string { s, _ := h[k].(string); return s }
	var keys []string
	if list, ok := h["routing_keys"].([]any); ok {
		for _, k := range list {
			if s, ok := k.(string); ok {
				keys = append(keys, s)
			}
		}
	}
	props, _ := h["properties"].(model.Table)
	payload := msg.Body
	if t.max >= 0 && int64(len(payload)) > t.max {
		payload = payload[:t.max]
	}
	channel, _ := toInt64(h["channel"])
	typ, queue := "published", ""
	var routed []string
	if rest, ok := strings.CutPrefix(msg.RoutingKey, "deliver."); ok {
		typ, queue = "received", rest
	} else if list, ok := h["routed_queues"].([]any); ok {
		routed = []string{}
		for _, q := range list {
			if s, ok := q.(string); ok {
				routed = append(routed, s)
			}
		}
	}
	now := time.Now().Format("2006-01-02T15:04:05.000-07:00")
	if t.format == "json" {
		rec := traceRecord{
			Node: str("node"), Timestamp: now, Type: typ, Exchange: str("exchange_name"),
			User: str("user"), Queue: "none", Connection: str("connection"), VHost: str("vhost"),
			Channel: channel, RoutingKeys: keys, Properties: tableJSON(props),
			Payload: base64.StdEncoding.EncodeToString(payload), RoutedQueues: "none",
		}
		if rec.RoutingKeys == nil {
			rec.RoutingKeys = []string{}
		}
		if queue != "" {
			rec.Queue = queue
		}
		if routed != nil {
			rec.RoutedQueues = routed
		}
		var buf strings.Builder
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(rec)
		return []byte(buf.String())
	}
	var b strings.Builder
	b.WriteString("\n" + strings.Repeat("=", 80) + "\n")
	fmt.Fprintf(&b, "%s: Message %s\n\n", now, typ)
	fmt.Fprintf(&b, "Node:         %s\nConnection:   %s\n", str("node"), str("connection"))
	fmt.Fprintf(&b, "Virtual host: %s\nUser:         %s\n", str("vhost"), str("user"))
	fmt.Fprintf(&b, "Channel:      %d\nExchange:     %s\n", channel, str("exchange_name"))
	b.WriteString("Routing keys: " + pretty(erlBinaries(keys), 14, 0) + "\n")
	if queue != "" {
		b.WriteString("Queue:        " + queue + "\n")
	}
	if routed != nil {
		b.WriteString("Routed queues: " + pretty(erlBinaries(routed), 15, 0) + "\n")
	}
	b.WriteString("Properties:   " + pretty(tableTerm(props, tracePropertyOrder), 14, 0) + "\n")
	b.WriteString("Payload: \n")
	b.Write(payload)
	b.WriteString("\n")
	return []byte(b.String())
}

func erlBinaries(list []string) term {
	out := termList{}
	for _, s := range list {
		out = append(out, termLeaf(broker.ErlangValue(s)))
	}
	return out
}

// An Erlang term to pretty-print as ~tp does.
type (
	term      interface{ flat() string }
	termLeaf  string
	termList  []term
	termTuple []term
)

func (t termLeaf) flat() string  { return string(t) }
func (t termList) flat() string  { return "[" + joinFlat(t) + "]" }
func (t termTuple) flat() string { return "{" + joinFlat(t) + "}" }

func joinFlat(ts []term) string {
	parts := make([]string, len(ts))
	for i, t := range ts {
		parts[i] = t.flat()
	}
	return strings.Join(parts, ",")
}

// tableTerm is an AMQP table as Erlang holds it: [{Key,Type,Value}].
func tableTerm(t model.Table, order []string) termList {
	if order == nil {
		for k := range t {
			order = append(order, k)
		}
		slices.Sort(order)
	}
	out := termList{}
	for _, k := range order {
		if v, ok := t[k]; ok {
			out = append(out, termTuple{termLeaf(broker.ErlangValue(k)), termLeaf(broker.AMQPFieldType(v)), valueTerm(v)})
		}
	}
	return out
}

func valueTerm(v any) term {
	switch x := v.(type) {
	case model.Table:
		return tableTerm(x, nil)
	case []any:
		out := termList{}
		for _, e := range x {
			out = append(out, termTuple{termLeaf(broker.AMQPFieldType(e)), valueTerm(e)})
		}
		return out
	}
	return termLeaf(broker.ErlangValue(v))
}

const erlLineLength = 80

func isAtom(s string) bool { return s != "" && s[0] >= 'a' && s[0] <= 'z' }

// pretty prints a term from column col, with trailing characters to follow
// it on its last line, the way io_lib_pretty does: on one line when it fits,
// else a list puts each element on its own line and a tuple fills its lines.
func pretty(t term, col, trailing int) string {
	flat := t.flat()
	if col+len(flat)+trailing <= erlLineLength {
		return flat
	}
	switch x := t.(type) {
	case termList:
		parts := make([]string, len(x))
		for i, e := range x {
			tr := 1
			if i == len(x)-1 {
				tr += trailing
			}
			parts[i] = pretty(e, col+1, tr)
		}
		return "[" + strings.Join(parts, ",\n"+strings.Repeat(" ", col+1)) + "]"
	case termTuple:
		if tag, ok := x[0].(termLeaf); ok && len(x) > 1 && isAtom(string(tag)) {
			// A tagged tuple keeps its tag: the other elements follow it,
			// one per line.
			c := col + 1 + len(tag) + 1
			parts := make([]string, len(x)-1)
			for i, e := range x[1:] {
				tr := 1
				if i == len(x)-2 {
					tr += trailing
				}
				parts[i] = pretty(e, c, tr)
			}
			return "{" + string(tag) + "," + strings.Join(parts, ",\n"+strings.Repeat(" ", c)) + "}"
		}
		var b strings.Builder
		b.WriteString("{")
		cur := col + 1
		for i, e := range x {
			tr := 1
			if i == len(x)-1 {
				tr += trailing
			}
			if i > 0 && cur+len(e.flat())+tr > erlLineLength {
				b.WriteString("\n" + strings.Repeat(" ", col+1))
				cur = col + 1
			}
			s := pretty(e, cur, tr)
			b.WriteString(s)
			if n := strings.LastIndexByte(s, '\n'); n >= 0 {
				cur = len(s) - n - 1
			} else {
				cur += len(s)
			}
			if i < len(x)-1 {
				b.WriteString(",")
			} else {
				b.WriteString("}")
			}
			cur++
		}
		return b.String()
	}
	return flat
}

// tableJSON renders an AMQP table as the management API does.
func tableJSON(t model.Table) map[string]any {
	out := make(map[string]any, len(t))
	for k, v := range t {
		out[k] = valueJSON(v)
	}
	return out
}

func valueJSON(v any) any {
	switch x := v.(type) {
	case model.Table:
		return tableJSON(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = valueJSON(e)
		}
		return out
	case time.Time:
		return x.Unix()
	case []byte:
		return string(x)
	}
	return v
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	}
	return 0, false
}

// ---- files --------------------------------------------------------------------

func (s *Server) handleTraceFiles(w http.ResponseWriter, r *http.Request) {
	_ = os.MkdirAll(s.traceDir(), 0o755)
	entries, _ := os.ReadDir(s.traceDir())
	out := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var size int64
		if info, err := e.Info(); err == nil {
			size = info.Size()
		}
		out = append(out, map[string]any{"name": e.Name(), "size": size})
	}
	writeJSON(w, http.StatusOK, out)
}

// traceFile is the path of a trace file, or "" (after answering) when the
// name is unsafe or the file missing.
func (s *Server) traceFile(w http.ResponseWriter, r *http.Request) string {
	name := r.PathValue("name")
	if !safeTraceName(name) {
		w.WriteHeader(http.StatusInternalServerError) // as RabbitMQ's handler crashes
		return ""
	}
	file := filepath.Join(s.traceDir(), filepath.FromSlash(path.Clean(name)))
	if info, err := os.Stat(file); err != nil || !info.Mode().IsRegular() {
		notFoundError(w, "Not Found")
		return ""
	}
	return file
}

func (s *Server) handleTraceFile(w http.ResponseWriter, r *http.Request) {
	file := s.traceFile(w, r)
	if file == "" {
		return
	}
	data, err := os.ReadFile(file)
	if err != nil {
		notFoundError(w, "Not Found")
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

func (s *Server) handleTraceFileDelete(w http.ResponseWriter, r *http.Request) {
	file := s.traceFile(w, r)
	if file == "" {
		return
	}
	if err := os.Remove(file); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// orderedObject is a JSON object with its keys in order.
type orderedObject struct {
	order  []string
	values map[string]any
}

// readOrderedObject reads a JSON object body, numbers as json.Number; an
// empty body is an empty object.
func readOrderedObject(r *http.Request) (orderedObject, error) {
	obj := orderedObject{values: map[string]any{}}
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.UseNumber()
	tok, err := dec.Token()
	if errors.Is(err, io.EOF) {
		return obj, nil
	}
	if err != nil || tok != json.Delim('{') {
		return obj, errors.New("body must be a JSON object")
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return obj, err
		}
		k, _ := tok.(string)
		var v any
		if err := dec.Decode(&v); err != nil {
			return obj, err
		}
		if _, dup := obj.values[k]; !dup {
			obj.order = append(obj.order, k)
		}
		obj.values[k] = v
	}
	return obj, nil
}
