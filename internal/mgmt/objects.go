package mgmt

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/model"
)

// ---- vhosts ----

func (s *Server) vhostJSON(v *broker.VHost) map[string]any {
	meta := v.Metadata()
	tags := meta.Tags
	if tags == nil {
		tags = []string{}
	}
	ready, unacked := 0, 0
	var st broker.QueueStats
	for _, q := range v.Queues() {
		a, u := q.Depth()
		ready += a
		unacked += u
		qs := q.Info().Stats
		st.Publish += qs.Publish
		st.Deliver += qs.Deliver
		st.Ack += qs.Ack
		st.Redeliver += qs.Redeliver
	}
	dqt := meta.DefaultQueueType
	if dqt == "" {
		dqt = "classic"
	}
	return map[string]any{
		"name": v.Name, "description": meta.Description, "tags": tags,
		"default_queue_type": dqt, "tracing": v.Tracing(), "protected_from_deletion": false,
		"metadata":      map[string]any{"description": meta.Description, "tags": tags, "default_queue_type": dqt},
		"cluster_state": map[string]any{s.node(): "running"},
		"messages":      ready + unacked, "messages_ready": ready, "messages_unacknowledged": unacked,
		"messages_details":                s.detail("v/"+v.Name+"/messages", uint64(ready+unacked)),
		"messages_ready_details":          s.detail("v/"+v.Name+"/ready", uint64(ready)),
		"messages_unacknowledged_details": s.detail("v/"+v.Name+"/unacked", uint64(unacked)),
		"message_stats": s.stats("v/"+v.Name, map[string]uint64{
			"publish": st.Publish, "deliver_get": st.Deliver, "deliver": st.Deliver,
			"ack": st.Ack, "redeliver": st.Redeliver,
		}),
	}
}

func (s *Server) handleVHosts(w http.ResponseWriter, r *http.Request) {
	vhosts, _ := s.visibleVHosts(r)
	out := make([]map[string]any, 0, len(vhosts))
	for _, v := range vhosts {
		out = append(out, s.vhostJSON(v))
	}
	writeList(w, r, out)
}

func (s *Server) handleVHostGet(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFound(w)
		return
	}
	writeJSON(w, http.StatusOK, s.vhostJSON(v))
}

// handleVHostPut creates or updates a vhost. Like RabbitMQ, the user creating
// a vhost through the API is granted full permissions on it.
func (s *Server) handleVHostPut(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("vhost")
	var req struct {
		Description      string  `json:"description"`
		Tags             tagList `json:"tags"`
		DefaultQueueType string  `json:"default_queue_type"`
		Tracing          *bool   `json:"tracing"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	_, existed := s.Broker.VHost(name)
	if err := s.Broker.DeclareVHostAs(actor(r), name); err != nil {
		badRequest(w, err.Error())
		return
	}
	v, _ := s.Broker.VHost(name)
	v.SetMetadata(broker.VHostMetadata{Description: req.Description, Tags: req.Tags, DefaultQueueType: req.DefaultQueueType})
	if req.Tracing != nil {
		v.SetTracing(*req.Tracing)
	}
	if existed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if user := currentUser(r); user != "" && user != CLIUser {
		p := auth.Permission{VHost: name, Configure: ".*", Write: ".*", Read: ".*"}
		if s.Broker.Auth().SetPermission(user, p) == nil {
			s.emitPermissionCreated(r, user, p)
		}
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handleVHostDelete(w http.ResponseWriter, r *http.Request) {
	if err := s.Broker.DeleteVHostAs(actor(r), r.PathValue("vhost")); err != nil {
		notFound(w)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleVHostPermissions(w http.ResponseWriter, r *http.Request) {
	vhost := r.PathValue("vhost")
	if _, ok := s.Broker.VHost(vhost); !ok {
		notFound(w)
		return
	}
	out := []map[string]any{}
	for _, u := range s.Broker.Auth().List() {
		for _, p := range u.Permissions {
			if p.VHost == vhost {
				out = append(out, permissionJSON(u.Name, p))
			}
		}
	}
	writeList(w, r, out)
}

func permissionJSON(user string, p auth.Permission) map[string]any {
	return map[string]any{"user": user, "vhost": p.VHost, "configure": p.Configure, "write": p.Write, "read": p.Read}
}

// ---- exchanges ----

func (s *Server) exchangeJSON(v *broker.VHost, e *broker.Exchange) map[string]any {
	out := map[string]any{
		"name": e.Name, "vhost": v.Name, "type": e.Type,
		"durable": e.Durable, "auto_delete": e.AutoDelete, "internal": e.Internal,
		"arguments": nonNilTable(e.Args), "user_who_performed_action": "",
		"policy": nil, "incoming": []any{}, "outgoing": []any{},
	}
	if p := e.Policy(); p != "" {
		out["policy"] = p
	}
	if in, routed := e.PublishStats(); in > 0 || routed > 0 {
		out["message_stats"] = s.stats("x/"+v.Name+"/"+e.Name, map[string]uint64{"publish_in": in, "publish_out": routed})
	}
	if e.Type == broker.DelayedExchangeType {
		out["messages_delayed"] = e.DelayedMessages()
	}
	return out
}

// exchangeTypes lists the exchange types for the overview and nodes, sorted
// by name as RabbitMQ lists them.
func (s *Server) exchangeTypes() []map[string]any {
	types := []map[string]any{
		{"name": "direct", "description": "AMQP direct exchange, as per the AMQP specification", "enabled": true},
		{"name": "fanout", "description": "AMQP fanout exchange, as per the AMQP specification", "enabled": true},
		{"name": "headers", "description": "AMQP headers exchange, as per the AMQP specification", "enabled": true},
		{"name": "topic", "description": "AMQP topic exchange, as per the AMQP specification", "enabled": true},
	}
	if s.Config != nil && slices.Contains(s.Config.EnabledPlugins, config.PluginConsistentHash) {
		types = append(types, map[string]any{"name": broker.ConsistentHashType, "description": "Consistent Hashing Exchange", "enabled": true})
	}
	types = append(types,
		map[string]any{"name": broker.DelayedExchangeType, "description": "Delayed Message Exchange.", "enabled": true})
	if s.Federation != nil {
		types = append(types, map[string]any{"name": broker.FederationUpstreamType, "description": "Federation upstream helper exchange",
			"internal_purpose": "federation", "enabled": true})
	}
	return append(types,
		map[string]any{"name": broker.LocalRandomType, "description": "Picks one random local binding (queue) to route via (to).", "enabled": true},
		map[string]any{"name": broker.ModulusHashType, "description": "Modulus Hashing Exchange", "enabled": true},
	)
}

// exchangeName maps the management API's name for the default exchange.
func exchangeName(name string) string {
	if name == "amq.default" {
		return ""
	}
	return name
}

func (s *Server) handleExchanges(w http.ResponseWriter, r *http.Request) {
	vhosts, ok := s.visibleVHosts(r)
	if !ok {
		notFound(w)
		return
	}
	out := []map[string]any{}
	for _, v := range vhosts {
		for _, e := range v.Exchanges() {
			out = append(out, s.exchangeJSON(v, e))
		}
	}
	writeList(w, r, out)
}

func (s *Server) findExchange(r *http.Request) (*broker.VHost, *broker.Exchange, bool) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		return nil, nil, false
	}
	e, ok := v.Exchange(exchangeName(r.PathValue("name")))
	return v, e, ok
}

func (s *Server) handleExchangeGet(w http.ResponseWriter, r *http.Request) {
	v, e, ok := s.findExchange(r)
	if !ok {
		notFound(w)
		return
	}
	writeJSON(w, http.StatusOK, s.exchangeJSON(v, e))
}

func (s *Server) handleExchangePut(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFound(w)
		return
	}
	var req struct {
		Type       string      `json:"type"`
		Durable    bool        `json:"durable"`
		AutoDelete bool        `json:"auto_delete"`
		Internal   bool        `json:"internal"`
		Arguments  model.Table `json:"arguments"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	if req.Type == "" {
		req.Type = "direct"
	}
	name := exchangeName(r.PathValue("name"))
	_, existed := v.Exchange(name)
	if _, err := v.As(actor(r)).DeclareExchange(name, req.Type, false, req.Durable, req.AutoDelete, req.Internal, normalizeTable(req.Arguments)); err != nil {
		brokerError(w, err)
		return
	}
	if existed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handleExchangeDelete(w http.ResponseWriter, r *http.Request) {
	v, _, ok := s.findExchange(r)
	if !ok {
		notFound(w)
		return
	}
	if err := v.As(actor(r)).DeleteExchange(exchangeName(r.PathValue("name")), r.URL.Query().Get("if-unused") == "true"); err != nil {
		brokerError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleExchangePublish implements POST /api/exchanges/{vhost}/{name}/publish.
func (s *Server) handleExchangePublish(w http.ResponseWriter, r *http.Request) {
	v, _, ok := s.findExchange(r)
	if !ok {
		notFound(w)
		return
	}
	var req struct {
		Properties      map[string]any `json:"properties"`
		RoutingKey      string         `json:"routing_key"`
		Payload         string         `json:"payload"`
		PayloadEncoding string         `json:"payload_encoding"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	body := []byte(req.Payload)
	switch req.PayloadEncoding {
	case "", "string":
	case "base64":
		b, err := base64.StdEncoding.DecodeString(req.Payload)
		if err != nil {
			badRequest(w, "invalid base64 payload")
			return
		}
		body = b
	default:
		badRequest(w, "payload_encoding must be string or base64")
		return
	}
	props, err := propertiesFromJSON(req.Properties)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	msg := &model.Message{Exchange: exchangeName(r.PathValue("name")), RoutingKey: req.RoutingKey, Properties: props, Body: body}
	res, perr := v.PublishMessage(msg.Exchange, req.RoutingKey, msg)
	if perr != nil {
		brokerError(w, perr)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"routed": res.Routed > 0})
}

// ---- queues ----

func formatTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC().Format("2006-01-02T15:04:05.000+00:00")
}

func (s *Server) queueJSON(v *broker.VHost, q *broker.Queue) map[string]any {
	info := q.Info()
	consumers := q.Consumers()
	details := make([]map[string]any, 0, len(consumers))
	exclusiveTag := ""
	for _, c := range consumers {
		details = append(details, s.consumerJSON(v, q, c, nil))
		if c.Exclusive {
			exclusiveTag = c.Tag
		}
	}
	var streamFields map[string]any
	if q.Type() == "stream" {
		// Stream protocol subscriptions are consumers too.
		sc := s.streamQueueConsumers(v.Name, q.Name)
		details = append(details, sc...)
		info.Consumers += len(sc)
		node := s.node()
		streamFields = map[string]any{
			"leader": node, "members": []string{node}, "online": []string{node},
			"readers": map[string]any{node: info.Consumers},
		}
		if leader, members, online, ok := q.ReplicaNodes(); ok {
			streamFields["leader"], streamFields["members"], streamFields["online"] = leader, members, online
		}
		if log := q.StreamLog(); log != nil {
			streamFields["segments"] = log.Segments()
			if ts := log.FirstTimestamp(); ts > 0 {
				streamFields["first_timestamp"] = ts
			}
		}
	}
	qt := q.Type()
	util := 0.0
	if info.Consumers > 0 {
		util = 1.0
	}
	key := "q/" + v.Name + "/" + q.Name
	node, state := s.node(), "running"
	if q.Home != "" {
		node = q.Home
	}
	if qt == "quorum" {
		leader, members, online, ok := q.QuorumNodes()
		if !ok {
			leader, members, online = node, []string{node}, []string{node}
		}
		if leader != "" {
			node = leader
		}
		streamFields = map[string]any{"leader": leader, "members": members, "online": online}
	}
	if leader, _, _, ok := q.ReplicaNodes(); ok && leader != "" {
		node = leader
	}
	if !q.Running() {
		// Its node is down.
		state = "down"
	}
	out := map[string]any{
		"name": q.Name, "vhost": v.Name, "node": node,
		"durable": q.Durable, "auto_delete": q.AutoDelete, "exclusive": q.Exclusive,
		"arguments": nonNilTable(q.Args), "type": qt, "state": state,
		"messages":                        info.Ready + info.Unacked,
		"messages_ready":                  info.Ready,
		"messages_unacknowledged":         info.Unacked,
		"messages_details":                s.detail(key+"/messages", uint64(info.Ready+info.Unacked)),
		"messages_ready_details":          s.detail(key+"/ready", uint64(info.Ready)),
		"messages_unacknowledged_details": s.detail(key+"/unacked", uint64(info.Unacked)),
		"message_bytes":                   info.ReadyBytes + info.UnackedBytes,
		"message_bytes_ready":             info.ReadyBytes,
		"message_bytes_unacknowledged":    info.UnackedBytes,
		"messages_ram":                    info.ReadyRAM + info.Unacked,
		"messages_ready_ram":              info.ReadyRAM,
		"messages_unacknowledged_ram":     info.Unacked,
		"message_bytes_ram":               info.ReadyRAMBytes + info.UnackedBytes,
		"messages_paged_out":              info.Paged,
		"message_bytes_paged_out":         info.PagedBytes,
		"consumers":                       info.Consumers,
		"consumer_capacity":               util,
		"consumer_utilisation":            util,
		"consumer_details":                details,
		"exclusive_consumer_tag":          nil,
		"policy":                          nil,
		"operator_policy":                 nil,
		"effective_policy_definition":     map[string]any{},
		"idle_since":                      formatTime(info.IdleSince),
		"head_message_timestamp":          nil,
		"backing_queue_status":            map[string]any{"mode": "default", "version": 2},
		"internal":                        false,
		"deliveries":                      []any{},
		"incoming":                        []any{},
		"message_stats": s.stats(key, map[string]uint64{
			"publish": info.Stats.Publish, "deliver_get": info.Stats.Deliver, "deliver": info.Stats.Deliver,
			"ack": info.Stats.Ack, "redeliver": info.Stats.Redeliver,
		}),
	}
	if exclusiveTag != "" {
		out["exclusive_consumer_tag"] = exclusiveTag
	}
	if info.Policy != "" {
		out["policy"] = info.Policy
	}
	if info.OperatorPolicy != "" {
		out["operator_policy"] = info.OperatorPolicy
	}
	if info.PolicyDefinition != nil {
		out["effective_policy_definition"] = nonNilTable(info.PolicyDefinition)
	}
	for k, val := range streamFields {
		out[k] = val
	}
	if info.IdleSince.IsZero() {
		delete(out, "idle_since")
	}
	if state == "down" {
		// Statistics come from the queue's node: RabbitMQ lists a queue
		// whose node is down with its definition only.
		for k := range out {
			if !downQueueKeys[k] {
				delete(out, k)
			}
		}
		out["internal_owner"] = false
	}
	return out
}

var downQueueKeys = map[string]bool{
	"name": true, "vhost": true, "node": true, "state": true, "type": true, "arguments": true,
	"durable": true, "auto_delete": true, "exclusive": true, "internal": true, "internal_owner": true,
}

func (s *Server) handleQueues(w http.ResponseWriter, r *http.Request) {
	vhosts, ok := s.visibleVHosts(r)
	if !ok {
		notFound(w)
		return
	}
	out := []map[string]any{}
	for _, v := range vhosts {
		for _, q := range v.Queues() {
			out = append(out, s.queueJSON(v, q))
		}
	}
	writeList(w, r, out)
}

func (s *Server) findQueue(r *http.Request) (*broker.VHost, *broker.Queue, bool) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		return nil, nil, false
	}
	q, ok := v.Queue(r.PathValue("name"))
	return v, q, ok
}

func (s *Server) handleQueueGetInfo(w http.ResponseWriter, r *http.Request) {
	v, q, ok := s.findQueue(r)
	if !ok {
		notFound(w)
		return
	}
	out := s.queueJSON(v, q)
	if out["state"] == "down" {
		// The queue's own page says so differently, as in RabbitMQ.
		out["state"] = "stopped"
		out["consumer_details"], out["deliveries"], out["incoming"] = []any{}, []any{}, []any{}
		out["garbage_collection"] = map[string]any{"fullsweep_after": -1, "max_heap_size": -1,
			"min_bin_vheap_size": -1, "min_heap_size": -1, "minor_gcs": -1}
	}
	writeJSON(w, http.StatusOK, out)
}

// handleQueuePut declares a queue. As in RabbitMQ's HTTP API, durable
// defaults to false; the answer is 201 when created and 204 when it existed.
func (s *Server) handleQueuePut(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFound(w)
		return
	}
	var req struct {
		Durable    bool        `json:"durable"`
		AutoDelete bool        `json:"auto_delete"`
		Arguments  model.Table `json:"arguments"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	name := r.PathValue("name")
	_, existed := v.Queue(name)
	if _, err := v.As(actor(r)).DeclareQueue(name, false, req.Durable, false, req.AutoDelete, normalizeTable(req.Arguments), ""); err != nil {
		brokerError(w, err)
		return
	}
	if existed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handleQueueDelete(w http.ResponseWriter, r *http.Request) {
	v, q, ok := s.findQueue(r)
	if !ok {
		notFound(w)
		return
	}
	query := r.URL.Query()
	if err := v.As(actor(r)).DeleteQueue(q.Name, query.Get("if-unused") == "true", query.Get("if-empty") == "true"); err != nil {
		brokerError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleQueuePurge(w http.ResponseWriter, r *http.Request) {
	v, q, ok := s.findQueue(r)
	if !ok {
		notFound(w)
		return
	}
	if _, err := v.PurgeQueue(q.Name); err != nil {
		brokerError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleQueueActions accepts RabbitMQ's queue actions; BunnyMQ is a single
// node, so sync and cancel_sync have nothing to do.
func (s *Server) handleQueueActions(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := s.findQueue(r); !ok {
		notFound(w)
		return
	}
	var req struct {
		Action string `json:"action"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	switch req.Action {
	case "sync", "cancel_sync":
		w.WriteHeader(http.StatusNoContent)
	default:
		badRequest(w, "unknown action "+req.Action)
	}
}

// handleQueueGet implements POST /api/queues/{vhost}/{name}/get.
func (s *Server) handleQueueGet(w http.ResponseWriter, r *http.Request) {
	_, q, ok := s.findQueue(r)
	if !ok {
		notFound(w)
		return
	}
	var req struct {
		Count    int    `json:"count"`
		AckMode  string `json:"ackmode"`
		Encoding string `json:"encoding"`
		Truncate int    `json:"truncate"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	var requeue bool
	switch req.AckMode {
	case "ack_requeue_true", "reject_requeue_true", "":
		requeue = true
	case "ack_requeue_false", "reject_requeue_false":
	default:
		badRequest(w, "invalid ackmode "+req.AckMode)
		return
	}
	switch req.Encoding {
	case "", "auto", "string", "base64":
	default:
		badRequest(w, "encoding must be auto or base64")
		return
	}
	count := min(max(req.Count, 1), 1000)
	entries, remaining := q.GetMessages(count, requeue)
	out := make([]map[string]any, 0, len(entries))
	for i, e := range entries {
		body := e.Message.Body
		if req.Truncate > 0 && len(body) > req.Truncate {
			body = body[:req.Truncate]
		}
		payload, encoding := string(body), "string"
		if req.Encoding == "base64" || !utf8.Valid(body) {
			payload, encoding = base64.StdEncoding.EncodeToString(body), "base64"
		}
		out = append(out, map[string]any{
			"payload": payload, "payload_bytes": len(e.Message.Body), "payload_encoding": encoding,
			"redelivered": e.Redelivered, "exchange": e.Message.Exchange, "routing_key": e.Message.RoutingKey,
			"message_count": remaining[i], "properties": propertiesOrEmptyList(e.Message.Properties),
		})
	}
	writeJSON(w, http.StatusOK, out)
}

// ---- bindings ----

// propertiesKey identifies a binding in URLs like RabbitMQ: the routing key
// when there are no arguments ("~" for an empty key), otherwise the key, "~"
// and a hash of the arguments.
func propertiesKey(routingKey string, args model.Table) string {
	key := strings.ReplaceAll(url.QueryEscape(routingKey), "~", "%7E")
	if len(args) == 0 {
		if key == "" {
			return "~"
		}
		return key
	}
	raw, _ := json.Marshal(args)
	sum := sha256.Sum256(raw)
	return key + "~" + base64.RawURLEncoding.EncodeToString(sum[:6])
}

// propertiesKeyMatches compares the (already path-decoded) key from a URL with
// a binding's properties key. Like RabbitMQ, the stored key is also compared
// decoded, so both "a.*" and "a.%2A" in a URL find the binding keyed "a.%2A".
func propertiesKeyMatches(requested, key string) bool {
	if requested == key {
		return true
	}
	decoded, err := url.QueryUnescape(key)
	return err == nil && requested == decoded
}

func bindingJSON(vhost, source string, b broker.BindingInfo) map[string]any {
	return map[string]any{
		"source": source, "vhost": vhost, "destination": b.Destination,
		"destination_type": b.DestinationType, "routing_key": b.RoutingKey,
		"arguments": nonNilTable(b.Args), "properties_key": propertiesKey(b.RoutingKey, b.Args),
	}
}

// vhostBindings lists every binding in a vhost, including the implicit
// default-exchange binding of each queue, as RabbitMQ does.
func vhostBindings(v *broker.VHost) []map[string]any {
	out := []map[string]any{}
	for _, q := range v.Queues() {
		out = append(out, bindingJSON(v.Name, "", broker.BindingInfo{DestinationType: "queue", Destination: q.Name, RoutingKey: q.Name}))
	}
	for _, e := range v.Exchanges() {
		if e.Name == "" {
			continue
		}
		for _, b := range e.Bindings() {
			out = append(out, bindingJSON(v.Name, e.Name, b))
		}
	}
	return out
}

func (s *Server) handleBindings(w http.ResponseWriter, r *http.Request) {
	vhosts, ok := s.visibleVHosts(r)
	if !ok {
		notFound(w)
		return
	}
	out := []map[string]any{}
	for _, v := range vhosts {
		out = append(out, vhostBindings(v)...)
	}
	writeBindings(w, r, out)
}

// writeBindings lists bindings in RabbitMQ's order (source, destination, key)
// unless a sort is requested.
func writeBindings(w http.ResponseWriter, r *http.Request, items []map[string]any) {
	if r.URL.Query().Get("sort") == "" {
		q := r.URL.Query()
		q.Set("sort", "source")
		r.URL.RawQuery = q.Encode()
	}
	writeList(w, r, items)
}

func filterBindings(items []map[string]any, keep func(map[string]any) bool) []map[string]any {
	out := []map[string]any{}
	for _, it := range items {
		if keep(it) {
			out = append(out, it)
		}
	}
	return out
}

func (s *Server) handleQueueBindings(w http.ResponseWriter, r *http.Request) {
	v, q, ok := s.findQueue(r)
	if !ok {
		notFound(w)
		return
	}
	writeBindings(w, r, filterBindings(vhostBindings(v), func(b map[string]any) bool {
		return b["destination_type"] == "queue" && b["destination"] == q.Name
	}))
}

func (s *Server) handleExchangeBindings(w http.ResponseWriter, r *http.Request) {
	v, e, ok := s.findExchange(r)
	if !ok {
		notFound(w)
		return
	}
	asSource := strings.HasSuffix(r.URL.Path, "/source")
	writeBindings(w, r, filterBindings(vhostBindings(v), func(b map[string]any) bool {
		if asSource {
			return b["source"] == e.Name
		}
		return b["destination_type"] == "exchange" && b["destination"] == e.Name
	}))
}

// bindingTarget resolves /api/bindings/{vhost}/e/{source}/{kind}/{dest}.
func (s *Server) bindingTarget(r *http.Request) (v *broker.VHost, source, destType, dest string, ok bool) {
	v, ok = s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		return nil, "", "", "", false
	}
	source = exchangeName(r.PathValue("source"))
	if _, ok = v.Exchange(source); !ok {
		return nil, "", "", "", false
	}
	dest = r.PathValue("dest")
	if r.PathValue("kind") == "q" {
		destType = "queue"
		_, ok = v.Queue(dest)
	} else {
		destType = "exchange"
		_, ok = v.Exchange(dest)
	}
	return v, source, destType, dest, ok
}

func (s *Server) matchingBindings(r *http.Request) ([]map[string]any, bool) {
	v, source, destType, dest, ok := s.bindingTarget(r)
	if !ok {
		return nil, false
	}
	return filterBindings(vhostBindings(v), func(b map[string]any) bool {
		return b["source"] == source && b["destination_type"] == destType && b["destination"] == dest
	}), true
}

func (s *Server) handleBindingList(w http.ResponseWriter, r *http.Request) {
	items, ok := s.matchingBindings(r)
	if !ok {
		notFound(w)
		return
	}
	writeBindings(w, r, items)
}

func (s *Server) handleBindingCreate(w http.ResponseWriter, r *http.Request) {
	v, source, destType, dest, ok := s.bindingTarget(r)
	if !ok {
		notFound(w)
		return
	}
	var req struct {
		RoutingKey string      `json:"routing_key"`
		Arguments  model.Table `json:"arguments"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	args := normalizeTable(req.Arguments)
	var err *broker.Error
	if destType == "queue" {
		err = v.As(actor(r)).BindQueue(dest, source, req.RoutingKey, args)
	} else {
		err = v.As(actor(r)).BindExchange(dest, source, req.RoutingKey, args)
	}
	if err != nil {
		brokerError(w, err)
		return
	}
	w.Header().Set("Location", propertiesKey(req.RoutingKey, args))
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) findBinding(r *http.Request) (map[string]any, bool) {
	items, ok := s.matchingBindings(r)
	if !ok {
		return nil, false
	}
	for _, b := range items {
		if propertiesKeyMatches(r.PathValue("props"), fmt.Sprint(b["properties_key"])) {
			return b, true
		}
	}
	return nil, false
}

func (s *Server) handleBindingGet(w http.ResponseWriter, r *http.Request) {
	b, ok := s.findBinding(r)
	if !ok {
		notFound(w)
		return
	}
	writeJSON(w, http.StatusOK, b)
}

func (s *Server) handleBindingDelete(w http.ResponseWriter, r *http.Request) {
	b, ok := s.findBinding(r)
	if !ok {
		notFound(w)
		return
	}
	v, _ := s.Broker.VHost(r.PathValue("vhost"))
	key, _ := b["routing_key"].(string)
	args, _ := b["arguments"].(model.Table)
	source, _ := b["source"].(string)
	dest, _ := b["destination"].(string)
	var err *broker.Error
	if b["destination_type"] == "queue" {
		err = v.As(actor(r)).UnbindQueue(dest, source, key, args)
	} else {
		err = v.As(actor(r)).UnbindExchange(dest, source, key, args)
	}
	if err != nil {
		brokerError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
