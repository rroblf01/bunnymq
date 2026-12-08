// Package mgmt implements the RabbitMQ-style HTTP management API and UI.
package mgmt

import (
	"context"
	"embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/model"
)

//go:embed ui/*
var uiFS embed.FS

// Server is the management HTTP server.
type Server struct {
	Broker  *broker.Broker
	Config  *config.Config
	Log     *slog.Logger
	Version string
}

type ctxKey string

const userKey ctxKey = "user"

// Handler builds the management HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/overview", s.handleOverview)
	mux.HandleFunc("GET /api/connections", s.handleConnections)
	mux.HandleFunc("GET /api/channels", s.handleChannels)
	mux.HandleFunc("GET /api/mqtt/sessions", s.handleMQTTSessions)
	mux.HandleFunc("GET /api/stomp/subscriptions", s.handleSTOMPSubscriptions)
	mux.HandleFunc("GET /api/amqp10/links", s.handleAMQP10Links)
	mux.HandleFunc("GET /api/nodes", s.handleNodes)
	mux.HandleFunc("GET /api/exchanges", s.handleExchanges)
	mux.HandleFunc("GET /api/queues", s.handleQueues)
	mux.HandleFunc("GET /api/queues/", s.handleQueuePath)
	mux.HandleFunc("DELETE /api/queues/", s.handleQueuePath)
	mux.HandleFunc("POST /api/queues/", s.handleQueuePath)
	mux.HandleFunc("PUT /api/queues/", s.handleQueuePath)
	mux.HandleFunc("GET /api/bindings", s.handleBindings)
	mux.HandleFunc("GET /api/definitions", s.handleDefinitionsGet)
	mux.HandleFunc("POST /api/definitions", s.handleDefinitionsPost)
	mux.HandleFunc("GET /api/health/checks/alarms", s.handleAlarms)
	mux.HandleFunc("GET /api/whoami", s.handleWhoami)
	mux.HandleFunc("GET /api/users", s.handleUsers)
	mux.HandleFunc("GET /api/users/{name}", s.handleUserGet)
	mux.HandleFunc("PUT /api/users/{name}", s.handleUserPut)
	mux.HandleFunc("DELETE /api/users/{name}", s.handleUserDelete)
	mux.HandleFunc("GET /api/permissions", s.handlePermissions)
	mux.HandleFunc("GET /api/permissions/", s.handlePermissionPath)
	mux.HandleFunc("PUT /api/permissions/", s.handlePermissionPath)
	mux.HandleFunc("DELETE /api/permissions/", s.handlePermissionPath)
	mux.HandleFunc("GET /api/policies", s.handlePolicies)
	mux.HandleFunc("PUT /api/policies/", s.handlePolicyPath)
	mux.HandleFunc("DELETE /api/policies/", s.handlePolicyPath)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleHealth)
	mux.HandleFunc("GET /", s.handleUI)

	return s.authMiddleware(mux)
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/readyz", "/metrics":
			next.ServeHTTP(w, r)
			return
		}
		u, p, ok := r.BasicAuth()
		if !ok || !s.Broker.Auth().Authenticate(u, p, remoteAddr(r.RemoteAddr)) {
			w.Header().Set("WWW-Authenticate", `Basic realm="RabbitMQ Management"`)
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "not_authorized", "reason": "Login failed"})
			return
		}
		if !s.isManagementUser(u) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "not_authorized", "reason": "Not management user"})
			return
		}
		if !s.authorized(u, r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "not_authorized", "reason": "Not administrator user"})
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey, u)))
	})
}

// isManagementUser reports whether a user may use the management API at all:
// like RabbitMQ, it needs one of the management tags.
func (s *Server) isManagementUser(user string) bool {
	a := s.Broker.Auth()
	return a.HasTag(user, auth.TagAdministrator) || a.HasTag(user, auth.TagMonitoring) ||
		a.HasTag(user, auth.TagPolicymaker) || a.HasTag(user, auth.TagManagement)
}

func (s *Server) isAdmin(user string) bool {
	return s.Broker.Auth().HasTag(user, auth.TagAdministrator)
}

// authorized applies RabbitMQ's tag model to an API request: users,
// permissions and definitions need administrator; policy changes need
// policymaker; objects in a vhost need access to that vhost.
func (s *Server) authorized(user string, r *http.Request) bool {
	if s.isAdmin(user) {
		return true
	}
	path := r.URL.Path
	switch {
	case path == "/api/whoami", path == "/api/overview":
		return true
	case strings.HasPrefix(path, "/api/users"), strings.HasPrefix(path, "/api/permissions"),
		strings.HasPrefix(path, "/api/definitions"):
		return false
	case strings.HasPrefix(path, "/api/policies/") && r.Method != http.MethodGet:
		if !s.Broker.Auth().HasTag(user, auth.TagPolicymaker) {
			return false
		}
		return s.canAccessVHost(user, firstPathSegment(r.URL.EscapedPath(), "/api/policies/"))
	case strings.HasPrefix(path, "/api/queues/"):
		return s.canAccessVHost(user, firstPathSegment(r.URL.EscapedPath(), "/api/queues/"))
	}
	return true
}

func (s *Server) canAccessVHost(user, vhost string) bool {
	if vhost == "" {
		return true
	}
	return s.isAdmin(user) || s.Broker.Auth().HasTag(user, auth.TagMonitoring) || s.Broker.Auth().HasVHost(user, vhost)
}

func firstPathSegment(escaped, prefix string) string {
	seg, _, _ := strings.Cut(strings.TrimPrefix(escaped, prefix), "/")
	if v, err := url.PathUnescape(seg); err == nil {
		return v
	}
	return seg
}

func remoteAddr(s string) netAddr { return netAddr(s) }

type netAddr string

func (a netAddr) Network() string { return "tcp" }
func (a netAddr) String() string  { return string(a) }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func apiError(w http.ResponseWriter, status int, reason string) {
	writeJSON(w, status, map[string]any{"error": "bad_request", "reason": reason})
}

func (s *Server) handleUI(w http.ResponseWriter, r *http.Request) {
	sub, err := fs.Sub(uiFS, "ui")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	http.FileServer(http.FS(sub)).ServeHTTP(w, r)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	_, _ = io.WriteString(w, "ok\n")
}

func (s *Server) handleAlarms(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"status": "ok"})
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	b := s.Broker
	queues := 0
	ready := 0
	unacked := 0
	consumers := 0
	exchanges := 0
	for _, v := range b.VHosts() {
		for _, q := range v.Queues() {
			queues++
			a, c := q.Depth()
			ready += a
			unacked += c
			consumers += len(q.Consumers())
		}
		exchanges += len(v.Exchanges())
	}
	conns := b.Connections()
	writeJSON(w, 200, map[string]any{
		"management_version": s.Version,
		"rabbitmq_version":   s.Version,
		"product_name":       "BunnyMQ",
		"product_version":    s.Version,
		"cluster_name":       s.Config.NodeName,
		"node":               s.Config.NodeName,
		"object_totals": map[string]any{
			"connections": len(conns),
			"channels":    totalChannels(conns),
			"exchanges":   exchanges,
			"queues":      queues,
			"consumers":   consumers,
		},
		"queue_totals": map[string]any{
			"messages":                ready + unacked,
			"messages_ready":          ready,
			"messages_unacknowledged": unacked,
		},
		"message_stats": map[string]any{
			"publish": b.Stats().Published.Load(),
			"deliver": b.Stats().Delivered.Load(),
			"ack":     b.Stats().Acked.Load(),
		},
		"listeners": s.listeners(),
		"contexts":  []any{},
	})
}

func totalChannels(conns []broker.ConnectionInfo) int {
	n := 0
	for _, c := range conns {
		n += c.Channels
	}
	return n
}

func (s *Server) listeners() []map[string]any {
	out := []map[string]any{}
	add := func(name, addr string) {
		if addr == "" {
			return
		}
		host, port, err := splitHostPort(addr)
		if err != nil {
			return
		}
		out = append(out, map[string]any{
			"node": s.Config.NodeName, "protocol": name,
			"ip_address": host, "port": port,
		})
	}
	add("amqp", s.Config.AMQPListen)
	add("mqtt", s.Config.MQTTListen)
	add("stomp", s.Config.STOMPListen)
	add("http", s.Config.MGMTListen)
	add("web-stomp", s.Config.WebSTOMPListen)
	add("web-mqtt", s.Config.WebMQTTListen)
	return out
}

func splitHostPort(addr string) (string, int, error) {
	host, portStr, err := netSplitHostPort(addr)
	if err != nil {
		return "", 0, err
	}
	port, err := strconv.Atoi(portStr)
	return host, port, err
}

func netSplitHostPort(addr string) (string, string, error) {
	i := strings.LastIndex(addr, ":")
	if i < 0 {
		return addr, "", fmt.Errorf("invalid address")
	}
	return addr[:i], addr[i+1:], nil
}

func (s *Server) handleConnections(w http.ResponseWriter, r *http.Request) {
	conns := s.Broker.Connections()
	out := make([]map[string]any, 0, len(conns))
	for _, c := range conns {
		out = append(out, map[string]any{
			"name": c.Remote, "node": s.Config.NodeName, "user": c.User,
			"vhost": c.VHost, "protocol": c.Protocol, "channels": c.Channels,
			"state": c.State, "connected_at": c.Since.UnixMilli(),
			"peer_host": hostOnly(c.Remote), "host": hostOnly(c.Remote),
			"details": nonNilMap(c.Details),
		})
	}
	writeJSON(w, 200, out)
}

func hostOnly(addr string) string {
	host, _, err := netSplitHostPort(addr)
	if err != nil {
		return addr
	}
	return host
}

func (s *Server) handleChannels(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, []any{})
}

func nonNilMap(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}

func (s *Server) queueDepth(vhost, queue string) map[string]any {
	if v, ok := s.Broker.VHost(vhost); ok {
		if q, ok := v.Queue(queue); ok {
			ready, unacked := q.Depth()
			return map[string]any{
				"name": q.Name, "vhost": vhost, "messages_ready": ready,
				"messages_unacknowledged": unacked, "consumers": len(q.Consumers()),
			}
		}
	}
	return map[string]any{"name": queue, "vhost": vhost}
}

func (s *Server) handleMQTTSessions(w http.ResponseWriter, r *http.Request) {
	connections := []map[string]any{}
	for _, c := range s.Broker.Connections() {
		if !strings.HasPrefix(c.Protocol, "MQTT") {
			continue
		}
		subs := []map[string]any{}
		for _, sub := range s.Broker.Subscriptions("MQTT") {
			if sub.ConnectionID == c.ID {
				subs = append(subs, map[string]any{
					"topic": sub.Destination, "queue": sub.Queue,
					"consumer_tag": sub.ConsumerTag, "state": sub.State,
				})
			}
		}
		connections = append(connections, map[string]any{
			"name": c.Remote, "connection_id": c.ID, "user": c.User,
			"vhost": c.VHost, "protocol": c.Protocol, "client_id": c.Details["client_id"],
			"clean_session": c.Details["clean_session"], "session_expiry": c.Details["session_expiry"],
			"keep_alive": c.Details["keep_alive"], "subscriptions": subs,
		})
	}
	queues := []map[string]any{}
	for _, v := range s.Broker.VHosts() {
		for _, q := range v.Queues() {
			if strings.HasPrefix(q.Name, "mqtt-") {
				queues = append(queues, s.queueDepth(v.Name, q.Name))
			}
		}
	}
	writeJSON(w, 200, map[string]any{"sessions": connections, "queues": queues})
}

func (s *Server) protocolSubscriptions(w http.ResponseWriter, protocol string) {
	out := []map[string]any{}
	for _, sub := range s.Broker.Subscriptions(protocol) {
		item := s.queueDepth(sub.VHost, sub.Queue)
		item["connection_id"] = sub.ConnectionID
		item["user"] = sub.User
		item["destination"] = sub.Destination
		item["consumer_tag"] = sub.ConsumerTag
		item["state"] = sub.State
		item["since"] = sub.Since.UnixMilli()
		out = append(out, item)
	}
	writeJSON(w, 200, out)
}

func (s *Server) handleSTOMPSubscriptions(w http.ResponseWriter, r *http.Request) {
	s.protocolSubscriptions(w, "STOMP")
}

func (s *Server) handleAMQP10Links(w http.ResponseWriter, r *http.Request) {
	s.protocolSubscriptions(w, "AMQP 1.0")
}

func (s *Server) handleNodes(w http.ResponseWriter, r *http.Request) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	writeJSON(w, 200, []map[string]any{{
		"name": s.Config.NodeName, "type": "disc", "running": true,
		"mem_used": m.Alloc, "mem_limit": m.Sys, "uptime": time.Since(s.Broker.Stats().Started).Milliseconds(),
		"versions": map[string]any{"rabbitmq": s.Version, "erlang": "none", "go": runtime.Version()},
		"os":       map[string]any{"name": runtime.GOOS, "arch": runtime.GOARCH},
	}})
}

func (s *Server) handleExchanges(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, v := range s.Broker.VHosts() {
		for _, e := range v.Exchanges() {
			out = append(out, map[string]any{
				"name": e.Name, "vhost": v.Name, "type": e.Type,
				"durable": e.Durable, "auto_delete": e.AutoDelete,
				"internal": e.Internal, "arguments": nonNilTable(e.Args),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a := fmt.Sprint(out[i]["vhost"], out[i]["name"])
		b := fmt.Sprint(out[j]["vhost"], out[j]["name"])
		return a < b
	})
	writeJSON(w, 200, out)
}

func (s *Server) handleQueues(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, v := range s.Broker.VHosts() {
		for _, q := range v.Queues() {
			out = append(out, queueJSON(v, q))
		}
	}
	writeJSON(w, 200, out)
}

func queueJSON(v *broker.VHost, q *broker.Queue) map[string]any {
	ready, unacked := q.Depth()
	consumers := q.Consumers()
	details := make([]map[string]any, 0, len(consumers))
	for _, c := range consumers {
		details = append(details, map[string]any{
			"consumer_tag": c.Tag, "ack_required": !c.NoAck,
			"exclusive": c.Exclusive, "prefetch_count": c.Prefetch,
			"priority": c.Priority,
		})
	}
	opts := q.Options()
	return map[string]any{
		"name": q.Name, "vhost": v.Name, "node": "bunnymq",
		"durable": q.Durable, "auto_delete": q.AutoDelete, "exclusive": q.Exclusive,
		"arguments": nonNilTable(q.Args), "type": opts.QueueType,
		"state": "running", "messages": ready + unacked,
		"messages_ready": ready, "messages_unacknowledged": unacked,
		"consumers": len(consumers), "consumer_details": details,
	}
}

func nonNilTable(t model.Table) model.Table {
	if t == nil {
		return model.Table{}
	}
	return t
}

func (s *Server) findQueue(vhost, name string) (*broker.VHost, *broker.Queue, bool) {
	v, ok := s.Broker.VHost(vhost)
	if !ok {
		return nil, nil, false
	}
	q, ok := v.Queue(name)
	return v, q, ok
}

// handleQueuePath parses /api/queues/<url-escaped-vhost>/<url-escaped-name>
// and its subresources. Encoding the vhost as %2F is the RabbitMQ convention.
func (s *Server) handleQueuePath(w http.ResponseWriter, r *http.Request) {
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/api/queues/")
	if escaped == "" {
		s.handleQueues(w, r)
		return
	}
	parts := strings.Split(escaped, "/")
	for i := range parts {
		if v, err := url.PathUnescape(parts[i]); err == nil {
			parts[i] = v
		}
	}
	if len(parts) < 2 {
		apiError(w, 404, "queue not found")
		return
	}
	vhost, name := parts[0], parts[1]
	switch {
	case len(parts) == 2 && r.Method == http.MethodGet:
		s.handleQueue(w, r, vhost, name)
	case len(parts) == 2 && r.Method == http.MethodDelete:
		s.handleQueueDelete(w, r, vhost, name)
	case len(parts) == 2 && r.Method == http.MethodPut:
		s.handleQueuePut(w, r, vhost, name)
	case len(parts) == 3 && parts[2] == "get" && r.Method == http.MethodPost:
		s.handleQueueGet(w, r, vhost, name)
	case len(parts) == 3 && parts[2] == "contents" && r.Method == http.MethodDelete:
		s.handleQueuePurge(w, r, vhost, name)
	case len(parts) == 3 && parts[2] == "purge" && r.Method == http.MethodPost:
		s.handleQueuePurge(w, r, vhost, name)
	default:
		apiError(w, 404, "not found")
	}
}

func (s *Server) handleQueue(w http.ResponseWriter, r *http.Request, vhost, name string) {
	v, q, ok := s.findQueue(vhost, name)
	if !ok {
		apiError(w, 404, "queue not found")
		return
	}
	writeJSON(w, 200, queueJSON(v, q))
}

func (s *Server) handleQueuePut(w http.ResponseWriter, r *http.Request, vhost, name string) {
	v, ok := s.Broker.VHost(vhost)
	if !ok {
		apiError(w, 404, "vhost not found")
		return
	}
	var req struct {
		Durable    bool        `json:"durable"`
		AutoDelete bool        `json:"auto_delete"`
		Arguments  model.Table `json:"arguments"`
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			apiError(w, 400, err.Error())
			return
		}
	}
	_, err := v.DeclareQueue(name, false, req.Durable, false, req.AutoDelete, req.Arguments, "")
	if err != nil {
		apiError(w, 409, err.Text)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handleQueueDelete(w http.ResponseWriter, r *http.Request, vhost, name string) {
	v, _, ok := s.findQueue(vhost, name)
	if !ok {
		apiError(w, 404, "queue not found")
		return
	}
	ifUnused := r.URL.Query().Get("if-unused") == "true"
	ifEmpty := r.URL.Query().Get("if-empty") == "true"
	if err := v.DeleteQueue(name, ifUnused, ifEmpty); err != nil {
		apiError(w, 409, err.Text)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleQueuePurge(w http.ResponseWriter, r *http.Request, vhost, name string) {
	v, _, ok := s.findQueue(vhost, name)
	if !ok {
		apiError(w, 404, "queue not found")
		return
	}
	n, err := v.PurgeQueue(name)
	if err != nil {
		apiError(w, 409, err.Text)
		return
	}
	writeJSON(w, 200, map[string]any{"messages": n})
}

func (s *Server) handleQueueGet(w http.ResponseWriter, r *http.Request, vhost, name string) {
	_, q, ok := s.findQueue(vhost, name)
	if !ok {
		apiError(w, 404, "queue not found")
		return
	}
	var req struct {
		Count    int    `json:"count"`
		AckMode  string `json:"ackmode"`
		Encoding string `json:"encoding"`
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if len(body) > 0 {
		_ = json.Unmarshal(body, &req)
	}
	if req.Count <= 0 {
		req.Count = 1
	}
	if req.Count > 1000 {
		req.Count = 1000
	}
	requeue := true
	switch req.AckMode {
	case "ack_requeue_false", "reject_requeue_false":
		requeue = false
	}
	out := []map[string]any{}
	for i := 0; i < req.Count; i++ {
		e, ok := q.GetForManagement(requeue)
		if !ok {
			break
		}
		var payload string
		encoding := "string"
		if req.Encoding == "base64" {
			payload = base64.StdEncoding.EncodeToString(e.Message.Body)
			encoding = "base64"
		} else {
			payload = string(e.Message.Body)
		}
		ready, _ := q.Depth()
		out = append(out, map[string]any{
			"payload": payload, "payload_encoding": encoding,
			"exchange": e.Message.Exchange, "routing_key": e.Message.RoutingKey,
			"properties": e.Message.Properties, "headers": nonNilTable(e.Message.Properties.Headers),
			"message_count": ready,
		})
	}
	writeJSON(w, 200, out)
}

func (s *Server) handleBindings(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, v := range s.Broker.VHosts() {
		for _, e := range v.Exchanges() {
			for _, b := range e.Bindings() {
				out = append(out, map[string]any{
					"source": e.Name, "vhost": v.Name, "destination": b.Destination,
					"destination_type": b.DestinationType, "routing_key": b.RoutingKey,
					"arguments": nonNilTable(b.Args), "properties_key": b.RoutingKey,
				})
			}
		}
	}
	writeJSON(w, 200, out)
}

func (s *Server) handleDefinitionsGet(w http.ResponseWriter, r *http.Request) {
	def := map[string]any{
		"rabbitmq_version": s.Version,
		"product_name":     "BunnyMQ",
		"vhosts":           []any{},
		"exchanges":        []any{},
		"queues":           []any{},
		"bindings":         []any{},
		"policies":         []any{},
		"users":            []any{},
		"permissions":      []any{},
	}
	var vhosts, exchanges, queues, bindings, policies, users, permissions []any
	for _, v := range s.Broker.VHosts() {
		vhosts = append(vhosts, map[string]any{"name": v.Name})
		for _, p := range v.Policies() {
			policies = append(policies, policyJSON(v.Name, p))
		}
		for _, e := range v.Exchanges() {
			exchanges = append(exchanges, map[string]any{
				"name": e.Name, "vhost": v.Name, "type": e.Type, "durable": e.Durable,
				"auto_delete": e.AutoDelete, "internal": e.Internal, "arguments": nonNilTable(e.Args),
			})
			for _, b := range e.Bindings() {
				bindings = append(bindings, map[string]any{
					"source": e.Name, "vhost": v.Name, "destination": b.Destination,
					"destination_type": b.DestinationType, "routing_key": b.RoutingKey,
					"arguments": nonNilTable(b.Args),
				})
			}
		}
		for _, q := range v.Queues() {
			queues = append(queues, map[string]any{
				"name": q.Name, "vhost": v.Name, "durable": q.Durable,
				"auto_delete": q.AutoDelete, "exclusive": q.Exclusive,
				"arguments": nonNilTable(q.Args),
			})
		}
	}
	for _, u := range s.Broker.Auth().List() {
		users = append(users, userJSON(u))
		for _, p := range u.Permissions {
			permissions = append(permissions, map[string]any{
				"user": u.Name, "vhost": p.VHost, "configure": p.Configure,
				"write": p.Write, "read": p.Read,
			})
		}
	}
	def["vhosts"] = vhosts
	def["exchanges"] = exchanges
	def["queues"] = queues
	def["bindings"] = bindings
	def["policies"] = policies
	def["users"] = users
	def["permissions"] = permissions
	writeJSON(w, 200, def)
}

func (s *Server) handleDefinitionsPost(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
	if err != nil {
		apiError(w, 400, err.Error())
		return
	}
	var def struct {
		Version   int                    `json:"version"`
		VHosts    []broker.VHostSnapshot `json:"vhosts"`
		Exchanges []struct {
			Name       string      `json:"name"`
			VHost      string      `json:"vhost"`
			Type       string      `json:"type"`
			Durable    bool        `json:"durable"`
			AutoDelete bool        `json:"auto_delete"`
			Internal   bool        `json:"internal"`
			Arguments  model.Table `json:"arguments"`
		} `json:"exchanges"`
		Queues []struct {
			Name       string      `json:"name"`
			VHost      string      `json:"vhost"`
			Durable    bool        `json:"durable"`
			AutoDelete bool        `json:"auto_delete"`
			Exclusive  bool        `json:"exclusive"`
			Arguments  model.Table `json:"arguments"`
		} `json:"queues"`
		Bindings []struct {
			Source          string      `json:"source"`
			VHost           string      `json:"vhost"`
			Destination     string      `json:"destination"`
			DestinationType string      `json:"destination_type"`
			RoutingKey      string      `json:"routing_key"`
			Arguments       model.Table `json:"arguments"`
		} `json:"bindings"`
		Policies []struct {
			Name       string      `json:"name"`
			VHost      string      `json:"vhost"`
			Pattern    string      `json:"pattern"`
			ApplyTo    string      `json:"apply-to"`
			Priority   int         `json:"priority"`
			Definition model.Table `json:"definition"`
		} `json:"policies"`
		Users []struct {
			Name             string  `json:"name"`
			PasswordHash     string  `json:"password_hash"`
			HashingAlgorithm string  `json:"hashing_algorithm"`
			Tags             tagList `json:"tags"`
		} `json:"users"`
		Permissions []struct {
			User      string `json:"user"`
			VHost     string `json:"vhost"`
			Configure string `json:"configure"`
			Write     string `json:"write"`
			Read      string `json:"read"`
		} `json:"permissions"`
	}
	if err := json.Unmarshal(body, &def); err != nil {
		apiError(w, 400, err.Error())
		return
	}
	if def.Version > 0 && len(def.VHosts) > 0 {
		if err := s.Broker.Import(broker.Snapshot{Version: def.Version, VHosts: def.VHosts}); err != nil {
			apiError(w, 409, err.Error())
			return
		}
		writeJSON(w, 200, map[string]any{"status": "ok"})
		return
	}
	// Flat RabbitMQ-style definitions.
	var flat struct {
		VHosts []struct {
			Name string `json:"name"`
		} `json:"vhosts"`
	}
	_ = json.Unmarshal(body, &flat)
	for _, vh := range flat.VHosts {
		if vh.Name != "" {
			_ = s.Broker.DeclareVHost(vh.Name)
		}
	}
	for _, e := range def.Exchanges {
		v, ok := s.Broker.VHost(e.VHost)
		if !ok {
			_ = s.Broker.DeclareVHost(e.VHost)
			v, _ = s.Broker.VHost(e.VHost)
		}
		if _, err := v.DeclareExchange(e.Name, e.Type, false, e.Durable, e.AutoDelete, e.Internal, e.Arguments); err != nil {
			apiError(w, 409, err.Text)
			return
		}
	}
	for _, q := range def.Queues {
		v, ok := s.Broker.VHost(q.VHost)
		if !ok {
			_ = s.Broker.DeclareVHost(q.VHost)
			v, _ = s.Broker.VHost(q.VHost)
		}
		if _, err := v.DeclareQueue(q.Name, false, q.Durable, q.Exclusive, q.AutoDelete, q.Arguments, ""); err != nil {
			apiError(w, 409, err.Text)
			return
		}
	}
	for _, b := range def.Bindings {
		v, ok := s.Broker.VHost(b.VHost)
		if !ok {
			continue
		}
		var err *broker.Error
		if b.DestinationType == "exchange" {
			err = v.BindExchange(b.Destination, b.Source, b.RoutingKey, b.Arguments)
		} else {
			err = v.BindQueue(b.Destination, b.Source, b.RoutingKey, b.Arguments)
		}
		if err != nil {
			apiError(w, 409, err.Text)
			return
		}
	}
	for _, p := range def.Policies {
		v, ok := s.Broker.VHost(p.VHost)
		if !ok {
			continue
		}
		if err := v.SetPolicy(broker.Policy{Name: p.Name, Pattern: p.Pattern, ApplyTo: p.ApplyTo, Priority: p.Priority, Definition: p.Definition}); err != nil {
			apiError(w, 409, err.Text)
			return
		}
	}
	for _, du := range def.Users {
		du := du
		err := s.Broker.Auth().Update(du.Name, func(u *auth.User) error {
			u.Tags = du.Tags
			return auth.SetPasswordHash(u, du.HashingAlgorithm, du.PasswordHash)
		})
		if err != nil {
			apiError(w, 400, err.Error())
			return
		}
	}
	for _, p := range def.Permissions {
		if _, ok := s.Broker.VHost(p.VHost); !ok {
			_ = s.Broker.DeclareVHost(p.VHost)
		}
		if err := s.Broker.Auth().SetPermission(p.User, auth.Permission{VHost: p.VHost, Configure: p.Configure, Write: p.Write, Read: p.Read}); err != nil {
			apiError(w, 400, err.Error())
			return
		}
	}
	writeJSON(w, 200, map[string]any{"status": "ok"})
}

func (s *Server) handleWhoami(w http.ResponseWriter, r *http.Request) {
	user, _ := r.Context().Value(userKey).(string)
	tags := []string{}
	if u, ok := s.Broker.Auth().Get(user); ok {
		tags = u.Tags
	}
	writeJSON(w, 200, map[string]any{"name": user, "tags": tags, "is_admin": s.isAdmin(user)})
}

func (s *Server) handleUsers(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, u := range s.Broker.Auth().List() {
		out = append(out, userJSON(u))
	}
	writeJSON(w, 200, out)
}

// tagList accepts RabbitMQ's comma-separated tag string or a JSON array.
type tagList []string

func (t *tagList) UnmarshalJSON(b []byte) error {
	var list []string
	if err := json.Unmarshal(b, &list); err == nil {
		*t = list
		return nil
	}
	var str string
	if err := json.Unmarshal(b, &str); err != nil {
		return err
	}
	*t = nil
	for _, tag := range strings.Split(str, ",") {
		if tag = strings.TrimSpace(tag); tag != "" {
			*t = append(*t, tag)
		}
	}
	return nil
}

func (s *Server) handleUserGet(w http.ResponseWriter, r *http.Request) {
	u, ok := s.Broker.Auth().Get(r.PathValue("name"))
	if !ok {
		writeJSON(w, 404, map[string]any{"error": "Object Not Found", "reason": "Not Found"})
		return
	}
	writeJSON(w, 200, userJSON(u))
}

func userJSON(u auth.User) map[string]any {
	algorithm, hash := "", u.Password
	if a, h, ok := strings.Cut(u.Password, "$"); ok && strings.HasPrefix(a, "rabbit_password_hashing_") {
		algorithm, hash = a, h
	}
	tags := u.Tags
	if tags == nil {
		tags = []string{}
	}
	out := map[string]any{"name": u.Name, "tags": tags, "password_hash": hash}
	if algorithm != "" {
		out["hashing_algorithm"] = algorithm
	}
	return out
}

// handleUserPut creates or updates a user like RabbitMQ: it sets the password
// (or a pre-computed hash) and tags, and never changes permissions.
func (s *Server) handleUserPut(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req struct {
		Password         *string `json:"password"`
		PasswordHash     *string `json:"password_hash"`
		HashingAlgorithm string  `json:"hashing_algorithm"`
		Tags             tagList `json:"tags"`
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			apiError(w, 400, err.Error())
			return
		}
	}
	_, existed := s.Broker.Auth().Get(name)
	if !existed && req.Password == nil && req.PasswordHash == nil {
		apiError(w, 400, "password or password_hash must be set")
		return
	}
	err := s.Broker.Auth().Update(name, func(u *auth.User) error {
		u.Tags = req.Tags
		switch {
		case req.Password != nil:
			return auth.SetPassword(u, *req.Password)
		case req.PasswordHash != nil:
			return auth.SetPasswordHash(u, req.HashingAlgorithm, *req.PasswordHash)
		}
		return nil
	})
	if err != nil {
		apiError(w, 400, err.Error())
		return
	}
	if existed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

// handlePermissionPath serves /api/permissions/<escaped-vhost>/<user>. The
// path is split before unescaping so the default vhost can be written %2F.
func (s *Server) handlePermissionPath(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.EscapedPath(), "/api/permissions/"), "/")
	if len(parts) != 2 {
		writeJSON(w, 404, map[string]any{"error": "Object Not Found", "reason": "Not Found"})
		return
	}
	for i := range parts {
		if v, err := url.PathUnescape(parts[i]); err == nil {
			parts[i] = v
		}
	}
	vhost, user := parts[0], parts[1]
	switch r.Method {
	case http.MethodGet:
		s.handlePermissionGet(w, vhost, user)
	case http.MethodPut:
		s.handlePermissionPut(w, r, vhost, user)
	default:
		s.handlePermissionDelete(w, vhost, user)
	}
}

func (s *Server) handlePermissionGet(w http.ResponseWriter, vhost, user string) {
	u, ok := s.Broker.Auth().Get(user)
	if ok {
		for _, p := range u.Permissions {
			if p.VHost == vhost {
				writeJSON(w, 200, map[string]any{"user": u.Name, "vhost": p.VHost,
					"configure": p.Configure, "write": p.Write, "read": p.Read})
				return
			}
		}
	}
	writeJSON(w, 404, map[string]any{"error": "Object Not Found", "reason": "Not Found"})
}

func (s *Server) handlePermissionPut(w http.ResponseWriter, r *http.Request, vhost, user string) {
	if _, ok := s.Broker.VHost(vhost); !ok {
		apiError(w, 400, "vhost "+vhost+" does not exist")
		return
	}
	var req struct {
		Configure string `json:"configure"`
		Write     string `json:"write"`
		Read      string `json:"read"`
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err := json.Unmarshal(body, &req); err != nil {
		apiError(w, 400, err.Error())
		return
	}
	u, ok := s.Broker.Auth().Get(user)
	existed := false
	if ok {
		for _, p := range u.Permissions {
			existed = existed || p.VHost == vhost
		}
	}
	if err := s.Broker.Auth().SetPermission(user, auth.Permission{VHost: vhost, Configure: req.Configure, Write: req.Write, Read: req.Read}); err != nil {
		apiError(w, 400, err.Error())
		return
	}
	if existed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handlePermissionDelete(w http.ResponseWriter, vhost, user string) {
	if err := s.Broker.Auth().DeletePermission(user, vhost); err != nil {
		writeJSON(w, 404, map[string]any{"error": "Object Not Found", "reason": "Not Found"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleUserDelete(w http.ResponseWriter, r *http.Request) {
	if err := s.Broker.Auth().Delete(r.PathValue("name")); err != nil {
		apiError(w, 404, err.Error())
		return
	}
	writeJSON(w, 204, nil)
}

func (s *Server) handlePermissions(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, u := range s.Broker.Auth().List() {
		for _, p := range u.Permissions {
			out = append(out, map[string]any{
				"user": u.Name, "vhost": p.VHost, "configure": p.Configure,
				"write": p.Write, "read": p.Read,
			})
		}
	}
	writeJSON(w, 200, out)
}

func (s *Server) handlePolicies(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, v := range s.Broker.VHosts() {
		for _, p := range v.Policies() {
			out = append(out, policyJSON(v.Name, p))
		}
	}
	writeJSON(w, 200, out)
}

func policyJSON(vhost string, p broker.Policy) map[string]any {
	return map[string]any{
		"vhost": vhost, "name": p.Name, "pattern": p.Pattern,
		"apply-to": p.ApplyTo, "priority": p.Priority,
		"definition": nonNilTable(p.Definition),
	}
}

func (s *Server) handlePolicyPath(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.EscapedPath(), "/api/policies/"), "/")
	for i := range parts {
		if v, err := url.PathUnescape(parts[i]); err == nil {
			parts[i] = v
		}
	}
	if len(parts) != 2 {
		apiError(w, 404, "policy not found")
		return
	}
	if r.Method == http.MethodPut {
		s.handlePolicyPut(w, r, parts[0], parts[1])
	} else {
		s.handlePolicyDelete(w, r, parts[0], parts[1])
	}
}

func (s *Server) handlePolicyPut(w http.ResponseWriter, r *http.Request, vhost, name string) {
	v, ok := s.Broker.VHost(vhost)
	if !ok {
		apiError(w, 404, "vhost not found")
		return
	}
	var req struct {
		Pattern    string      `json:"pattern"`
		ApplyTo    string      `json:"apply-to"`
		Priority   int         `json:"priority"`
		Definition model.Table `json:"definition"`
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		apiError(w, 400, err.Error())
		return
	}
	if err := json.Unmarshal(body, &req); err != nil {
		apiError(w, 400, err.Error())
		return
	}
	p := broker.Policy{Name: name, Pattern: req.Pattern, ApplyTo: req.ApplyTo, Priority: req.Priority, Definition: req.Definition}
	if err := v.SetPolicy(p); err != nil {
		apiError(w, 409, err.Text)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handlePolicyDelete(w http.ResponseWriter, r *http.Request, vhost, name string) {
	v, ok := s.Broker.VHost(vhost)
	if !ok {
		apiError(w, 404, "vhost not found")
		return
	}
	if err := v.DeletePolicy(name); err != nil {
		apiError(w, 404, err.Text)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	line("# HELP bunnymq_up Whether the broker is running.")
	line("# TYPE bunnymq_up gauge")
	line("bunnymq_up 1")
	line("# HELP bunnymq_connections Current client connections.")
	line("# TYPE bunnymq_connections gauge")
	line("bunnymq_connections %d", len(s.Broker.Connections()))
	line("# HELP bunnymq_messages_published_total Messages published.")
	line("# TYPE bunnymq_messages_published_total counter")
	line("bunnymq_messages_published_total %d", s.Broker.Stats().Published.Load())
	line("# HELP bunnymq_messages_delivered_total Messages delivered.")
	line("# TYPE bunnymq_messages_delivered_total counter")
	line("bunnymq_messages_delivered_total %d", s.Broker.Stats().Delivered.Load())
	line("# HELP bunnymq_messages_acked_total Messages acknowledged.")
	line("# TYPE bunnymq_messages_acked_total counter")
	line("bunnymq_messages_acked_total %d", s.Broker.Stats().Acked.Load())
	line("# HELP bunnymq_queue_messages_ready Ready messages per queue.")
	line("# TYPE bunnymq_queue_messages_ready gauge")
	for _, v := range s.Broker.VHosts() {
		for _, q := range v.Queues() {
			ready, _ := q.Depth()
			line("bunnymq_queue_messages_ready{vhost=%q,queue=%q} %d", v.Name, q.Name, ready)
		}
	}
	_, _ = io.WriteString(w, b.String())
}
