// Package mgmt implements the RabbitMQ-style HTTP management API and UI.
package mgmt

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/federation"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/shovel"
)

//go:embed ui/*
var uiFS embed.FS

// Server is the management HTTP server.
type Server struct {
	Broker  *broker.Broker
	Config  *config.Config
	Log     *slog.Logger
	Version string

	// Shovels runs the dynamic shovels, when rabbitmq_shovel is enabled.
	Shovels *shovel.Manager
	// Federation runs the federation links, when rabbitmq_federation is
	// enabled.
	Federation *federation.Manager
	// Cluster is set on a cluster member, and Control, when set, lets
	// rabbitmqctl join or change a cluster.
	Cluster   ClusterView
	Control   ClusterControl
	clusterMu sync.RWMutex

	rates   rates
	history history
	traces  traces

	// watermark is the memory high watermark setting changed by
	// rabbitmqctl set_vm_memory_high_watermark, as {"relative": f} or
	// {"absolute": n}; nil means the configured one.
	watermarkMu sync.Mutex
	watermark   map[string]any
}

type ctxKey string

const userKey ctxKey = "user"

// Handler builds the management HTTP handler.
func (s *Server) Handler() http.Handler {
	rt := &router{s: s}
	s.routes(rt)
	s.startHistory()
	mux := http.NewServeMux()
	mux.Handle("/api/", rt)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleHealth)
	mux.HandleFunc("/", s.handleUI)
	return s.authMiddleware(mux)
}

func (s *Server) routes(rt *router) {
	const (
		get, put, post, del          = http.MethodGet, http.MethodPut, http.MethodPost, http.MethodDelete
		mgmt, monitor, policy, admin = accessManagement, accessMonitoring, accessPolicymaker, accessAdmin
	)
	rt.handle(get, "overview", mgmt, s.handleOverview)
	rt.handle(get, "whoami", mgmt, s.handleWhoami)
	rt.handle(get, "auth", mgmt, s.handleAuth)
	rt.handle(get, "extensions", mgmt, s.handleExtensions)
	rt.handle(get, "cluster-name", mgmt, s.handleClusterNameGet)
	rt.handle(put, "cluster-name", admin, s.handleClusterNamePut)
	rt.handle(get, "nodes", monitor, s.handleNodes)
	rt.handle(get, "nodes/{node}", monitor, s.handleNodeGet)
	rt.handle(get, "nodes/{node}/memory", monitor, s.handleNodeMemory)
	rt.handle(get, "feature-flags", admin, s.handleFeatureFlags)
	rt.handle(get, "deprecated-features", admin, s.handleDeprecatedFeatures)
	rt.handle(get, "deprecated-features/used", admin, s.handleDeprecatedFeaturesUsed)
	rt.handle(put, "feature-flags/{name}/enable", admin, s.handleFeatureFlagEnable)

	rt.handle(get, "definitions", admin, s.handleDefinitionsGet)
	rt.handle(post, "definitions", admin, s.handleDefinitionsPost)
	rt.handle(get, "definitions/{vhost}", admin, s.handleDefinitionsGet)
	rt.handle(post, "definitions/{vhost}", admin, s.handleDefinitionsPost)

	rt.handle(get, "connections", mgmt, s.handleConnections)
	rt.handle(get, "connections/{name}", mgmt, s.handleConnectionGet)
	rt.handle(del, "connections/{name}", mgmt, s.handleConnectionDelete)
	rt.handle(get, "connections/{name}/channels", mgmt, s.handleConnectionChannels)
	rt.handle(get, "channels", mgmt, s.handleChannels)
	rt.handle(get, "channels/{name}", mgmt, s.handleChannelGet)
	rt.handle(get, "consumers", mgmt, s.handleConsumers)
	rt.handle(get, "consumers/{vhost}", mgmt, s.handleConsumers)

	rt.handle(get, "vhosts", mgmt, s.handleVHosts)
	rt.handle(get, "vhosts/{vhost}", mgmt, s.handleVHostGet)
	rt.handle(put, "vhosts/{vhost}", admin, s.handleVHostPut)
	rt.handle(del, "vhosts/{vhost}", admin, s.handleVHostDelete)
	rt.handle(get, "vhosts/{vhost}/permissions", admin, s.handleVHostPermissions)
	rt.handle(get, "vhosts/{vhost}/topic-permissions", admin, s.handleVHostTopicPermissions)
	rt.handle(get, "vhosts/{vhost}/connections", mgmt, s.handleConnections)
	rt.handle(get, "vhosts/{vhost}/channels", mgmt, s.handleVHostChannels)
	rt.handle(post, "vhosts/{vhost}/start/{node}", admin, s.handleHealthOK)

	rt.handle(get, "exchanges", mgmt, s.handleExchanges)
	rt.handle(get, "exchanges/{vhost}", mgmt, s.handleExchanges)
	rt.handle(get, "exchanges/{vhost}/{name}", mgmt, s.handleExchangeGet)
	rt.handle(put, "exchanges/{vhost}/{name}", mgmt, s.handleExchangePut)
	rt.handle(del, "exchanges/{vhost}/{name}", mgmt, s.handleExchangeDelete)
	rt.handle(get, "exchanges/{vhost}/{name}/bindings/source", mgmt, s.handleExchangeBindings)
	rt.handle(get, "exchanges/{vhost}/{name}/bindings/destination", mgmt, s.handleExchangeBindings)
	rt.handle(post, "exchanges/{vhost}/{name}/publish", mgmt, s.handleExchangePublish)

	rt.handle(get, "queues", mgmt, s.handleQueues)
	rt.handle(get, "queues/{vhost}", mgmt, s.handleQueues)
	rt.handle(get, "queues/{vhost}/{name}", mgmt, s.handleQueueGetInfo)
	rt.handle(put, "queues/{vhost}/{name}", mgmt, s.handleQueuePut)
	rt.handle(del, "queues/{vhost}/{name}", mgmt, s.handleQueueDelete)
	rt.handle(get, "queues/{vhost}/{name}/bindings", mgmt, s.handleQueueBindings)
	rt.handle(del, "queues/{vhost}/{name}/contents", mgmt, s.handleQueuePurge)
	rt.handle(post, "queues/{vhost}/{name}/purge", mgmt, s.handleQueuePurge)
	rt.handle(post, "queues/{vhost}/{name}/actions", mgmt, s.handleQueueActions)
	rt.handle(post, "queues/{vhost}/{name}/get", mgmt, s.handleQueueGet)

	rt.handle(get, "bindings", mgmt, s.handleBindings)
	rt.handle(get, "bindings/{vhost}", mgmt, s.handleBindings)
	for _, kind := range []string{"q", "e"} {
		base := "bindings/{vhost}/e/{source}/" + kind + "/{dest}"
		rt.handle(get, base, mgmt, withKind(kind, s.handleBindingList))
		rt.handle(post, base, mgmt, withKind(kind, s.handleBindingCreate))
		rt.handle(get, base+"/{props}", mgmt, withKind(kind, s.handleBindingGet))
		rt.handle(del, base+"/{props}", mgmt, withKind(kind, s.handleBindingDelete))
	}

	rt.handle(get, "users", admin, s.handleUsers)
	rt.handle(get, "users/without-permissions", admin, s.handleUsersWithoutPermissions)
	rt.handle(post, "users/bulk-delete", admin, s.handleUsersBulkDelete)
	rt.handle(get, "users/{name}", admin, s.handleUserGet)
	rt.handle(put, "users/{name}", admin, s.handleUserPut)
	rt.handle(del, "users/{name}", admin, s.handleUserDelete)
	rt.handle(get, "users/{name}/permissions", admin, s.handleUserPermissions)
	rt.handle(get, "users/{name}/topic-permissions", admin, s.handleUserTopicPermissions)
	rt.handle(get, "permissions", admin, s.handlePermissions)
	rt.handle(get, "permissions/{vhost}/{user}", admin, s.handlePermissionGet)
	rt.handle(put, "permissions/{vhost}/{user}", admin, s.handlePermissionPut)
	rt.handle(del, "permissions/{vhost}/{user}", admin, s.handlePermissionDelete)
	rt.handle(get, "topic-permissions", admin, s.handleTopicPermissions)
	rt.handle(get, "topic-permissions/{vhost}/{user}", admin, s.handleTopicPermissionGet)
	rt.handle(put, "topic-permissions/{vhost}/{user}", admin, s.handleTopicPermissionPut)
	rt.handle(del, "topic-permissions/{vhost}/{user}", admin, s.handleTopicPermissionDelete)
	rt.handle(del, "topic-permissions/{vhost}/{user}/{exchange}", admin, s.handleTopicPermissionDelete)

	rt.handle(get, "policies", mgmt, s.handlePolicies)
	rt.handle(get, "policies/{vhost}", mgmt, s.handlePolicies)
	rt.handle(get, "policies/{vhost}/{name}", mgmt, s.handlePolicyGet)
	rt.handle(put, "policies/{vhost}/{name}", policy, s.handlePolicyPut)
	rt.handle(del, "policies/{vhost}/{name}", policy, s.handlePolicyDelete)
	rt.handle(get, "operator-policies", mgmt, s.handleOperatorPolicies)
	rt.handle(get, "operator-policies/{vhost}", mgmt, s.handleOperatorPolicies)
	rt.handle(get, "operator-policies/{vhost}/{name}", mgmt, s.handleOperatorPolicyGet)
	rt.handle(put, "operator-policies/{vhost}/{name}", admin, s.handleOperatorPolicyPut)
	rt.handle(del, "operator-policies/{vhost}/{name}", admin, s.handleOperatorPolicyDelete)
	s.parameterRoutes(rt)
	s.federationRoutes(rt)
	rt.handle(get, "global-parameters", admin, s.handleGlobalParameters)
	rt.handle(get, "global-parameters/{name}", admin, s.handleGlobalParameterGet)
	rt.handle(put, "global-parameters/{name}", admin, s.handleGlobalParameterPut)
	rt.handle(get, "vhost-limits", mgmt, s.handleVHostLimits)
	rt.handle(get, "vhost-limits/{vhost}", mgmt, s.handleVHostLimits)
	rt.handle(put, "vhost-limits/{vhost}/{name}", admin, s.handleVHostLimitPut)
	rt.handle(del, "vhost-limits/{vhost}/{name}", admin, s.handleVHostLimitDelete)
	rt.handle(get, "user-limits", admin, s.handleUserLimits)
	rt.handle(get, "user-limits/{user}", admin, s.handleUserLimits)
	rt.handle(put, "user-limits/{user}/{name}", admin, s.handleUserLimitPut)
	rt.handle(del, "user-limits/{user}/{name}", admin, s.handleUserLimitDelete)

	rt.handle(get, "aliveness-test/{vhost}", mgmt, s.handleAliveness)
	rt.handle(get, "healthchecks/node", mgmt, s.handleHealthOK)
	rt.handle(get, "healthchecks/node/{node}", mgmt, s.handleHealthOK)
	rt.handle(get, "health/checks/alarms", mgmt, s.handleAlarmsCheck("There are alarms in effect in the cluster"))
	rt.handle(get, "health/checks/local-alarms", mgmt, s.handleAlarmsCheck("There are alarms in effect on the node"))
	rt.handle(get, "health/checks/node-is-quorum-critical", mgmt, s.handleQuorumCritical)
	for _, check := range []string{"virtual-hosts",
		"node-is-mirror-sync-critical", "is-in-service", "ready-to-serve-clients", "metadata-store/initialized",
		"metadata-store/initialized/with-data", "below-node-connection-limit"} {
		rt.handle(get, "health/checks/"+check, mgmt, s.handleHealthOK)
	}
	rt.handle(get, "health/checks/certificate-expiration/{within}/{unit}", mgmt, s.handleHealthOK)
	rt.handle(get, "health/checks/port-listener/{port}", mgmt, s.handlePortListener)
	rt.handle(get, "health/checks/protocol-listener/{protocol}", mgmt, s.handleProtocolListener)
	rt.handle(post, "rebalance/queues", admin, s.handleRebalanceQueues)

	rt.handle(get, "mqtt/sessions", mgmt, s.handleMQTTSessions)
	rt.handle(get, "stomp/subscriptions", mgmt, s.handleSTOMPSubscriptions)
	rt.handle(get, "amqp10/links", mgmt, s.handleAMQP10Links)
	s.registerStreamRoutes(rt, mgmt)
	s.traceRoutes(rt)
}

// withKind records whether a binding route's destination is a queue (q) or
// an exchange (e).
func withKind(kind string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		r.SetPathValue("kind", kind)
		h(w, r)
	}
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Like RabbitMQ, only the HTTP API needs credentials: the UI's static
		// files are public and the UI logs in through the API.
		if !strings.HasPrefix(r.URL.Path, "/api/") && r.URL.Path != "/api" {
			next.ServeHTTP(w, r)
			return
		}
		u, p, ok := r.BasicAuth()
		if h := r.Header.Get("Authorization"); len(h) >= 6 && strings.EqualFold(h[:6], "bearer") {
			// An OAuth 2 token, passed to the backends as the password.
			u, p = "", strings.TrimSpace(h[6:])
			if p == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			ok = true
		}
		if !ok && r.Header.Get("Authorization") == "" {
			// No credentials: a challenge without a body, as RabbitMQ.
			w.Header().Set("WWW-Authenticate", `Basic realm="RabbitMQ Management"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if ok {
			u, ok = s.Broker.Auth().Login(auth.LoginRequest{Username: u, Password: p, Remote: remoteAddr(r.RemoteAddr)})
		}
		if !ok {
			// RabbitMQ 4's bodies, spelling included.
			w.Header().Set("WWW-Authenticate", `Basic realm="RabbitMQ Management"`)
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "not_authorized", "reason": "Not_Authorized"})
			return
		}
		if !s.isManagementUser(u) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "not_authorised", "reason": "Not management user"})
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey, u)))
	})
}

func (s *Server) handleCLIAuthenticate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		User     string `json:"user"`
		Password string `json:"password"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	if !s.Broker.Auth().Authenticate(req.User, req.Password, remoteAddr("127.0.0.1:0")) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "not_authorised", "reason": "Login failed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"name": req.User})
}

// isManagementUser reports whether a user may use the management API at all:
// like RabbitMQ, it needs one of the management tags.
func (s *Server) isManagementUser(user string) bool {
	a := s.Broker.Auth()
	return a.HasTag(user, auth.TagAdministrator) || a.HasTag(user, auth.TagMonitoring) ||
		a.HasTag(user, auth.TagPolicymaker) || a.HasTag(user, auth.TagManagement)
}

func (s *Server) isAdmin(user string) bool {
	return user == CLIUser || s.Broker.Auth().HasTag(user, auth.TagAdministrator)
}

// CLIUser is the identity of requests made through the local control socket
// by rabbitmqctl and the other command line tools. It contains a colon, so no
// HTTP Basic credentials can ever claim it.
const CLIUser = "rabbitmq-cli:local"

// TrustedHandler serves the management API without authentication, as an
// administrator. It is only exposed on the control socket inside the data
// directory, which, like RabbitMQ's Erlang cookie, only the broker's own user
// (and root) can reach.
func (s *Server) TrustedHandler() http.Handler {
	rt := &router{s: s}
	s.routes(rt)
	// rabbitmqctl authenticate_user checks a password without logging in.
	rt.handle(http.MethodPost, "cli/authenticate", accessAdmin, s.handleCLIAuthenticate)
	rt.handle(http.MethodPut, "cli/alarm-limits", accessAdmin, s.handleCLIAlarmLimits)
	rt.handle(http.MethodGet, "cli/alarm-limits", accessAdmin, s.handleCLIWatermark)
	rt.handle(http.MethodPost, "cli/join-cluster", accessAdmin, s.handleCLIJoinCluster)
	rt.handle(http.MethodPost, "cli/forget-cluster-node", accessAdmin, s.handleCLIForgetClusterNode)
	rt.handle(http.MethodPost, "cli/quorum-status", accessAdmin, s.handleCLIQuorumStatus)
	rt.handle(http.MethodPost, "cli/quorum-member", accessAdmin, s.handleCLIQuorumMember)
	rt.handle(http.MethodPost, "cli/quorum-grow", accessAdmin, s.handleCLIQuorumGrow)
	rt.handle(http.MethodPost, "cli/quorum-shrink", accessAdmin, s.handleCLIQuorumShrink)
	rt.handle(http.MethodPost, "cli/quorum-rebalance", accessAdmin, s.handleCLIQuorumRebalance)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(context.WithValue(r.Context(), userKey, CLIUser))
		if strings.HasPrefix(r.URL.Path, "/api/") {
			rt.ServeHTTP(w, r)
			return
		}
		notFound(w)
	})
}

func remoteAddr(s string) netAddr { return netAddr(s) }

type netAddr string

func (a netAddr) Network() string { return "tcp" }
func (a netAddr) String() string  { return string(a) }

func writeJSON(w http.ResponseWriter, status int, v any) {
	if hw, ok := w.(*histWriter); ok {
		hw.s.expandDetails(v, hw.params, time.Now().Unix())
	} else {
		stripDetails(v)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

var uiFiles = func() http.Handler {
	sub, err := fs.Sub(uiFS, "ui")
	if err != nil {
		panic(err)
	}
	return http.FileServer(http.FS(sub))
}()

// handleUI serves the management UI. The files are revalidated on every load
// so an upgraded broker never runs an old UI from the browser cache.
func (s *Server) handleUI(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	h := w.Header()
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "SAMEORIGIN")
	h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'self'")
	uiFiles.ServeHTTP(w, r)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	_, _ = io.WriteString(w, "ok\n")
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	b := s.Broker
	user := currentUser(r)
	queues, ready, unacked, consumers, exchanges := 0, 0, 0, 0, 0
	var vhosts []*broker.VHost
	for _, v := range b.VHosts() {
		if s.canSeeVHost(r, user, v.Name) {
			vhosts = append(vhosts, v)
		}
	}
	for _, v := range vhosts {
		for _, q := range v.Queues() {
			queues++
			a, c := q.Depth()
			ready += a
			unacked += c
			if q.IsRemote() {
				consumers += q.Info().Consumers
			} else {
				consumers += len(q.Consumers())
			}
		}
		exchanges += len(v.Exchanges())
	}
	conns := s.visibleConnections(r)
	peerConns, peerChannels := s.peerTotals(r)
	st := b.Stats()
	writeJSON(w, http.StatusOK, map[string]any{
		"management_version": s.Version, "rabbitmq_version": s.Version,
		"product_name": "BunnyMQ", "product_version": s.Version,
		"erlang_version": "none", "erlang_full_version": "none (BunnyMQ is written in Go)",
		"cluster_name": b.ClusterName(), "node": s.node(),
		"rates_mode": "basic", "disable_stats": false, "enable_queue_totals": true,
		"default_queue_type": "classic", "cluster_tags": []any{}, "node_tags": []any{},
		"crypto_lib_version": "Go " + runtime.Version(), "require_definition_json_extension": false,
		"sample_retention_policies": map[string]any{
			"global": []int{600, 60, 5}, "basic": []int{600, 60}, "detailed": []int{600},
		},
		"is_op_policy_updating_enabled": false,
		"exchange_types":                s.exchangeTypes(),
		"object_totals": map[string]any{
			"connections": len(conns) + peerConns, "channels": totalChannels(conns) + peerChannels,
			"exchanges": exchanges, "queues": queues, "consumers": consumers,
		},
		"queue_totals": map[string]any{
			"messages": ready + unacked, "messages_ready": ready, "messages_unacknowledged": unacked,
			"messages_details":                s.detail("overview/messages", uint64(ready+unacked)),
			"messages_ready_details":          s.detail("overview/ready", uint64(ready)),
			"messages_unacknowledged_details": s.detail("overview/unacked", uint64(unacked)),
		},
		"message_stats": s.stats("overview", map[string]uint64{
			"publish": st.Published.Load(), "deliver_get": st.Delivered.Load(),
			"deliver": st.Delivered.Load(), "ack": st.Acked.Load(),
		}),
		"churn_rates":               map[string]any{},
		"statistics_db_event_queue": 0,
		"listeners":                 s.clusterListeners(r),
		"contexts":                  s.contexts(),
	})
}

func totalChannels(conns []broker.ConnectionInfo) int {
	n := 0
	for _, c := range conns {
		n += c.Channels
	}
	return n
}

// listeners reports the enabled listeners like RabbitMQ's overview does. TLS
// listeners are only reported when a certificate is configured, because they
// are not started without one.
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
		if host == "" {
			host = "::"
		}
		out = append(out, map[string]any{
			"node": s.node(), "protocol": name, "ip_address": host, "port": port,
		})
	}
	cfg := s.Config
	tls := cfg.TLSCert != "" && cfg.TLSKey != ""
	add("amqp", cfg.AMQPListen)
	if tls {
		add("amqp/ssl", cfg.AMQPTLSListen)
	}
	add("mqtt", cfg.MQTTListen)
	if tls {
		add("mqtt/ssl", cfg.MQTTTLSListen)
	}
	add("stomp", cfg.STOMPListen)
	if tls {
		add("stomp/ssl", cfg.STOMPTLSListen)
	}
	add("http", cfg.MGMTListen)
	add("http/web-stomp", cfg.WebSTOMPListen)
	add("http/web-mqtt", cfg.WebMQTTListen)
	add("http/prometheus", cfg.PrometheusListen)
	return out
}

func (s *Server) contexts() []map[string]any {
	host, port, err := splitHostPort(s.Config.MGMTListen)
	if err != nil {
		return []map[string]any{}
	}
	if host == "" {
		host = "::"
	}
	return []map[string]any{{"node": s.node(), "description": "RabbitMQ Management", "path": "/", "ip": host, "port": strconv.Itoa(port)}}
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

func nonNilTable(t model.Table) model.Table {
	if t == nil {
		return model.Table{}
	}
	return t
}

func (s *Server) handleDefinitionsGet(w http.ResponseWriter, r *http.Request) {
	vhost := r.PathValue("vhost")
	if vhost != "" {
		if _, ok := s.Broker.VHost(vhost); !ok {
			notFound(w)
			return
		}
	}
	writeJSON(w, http.StatusOK, ExportDefinitions(s.Broker, s.Version, vhost))
}

func (s *Server) handleDefinitionsPost(w http.ResponseWriter, r *http.Request) {
	vhost := r.PathValue("vhost")
	if vhost != "" {
		if _, ok := s.Broker.VHost(vhost); !ok {
			notFound(w)
			return
		}
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	warnings, err := ImportDefinitions(s.Broker, body, vhost)
	for _, warning := range warnings {
		s.logWarn("definitions import", "warning", warning)
	}
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) logWarn(msg string, args ...any) {
	if s.Log != nil {
		s.Log.Warn(msg, args...)
	}
}

func (s *Server) handleWhoami(w http.ResponseWriter, r *http.Request) {
	user := currentUser(r)
	tags := s.Broker.Auth().Tags(user)
	if tags == nil {
		tags = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"name": user, "tags": tags, "is_internal_user": s.Broker.Auth().IsInternal(user)})
}

func (s *Server) handleUsers(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, u := range s.Broker.Auth().List() {
		out = append(out, userJSON(u))
	}
	writeList(w, r, out)
}

func (s *Server) handleUsersWithoutPermissions(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, u := range s.Broker.Auth().List() {
		if len(u.Permissions) == 0 {
			out = append(out, userJSON(u))
		}
	}
	writeList(w, r, out)
}

func (s *Server) handleUsersBulkDelete(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Users []string `json:"users"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	for _, name := range req.Users {
		_ = s.Broker.Auth().Delete(name)
	}
	w.WriteHeader(http.StatusNoContent)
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
		notFound(w)
		return
	}
	writeJSON(w, http.StatusOK, userJSON(u))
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
	out := map[string]any{"name": u.Name, "tags": tags, "password_hash": hash, "limits": limitsJSON(u.Limits)}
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
			badRequest(w, err.Error())
			return
		}
	}
	_, existed := s.Broker.Auth().Get(name)
	if !existed && req.Password == nil && req.PasswordHash == nil {
		badRequest(w, "password or password_hash must be set")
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
		badRequest(w, err.Error())
		return
	}
	who := actor(r)
	switch {
	case !existed:
		s.Broker.Emit("user.created", who, model.Table{"name": name})
	case req.Password != nil || req.PasswordHash != nil:
		s.Broker.Emit("user.password.changed", who, model.Table{"name": name})
	}
	tags := make([]any, len(req.Tags))
	for i, t := range req.Tags {
		tags[i] = t
	}
	s.Broker.Emit("user.tags.set", who, model.Table{"name": name, "tags": tags})
	if existed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handleUserDelete(w http.ResponseWriter, r *http.Request) {
	if err := s.Broker.Auth().Delete(r.PathValue("name")); err != nil {
		notFound(w)
		return
	}
	s.Broker.Emit("user.deleted", actor(r), model.Table{"name": r.PathValue("name")})
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) emitPermissionCreated(r *http.Request, user string, p auth.Permission) {
	s.Broker.Emit("permission.created", actor(r), model.Table{
		"user": user, "vhost": p.VHost, "configure": p.Configure, "write": p.Write, "read": p.Read,
	})
}

func (s *Server) handleUserPermissions(w http.ResponseWriter, r *http.Request) {
	u, ok := s.Broker.Auth().Get(r.PathValue("name"))
	if !ok {
		notFound(w)
		return
	}
	out := []map[string]any{}
	for _, p := range u.Permissions {
		out = append(out, permissionJSON(u.Name, p))
	}
	writeList(w, r, out)
}

func (s *Server) handlePermissions(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, u := range s.Broker.Auth().List() {
		for _, p := range u.Permissions {
			out = append(out, permissionJSON(u.Name, p))
		}
	}
	writeList(w, r, out)
}

func (s *Server) handlePermissionGet(w http.ResponseWriter, r *http.Request) {
	vhost, user := r.PathValue("vhost"), r.PathValue("user")
	if u, ok := s.Broker.Auth().Get(user); ok {
		for _, p := range u.Permissions {
			if p.VHost == vhost {
				writeJSON(w, http.StatusOK, permissionJSON(u.Name, p))
				return
			}
		}
	}
	notFound(w)
}

func (s *Server) handlePermissionPut(w http.ResponseWriter, r *http.Request) {
	vhost, user := r.PathValue("vhost"), r.PathValue("user")
	if _, ok := s.Broker.VHost(vhost); !ok {
		badRequest(w, "vhost "+vhost+" does not exist")
		return
	}
	var req struct {
		Configure string `json:"configure"`
		Write     string `json:"write"`
		Read      string `json:"read"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	existed := false
	if u, ok := s.Broker.Auth().Get(user); ok {
		for _, p := range u.Permissions {
			existed = existed || p.VHost == vhost
		}
	}
	perm := auth.Permission{VHost: vhost, Configure: req.Configure, Write: req.Write, Read: req.Read}
	if err := s.Broker.Auth().SetPermission(user, perm); err != nil {
		badRequest(w, err.Error())
		return
	}
	s.emitPermissionCreated(r, user, perm)
	if existed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handlePermissionDelete(w http.ResponseWriter, r *http.Request) {
	if err := s.Broker.Auth().DeletePermission(r.PathValue("user"), r.PathValue("vhost")); err != nil {
		notFound(w)
		return
	}
	s.Broker.Emit("permission.deleted", actor(r), model.Table{"user": r.PathValue("user"), "vhost": r.PathValue("vhost")})
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handlePolicies(w http.ResponseWriter, r *http.Request)  { s.listPolicies(w, r, false) }
func (s *Server) handlePolicyGet(w http.ResponseWriter, r *http.Request) { s.getPolicy(w, r, false) }
func (s *Server) handlePolicyPut(w http.ResponseWriter, r *http.Request) { s.putPolicy(w, r, false) }
func (s *Server) handlePolicyDelete(w http.ResponseWriter, r *http.Request) {
	s.deletePolicy(w, r, false)
}
func (s *Server) handleOperatorPolicies(w http.ResponseWriter, r *http.Request) {
	s.listPolicies(w, r, true)
}
func (s *Server) handleOperatorPolicyGet(w http.ResponseWriter, r *http.Request) {
	s.getPolicy(w, r, true)
}
func (s *Server) handleOperatorPolicyPut(w http.ResponseWriter, r *http.Request) {
	s.putPolicy(w, r, true)
}
func (s *Server) handleOperatorPolicyDelete(w http.ResponseWriter, r *http.Request) {
	s.deletePolicy(w, r, true)
}

func vhostPolicies(v *broker.VHost, operator bool) []broker.Policy {
	if operator {
		return v.OperatorPolicies()
	}
	return v.Policies()
}

func (s *Server) listPolicies(w http.ResponseWriter, r *http.Request, operator bool) {
	vhosts, ok := s.visibleVHosts(r)
	if !ok {
		notFound(w)
		return
	}
	out := []map[string]any{}
	for _, v := range vhosts {
		for _, p := range vhostPolicies(v, operator) {
			out = append(out, policyJSON(v.Name, p))
		}
	}
	writeList(w, r, out)
}

func (s *Server) getPolicy(w http.ResponseWriter, r *http.Request, operator bool) {
	if v, ok := s.Broker.VHost(r.PathValue("vhost")); ok {
		for _, p := range vhostPolicies(v, operator) {
			if p.Name == r.PathValue("name") {
				writeJSON(w, http.StatusOK, policyJSON(v.Name, p))
				return
			}
		}
	}
	notFound(w)
}

func policyJSON(vhost string, p broker.Policy) map[string]any {
	return map[string]any{
		"vhost": vhost, "name": p.Name, "pattern": p.Pattern,
		"apply-to": p.ApplyTo, "priority": p.Priority,
		"definition": nonNilTable(p.Definition),
	}
}

func (s *Server) putPolicy(w http.ResponseWriter, r *http.Request, operator bool) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFoundError(w, "vhost_not_found")
		return
	}
	var req struct {
		Pattern    string      `json:"pattern"`
		ApplyTo    string      `json:"apply-to"`
		Priority   int         `json:"priority"`
		Definition model.Table `json:"definition"`
	}
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	if reason := validatePolicy(req.Pattern, req.ApplyTo, req.Definition, operator); reason != "" {
		badRequest(w, "Validation failed\n\n"+reason+"\n")
		return
	}
	if !operator && s.Federation != nil {
		if reason := federation.ValidatePolicy(req.Definition); reason != "" {
			badRequest(w, "Validation failed\n\n"+reason+"\n")
			return
		}
	}
	name := r.PathValue("name")
	existed := false
	for _, p := range vhostPolicies(v, operator) {
		existed = existed || p.Name == name
	}
	p := broker.Policy{Name: name, Pattern: req.Pattern, ApplyTo: req.ApplyTo, Priority: req.Priority, Definition: normalizeTable(req.Definition)}
	set := v.SetPolicy
	if operator {
		set = v.SetOperatorPolicy
	}
	if err := set(p); err != nil {
		brokerError(w, err)
		return
	}
	applyTo := p.ApplyTo
	if applyTo == "" {
		applyTo = "all"
	}
	if operator {
		// RabbitMQ stores operator policies as runtime parameters.
		s.Broker.Emit("parameter.set", actor(r), model.Table{"component": "operator_policy", "name": p.Name, "vhost": v.Name})
	}
	s.Broker.Emit("policy.set", actor(r), model.Table{
		"name": p.Name, "vhost": v.Name, "pattern": p.Pattern, "apply-to": applyTo,
		"priority": int32(p.Priority), "definition": p.Definition,
	})
	if existed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) deletePolicy(w http.ResponseWriter, r *http.Request, operator bool) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFound(w)
		return
	}
	del := v.DeletePolicy
	if operator {
		del = v.DeleteOperatorPolicy
	}
	if err := del(r.PathValue("name")); err != nil {
		notFound(w)
		return
	}
	if operator {
		s.Broker.Emit("parameter.cleared", actor(r), model.Table{"component": "operator_policy", "name": r.PathValue("name"), "vhost": v.Name})
		s.Broker.Emit("operator.policy.cleared", actor(r), model.Table{"name": r.PathValue("name"), "vhost": v.Name})
	} else {
		s.Broker.Emit("policy.cleared", actor(r), model.Table{"name": r.PathValue("name"), "vhost": v.Name})
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleVHostChannels(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.Broker.VHost(r.PathValue("vhost")); !ok {
		notFound(w)
		return
	}
	s.writeClusterList(w, r, s.channels(r))
}

// handleMetrics serves the same RabbitMQ-style metrics as the Prometheus
// listener, for deployments that scraped the management port.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	s.writeMetrics(w, s.Config.PrometheusPerObject, "aggregated")
}
