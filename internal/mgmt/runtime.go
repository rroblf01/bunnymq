package mgmt

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/sysinfo"
)

func (s *Server) node() string { return s.Config.NodeName }

// ---- message properties ----

// propertiesJSON renders message properties with RabbitMQ's snake_case names,
// omitting unset ones.
func propertiesJSON(p model.Properties) map[string]any {
	out := map[string]any{}
	set := func(k, v string) {
		if v != "" {
			out[k] = v
		}
	}
	set("content_type", p.ContentType)
	set("content_encoding", p.ContentEncoding)
	set("correlation_id", p.CorrelationID)
	set("reply_to", p.ReplyTo)
	set("expiration", p.Expiration)
	set("message_id", p.MessageID)
	set("type", p.Type)
	set("user_id", p.UserID)
	set("app_id", p.AppID)
	set("cluster_id", p.ClusterID)
	if len(p.Headers) > 0 {
		out["headers"] = p.Headers
	}
	if p.DeliveryMode != 0 {
		out["delivery_mode"] = p.DeliveryMode
	}
	if p.Priority != 0 {
		out["priority"] = p.Priority
	}
	if p.Timestamp != 0 {
		out["timestamp"] = p.Timestamp
	}
	return out
}

// propertiesOrEmptyList renders properties like RabbitMQ's get-messages, which
// answers an empty list (an empty Erlang proplist) when no property is set.
func propertiesOrEmptyList(p model.Properties) any {
	out := propertiesJSON(p)
	if len(out) == 0 {
		return []any{}
	}
	return out
}

func propertiesFromJSON(in map[string]any) (model.Properties, error) {
	var p model.Properties
	for k, raw := range in {
		v := normalizeValue(raw)
		str := func() (string, error) {
			s, ok := v.(string)
			if !ok {
				return "", fmt.Errorf("property %s must be a string", k)
			}
			return s, nil
		}
		num := func() (int64, error) {
			switch n := v.(type) {
			case int64:
				return n, nil
			case float64:
				return int64(n), nil
			case string:
				return strconv.ParseInt(n, 10, 64)
			}
			return 0, fmt.Errorf("property %s must be a number", k)
		}
		var err error
		switch k {
		case "content_type":
			p.ContentType, err = str()
		case "content_encoding":
			p.ContentEncoding, err = str()
		case "correlation_id":
			p.CorrelationID, err = str()
		case "reply_to":
			p.ReplyTo, err = str()
		case "expiration":
			p.Expiration, err = str()
		case "message_id":
			p.MessageID, err = str()
		case "type":
			p.Type, err = str()
		case "user_id":
			p.UserID, err = str()
		case "app_id":
			p.AppID, err = str()
		case "cluster_id":
			p.ClusterID, err = str()
		case "headers":
			t, ok := v.(model.Table)
			if !ok {
				return p, fmt.Errorf("headers must be an object")
			}
			p.Headers = t
		case "delivery_mode":
			var n int64
			n, err = num()
			p.DeliveryMode = uint8(n)
		case "priority":
			var n int64
			n, err = num()
			p.Priority = uint8(n)
		case "timestamp":
			p.Timestamp, err = num()
		default:
			return p, fmt.Errorf("unknown property %s", k)
		}
		if err != nil {
			return p, err
		}
	}
	return p, nil
}

// ---- connections, channels, consumers ----

func (s *Server) connectionJSON(c broker.ConnectionInfo) map[string]any {
	peerHost, peerPort := splitAddr(c.Remote)
	host, port := splitAddr(c.Local)
	out := map[string]any{
		"name": c.Name(), "node": s.node(), "user": c.User, "user_who_performed_action": c.User,
		"vhost": c.VHost, "protocol": c.Protocol, "channels": c.Channels, "state": c.State,
		"connected_at": c.Since.UnixMilli(), "type": connectionType(c), "auth_mechanism": "PLAIN",
		"peer_host": peerHost, "peer_port": peerPort, "host": host, "port": port,
		"ssl": c.TLS, "timeout": c.Heartbeat, "frame_max": c.FrameMax, "channel_max": c.ChannelMax,
		"client_properties": nonNilTable(c.ClientProperties),
		"details":           nonNilMap(c.Details),
	}
	var io broker.IOStats
	if c.Stats != nil {
		io = c.Stats()
	}
	key := "c/" + c.Name()
	out["recv_oct"], out["send_oct"], out["recv_cnt"], out["send_cnt"] = io.RecvOct, io.SendOct, io.RecvCnt, io.SendCnt
	out["recv_oct_details"] = s.detail(key+"/recv_oct", io.RecvOct)
	out["send_oct_details"] = s.detail(key+"/send_oct", io.SendOct)
	if name, ok := c.ClientProperties["connection_name"].(string); ok {
		out["user_provided_name"] = name
	}
	return out
}

func splitAddr(addr string) (string, int) {
	host, port, err := splitHostPort(addr)
	if err != nil {
		return addr, 0
	}
	return strings.Trim(host, "[]"), port
}

// visibleConnections returns the connections a user may see: all of them for
// administrators and monitoring users, otherwise only their own.
func (s *Server) visibleConnections(r *http.Request) []broker.ConnectionInfo {
	user := currentUser(r)
	all := s.seesAllConnections(user)
	vhost := r.PathValue("vhost")
	var out []broker.ConnectionInfo
	for _, c := range s.Broker.Connections() {
		if (all || c.User == user) && (vhost == "" || c.VHost == vhost) {
			out = append(out, c)
		}
	}
	return out
}

func (s *Server) handleConnections(w http.ResponseWriter, r *http.Request) {
	if v := r.PathValue("vhost"); v != "" {
		if _, ok := s.Broker.VHost(v); !ok {
			notFound(w)
			return
		}
	}
	out := []map[string]any{}
	for _, c := range s.visibleConnections(r) {
		out = append(out, s.connectionJSON(c))
	}
	s.writeClusterList(w, r, out)
}

func (s *Server) findConnection(r *http.Request) (broker.ConnectionInfo, bool) {
	name := r.PathValue("name")
	for _, c := range s.visibleConnections(r) {
		if c.Name() == name {
			return c, true
		}
	}
	return broker.ConnectionInfo{}, false
}

func (s *Server) handleConnectionGet(w http.ResponseWriter, r *http.Request) {
	c, ok := s.findConnection(r)
	if !ok {
		if !s.forwardToPeers(w, r) {
			notFound(w)
		}
		return
	}
	writeJSON(w, http.StatusOK, s.connectionJSON(c))
}

// handleConnectionDelete force-closes a connection; the X-Reason header, as
// in RabbitMQ, becomes the close reason the client sees.
func (s *Server) handleConnectionDelete(w http.ResponseWriter, r *http.Request) {
	c, ok := s.findConnection(r)
	if !ok {
		if !s.forwardToPeers(w, r) {
			notFound(w)
		}
		return
	}
	if !s.Broker.CloseConnection(c.ID, r.Header.Get("X-Reason")) {
		badRequest(w, "connection cannot be closed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func channelName(c broker.ConnectionInfo, n int) string {
	return fmt.Sprintf("%s (%d)", c.Name(), n)
}

func (s *Server) channelJSON(c broker.ConnectionInfo, ch broker.ChannelInfo) map[string]any {
	peerHost, peerPort := splitAddr(c.Remote)
	return map[string]any{
		"name": channelName(c, ch.Number), "number": ch.Number, "node": s.node(),
		"user": c.User, "vhost": c.VHost, "state": ch.State,
		"connection_details": map[string]any{"name": c.Name(), "peer_host": peerHost, "peer_port": peerPort},
		"prefetch_count":     ch.Prefetch, "global_prefetch_count": ch.GlobalPrefetch,
		"messages_unacknowledged": ch.Unacked, "messages_unconfirmed": 0,
		"messages_uncommitted": ch.UncommittedMessages, "acks_uncommitted": ch.UncommittedAcks,
		"consumer_count": ch.Consumers, "confirm": ch.Confirm, "transactional": ch.Transactional,
	}
}

func (s *Server) channels(r *http.Request) []map[string]any {
	out := []map[string]any{}
	for _, c := range s.visibleConnections(r) {
		if c.ChannelInfo == nil {
			continue
		}
		for _, ch := range c.ChannelInfo() {
			out = append(out, s.channelJSON(c, ch))
		}
	}
	return out
}

func (s *Server) handleChannels(w http.ResponseWriter, r *http.Request) {
	s.writeClusterList(w, r, s.channels(r))
}

func (s *Server) handleChannelGet(w http.ResponseWriter, r *http.Request) {
	for _, ch := range s.channels(r) {
		if ch["name"] == r.PathValue("name") {
			writeJSON(w, http.StatusOK, ch)
			return
		}
	}
	if !s.forwardToPeers(w, r) {
		notFound(w)
	}
}

func (s *Server) handleConnectionChannels(w http.ResponseWriter, r *http.Request) {
	c, ok := s.findConnection(r)
	if !ok {
		if !s.forwardToPeers(w, r) {
			notFound(w)
		}
		return
	}
	out := []map[string]any{}
	if c.ChannelInfo != nil {
		for _, ch := range c.ChannelInfo() {
			out = append(out, s.channelJSON(c, ch))
		}
	}
	writeList(w, r, out)
}

// consumerJSON renders a consumer. conns maps connection IDs to connections;
// when nil it is looked up on demand.
func (s *Server) consumerJSON(v *broker.VHost, q *broker.Queue, c *broker.Consumer, conns map[uint64]broker.ConnectionInfo) map[string]any {
	args := model.Table{}
	if c.Priority != 0 {
		args["x-priority"] = int64(c.Priority)
	}
	out := map[string]any{
		"consumer_tag": c.Tag, "queue": map[string]any{"name": q.Name, "vhost": v.Name},
		"ack_required": !c.NoAck, "exclusive": c.Exclusive, "prefetch_count": c.Prefetch,
		"active": true, "activity_status": "up", "arguments": args,
		"channel_details": map[string]any{},
	}
	if c.HasTimeout {
		args["x-consumer-timeout"] = c.Timeout.Milliseconds()
	}
	// Quorum queue consumers report the timeout that applies to them.
	if d, ok := q.ConsumerTimeout(c); ok {
		out["consumer_timeout"] = d.Milliseconds()
	}
	ref, ok := c.Sink.(broker.ChannelRef)
	if !ok {
		return out
	}
	connID, number := ref.ChannelRef()
	if conns == nil {
		conns = connectionsByID(s.Broker.Connections())
	}
	if conn, ok := conns[connID]; ok {
		peerHost, peerPort := splitAddr(conn.Remote)
		out["channel_details"] = map[string]any{
			"name": channelName(conn, number), "number": number, "node": s.node(),
			"connection_name": conn.Name(), "peer_host": peerHost, "peer_port": peerPort, "user": conn.User,
		}
	}
	return out
}

func connectionsByID(list []broker.ConnectionInfo) map[uint64]broker.ConnectionInfo {
	m := make(map[uint64]broker.ConnectionInfo, len(list))
	for _, c := range list {
		m[c.ID] = c
	}
	return m
}

func (s *Server) handleConsumers(w http.ResponseWriter, r *http.Request) {
	vhosts, ok := s.visibleVHosts(r)
	if !ok {
		notFound(w)
		return
	}
	conns := connectionsByID(s.Broker.Connections())
	out := []map[string]any{}
	for _, v := range vhosts {
		for _, q := range v.Queues() {
			for _, c := range q.Consumers() {
				out = append(out, s.consumerJSON(v, q, c, conns))
			}
		}
	}
	s.writeClusterList(w, r, out)
}

// ---- node, cluster and health ----

func (s *Server) nodeJSON() map[string]any {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	alarms := s.Broker.Alarms()
	memLimit, diskLimit := s.alarmLimits()
	return map[string]any{
		"name": s.node(), "type": "disc", "running": true, "being_drained": false,
		"mem_used": rss(&m), "mem_limit": memLimit, "mem_alarm": alarms.Has(broker.AlarmMemory),
		"disk_free_alarm": alarms.Has(broker.AlarmDisk), "disk_free": sysinfo.DiskFree(s.Config.DataDir),
		"disk_free_limit": diskLimit,
		"fd_used":         0, "fd_total": 1048576, "sockets_used": len(s.Broker.Connections()), "sockets_total": 943629,
		"proc_used": runtime.NumGoroutine(), "proc_total": 1048576,
		"processors": runtime.NumCPU(), "run_queue": 0,
		"uptime":           time.Since(s.Broker.Stats().Started).Milliseconds(),
		"rates_mode":       "basic",
		"applications":     []map[string]any{{"name": "rabbit", "description": "BunnyMQ", "version": s.Version}},
		"enabled_plugins":  nonNilStrings(s.Config.EnabledPlugins),
		"partitions":       []any{},
		"exchange_types":   s.exchangeTypes(),
		"versions":         map[string]any{"rabbitmq": s.Version, "erlang": "none", "go": runtime.Version()},
		"os":               map[string]any{"name": runtime.GOOS, "arch": runtime.GOARCH},
		"rabbitmq_version": s.Version, "erlang_version": "none", "erlang_full_version": "none (BunnyMQ is written in Go)",
		"crypto_lib_version": "Go " + runtime.Version(), "os_pid": strconv.Itoa(os.Getpid()),
		"mem_calculation_strategy": "rss", "db_dir": s.Config.DataDir, "net_ticktime": 60,
		"config_files": []string{}, "log_files": []string{"<stdout>"}, "cluster_links": s.clusterLinks(),
		"contexts": s.contexts(),
		"auth_mechanisms": []map[string]any{
			{"name": "PLAIN", "description": "SASL PLAIN authentication mechanism", "enabled": true},
			{"name": "AMQPLAIN", "description": "QPid AMQPLAIN mechanism", "enabled": true},
		},
	}
}

func rss(m *runtime.MemStats) uint64 {
	if v := sysinfo.ResidentMemory(); v > 0 {
		return v
	}
	return m.Sys
}

func (s *Server) handleNodes(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.clusterNodes(r))
}

func (s *Server) handleNodeGet(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("node") != s.node() {
		if !isLocal(r) {
			for _, n := range s.clusterNodes(r) {
				if n["name"] == r.PathValue("node") {
					writeJSON(w, http.StatusOK, n)
					return
				}
			}
		}
		notFound(w)
		return
	}
	writeJSON(w, http.StatusOK, s.nodeJSON())
}

func (s *Server) handleNodeMemory(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("node") != s.node() {
		if !s.forwardToNode(w, r, r.PathValue("node")) {
			notFound(w)
		}
		return
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	writeJSON(w, http.StatusOK, map[string]any{"memory": map[string]any{
		"total":       map[string]any{"rss": m.Sys, "allocated": m.HeapAlloc, "erlang": m.Sys},
		"queue_procs": 0, "connection_readers": 0, "other_proc": m.StackInuse,
		"binary": m.HeapAlloc, "allocated_unused": m.HeapIdle - m.HeapReleased,
	}})
}

func (s *Server) handleClusterNameGet(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"name": s.Broker.ClusterName()})
}

func (s *Server) handleClusterNamePut(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name string `json:"name"`
	}
	if err := readBody(r, &req); err != nil || req.Name == "" {
		badRequest(w, "name is required")
		return
	}
	if err := s.Broker.SetClusterName(req.Name); err != nil {
		badRequest(w, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func healthOK(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func healthFailed(w http.ResponseWriter, reason string, extra map[string]any) {
	out := map[string]any{"status": "failed", "reason": reason}
	for k, v := range extra {
		out[k] = v
	}
	writeJSON(w, http.StatusServiceUnavailable, out)
}

func (s *Server) handleHealthOK(w http.ResponseWriter, r *http.Request) { healthOK(w) }

// handleAlarmsCheck answers the alarm health checks: 503 with the alarms in
// effect, as RabbitMQ.
func (s *Server) handleAlarmsCheck(reason string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		resources := s.Broker.Alarms().Resources()
		if len(resources) == 0 {
			healthOK(w)
			return
		}
		alarms := make([]map[string]any, 0, len(resources))
		for _, res := range resources {
			alarms = append(alarms, map[string]any{"node": s.node(), "resource": res})
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "failed", "reason": reason, "alarms": alarms})
	}
}

// alarmLimits returns the memory and free disk thresholds the alarm monitor
// uses, or RabbitMQ's defaults when it is not running.
func (s *Server) alarmLimits() (memory, disk uint64) {
	alarms := s.Broker.Alarms()
	if !alarms.Monitored() {
		return sysinfo.MemoryLimit(), 50_000_000
	}
	return alarms.Limits()
}

// handleCLIAlarmLimits changes the alarm thresholds for
// rabbitmqctl set_vm_memory_high_watermark and set_disk_free_limit.
func (s *Server) handleCLIAlarmLimits(w http.ResponseWriter, r *http.Request) {
	var body struct {
		MemoryRelative *float64 `json:"memory_relative"`
		MemoryAbsolute *uint64  `json:"memory_absolute"`
		DiskRelative   *float64 `json:"disk_relative"`
		DiskAbsolute   *uint64  `json:"disk_absolute"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		badRequest(w, err.Error())
		return
	}
	alarms := s.Broker.Alarms()
	memory, disk := alarms.Limits()
	total := sysinfo.TotalMemory()
	s.watermarkMu.Lock()
	switch {
	case body.MemoryAbsolute != nil:
		memory = *body.MemoryAbsolute
		s.watermark = map[string]any{"absolute": *body.MemoryAbsolute}
	case body.MemoryRelative != nil:
		memory = uint64(float64(total) * *body.MemoryRelative)
		s.watermark = map[string]any{"relative": *body.MemoryRelative}
	}
	s.watermarkMu.Unlock()
	switch {
	case body.DiskAbsolute != nil:
		disk = *body.DiskAbsolute
	case body.DiskRelative != nil:
		disk = uint64(float64(total) * *body.DiskRelative)
	}
	alarms.SetLimits(memory, disk)
	w.WriteHeader(http.StatusNoContent)
}

// handleCLIWatermark reports the memory high watermark setting for
// rabbitmqctl status.
func (s *Server) handleCLIWatermark(w http.ResponseWriter, r *http.Request) {
	s.watermarkMu.Lock()
	setting := s.watermark
	s.watermarkMu.Unlock()
	if setting == nil {
		setting = map[string]any{"relative": s.Config.MemoryHighWatermark}
		if s.Config.MemoryHighWatermarkAbsolute > 0 {
			setting = map[string]any{"absolute": s.Config.MemoryHighWatermarkAbsolute}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"vm_memory_high_watermark": setting})
}

func boolGauge(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (s *Server) handlePortListener(w http.ResponseWriter, r *http.Request) {
	port, err := strconv.Atoi(r.PathValue("port"))
	if err != nil {
		badRequest(w, "invalid port")
		return
	}
	ports := []int{}
	for _, l := range s.listeners() {
		p, _ := l["port"].(int)
		if p == port {
			writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "port": port})
			return
		}
		ports = append(ports, p)
	}
	healthFailed(w, fmt.Sprintf("No active listener on port %d", port), map[string]any{"missing": port, "ports": ports})
}

func (s *Server) handleProtocolListener(w http.ResponseWriter, r *http.Request) {
	want := normalizeProtocol(r.PathValue("protocol"))
	protocols := []string{}
	for _, l := range s.listeners() {
		p, _ := l["protocol"].(string)
		if normalizeProtocol(p) == want {
			writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "protocol": r.PathValue("protocol")})
			return
		}
		protocols = append(protocols, p)
	}
	healthFailed(w, "No active listener", map[string]any{"missing": []string{r.PathValue("protocol")}, "protocols": protocols})
}

func normalizeProtocol(p string) string {
	p = strings.ToLower(p)
	switch p {
	case "amqp091", "amqp0-9-1", "amqp0.9.1", "amqp":
		return "amqp"
	case "amqps", "amqp/ssl":
		return "amqp/ssl"
	case "https", "http/ssl":
		return "https"
	case "management", "http":
		return "http"
	}
	return p
}

func (s *Server) handleVirtualHostsHealth(w http.ResponseWriter, r *http.Request) {
	healthOK(w)
}

// handleAliveness declares a queue, publishes a message and fetches it back,
// like RabbitMQ's /api/aliveness-test/{vhost}.
func (s *Server) handleAliveness(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFound(w)
		return
	}
	const name = "aliveness-test"
	if _, err := v.DeclareQueue(name, false, false, false, false, nil, ""); err != nil {
		healthFailed(w, err.Text, nil)
		return
	}
	if _, err := v.Publish("", name, &model.Message{RoutingKey: name, Body: []byte("test_message")}); err != nil {
		healthFailed(w, err.Text, nil)
		return
	}
	q, _ := v.Queue(name)
	got, _ := q.GetMessages(1, false)
	if len(got) == 0 || string(got[0].Message.Body) != "test_message" {
		healthFailed(w, "aliveness test message was not delivered", nil)
		return
	}
	healthOK(w)
}

// ---- features BunnyMQ accepts but does not implement ----

var featureFlags = []string{
	"classic_mirrored_queue_version", "classic_queue_type_delivery_support", "direct_exchange_routing_v2",
	"drop_unroutable_metric", "empty_basic_get_metric", "feature_flags_v2", "implicit_default_bindings",
	"listener_records_in_ets", "maintenance_mode_status", "message_containers", "quorum_queue",
	"restart_streams", "stream_queue", "tracking_records_in_ets", "user_limits", "virtual_host_metadata",
}

func (s *Server) handleFeatureFlags(w http.ResponseWriter, r *http.Request) {
	out := make([]map[string]any, 0, len(featureFlags))
	for _, name := range featureFlags {
		out = append(out, map[string]any{
			"name": name, "desc": "", "doc_url": "", "state": "enabled",
			"stability": "stable", "provided_by": "rabbit",
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleFeatureFlagEnable(w http.ResponseWriter, r *http.Request) {
	for _, name := range featureFlags {
		if name == r.PathValue("name") {
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	badRequest(w, "unknown feature flag "+r.PathValue("name"))
}

// deprecatedFeature is an entry of RabbitMQ 4.3's deprecated features. The
// phase is RabbitMQ's; the state says what BunnyMQ does, which for global
// QoS, transient non-exclusive queues and the queue master locator is to
// allow them (RabbitMQ 4.3 denies them by default).
type deprecatedFeature struct {
	name, phase, docURL, provider string
	permitted                     func(s *Server) bool
}

var deprecatedFeatures = []deprecatedFeature{
	{"queue_master_locator", "denied_by_default", "", "rabbit", func(*Server) bool { return true }},
	{"global_qos", "denied_by_default", "https://blog.rabbitmq.com/posts/2021/08/4.0-deprecation-announcements/#removal-of-global-qos", "rabbit", func(*Server) bool { return true }},
	{"transient_nonexcl_queues", "denied_by_default", "https://blog.rabbitmq.com/posts/2021/08/4.0-deprecation-announcements/#removal-of-transient-non-exclusive-queues", "rabbit", func(*Server) bool { return true }},
	{"amqp_filter_set_bug", "denied_by_default", "https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-filter-set", "rabbit", func(*Server) bool { return false }},
	{"amqp_address_v1", "denied_by_default", "https://www.rabbitmq.com/docs/amqp#addresses", "rabbit", func(s *Server) bool { return s.Config != nil && s.Config.PermitAMQPAddressV1 }},
	{"management_metrics_collection", "permitted_by_default", "https://blog.rabbitmq.com/posts/2021/08/4.0-deprecation-announcements/#disable-metrics-delivery-via-the-management-api--ui", "rabbitmq_management_agent", func(*Server) bool { return true }},
	{"classic_queue_mirroring", "removed", "https://blog.rabbitmq.com/posts/2021/08/4.0-deprecation-announcements/#removal-of-classic-queue-mirroring", "rabbit", func(*Server) bool { return false }},
	{"ram_node_type", "removed", "https://blog.rabbitmq.com/posts/2021/08/4.0-deprecation-announcements/#removal-of-ram-nodes", "rabbit", func(*Server) bool { return false }},
}

func (s *Server) deprecatedFeatureJSON(f deprecatedFeature) map[string]any {
	state := "denied"
	if f.permitted(s) {
		state = "permitted"
	}
	return map[string]any{"name": f.name, "state": state, "desc": "", "deprecation_phase": f.phase,
		"doc_url": f.docURL, "provided_by": f.provider}
}

func (s *Server) handleDeprecatedFeatures(w http.ResponseWriter, r *http.Request) {
	out := make([]map[string]any, 0, len(deprecatedFeatures))
	for _, f := range deprecatedFeatures {
		out = append(out, s.deprecatedFeatureJSON(f))
	}
	writeJSON(w, http.StatusOK, out)
}

// handleDeprecatedFeaturesUsed lists the deprecated features in use: BunnyMQ
// tracks transient non-exclusive queues.
func (s *Server) handleDeprecatedFeaturesUsed(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	used := false
	for _, v := range s.Broker.VHosts() {
		for _, q := range v.Queues() {
			used = used || (!q.Durable && !q.Exclusive)
		}
	}
	if used {
		for _, f := range deprecatedFeatures {
			if f.name == "transient_nonexcl_queues" {
				out = append(out, s.deprecatedFeatureJSON(f))
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func emptyList(w http.ResponseWriter, r *http.Request) { writeJSON(w, http.StatusOK, []any{}) }

func notFoundHandler(w http.ResponseWriter, r *http.Request) { notFound(w) }

// unsupported answers writes to features BunnyMQ does not implement with a
// clear 400 instead of silently pretending to apply them.
func unsupported(feature string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		badRequest(w, feature+" are not supported by BunnyMQ")
	}
}

func (s *Server) handleAuth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"oauth_enabled": false, "oauth_client_id": "", "oauth_provider_url": ""})
}

func (s *Server) handleGlobalParameters(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, []map[string]any{{"name": "cluster_name", "value": s.Broker.ClusterName()}})
}

func (s *Server) handleGlobalParameterGet(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("name") != "cluster_name" {
		notFound(w)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"name": "cluster_name", "value": s.Broker.ClusterName()})
}

func (s *Server) handleGlobalParameterPut(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("name") != "cluster_name" {
		badRequest(w, "global parameter "+r.PathValue("name")+" is not supported by BunnyMQ")
		return
	}
	var req struct {
		Value json.RawMessage `json:"value"`
	}
	var name string
	if err := readBody(r, &req); err != nil || json.Unmarshal(req.Value, &name) != nil || name == "" {
		badRequest(w, "value must be a non-empty string")
		return
	}
	if err := s.Broker.SetClusterName(name); err != nil {
		badRequest(w, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleExtensions(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, []any{})
}

func connectionType(c broker.ConnectionInfo) string {
	if c.Direct {
		return "direct"
	}
	return "network"
}
