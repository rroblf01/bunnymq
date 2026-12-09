package mgmt

import (
	"fmt"
	"io"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/sysinfo"
)

// PrometheusHandler serves RabbitMQ-compatible metrics, as the
// rabbitmq_prometheus plugin does on port 15692:
//
//   - /metrics: aggregated metrics (per object when per-object mode is on)
//   - /metrics/per-object: metrics labelled per queue
//   - /metrics/detailed: the families requested with ?family=, optionally
//     limited to ?vhost=, with the rabbitmq_detailed_ prefix
//
// Like RabbitMQ, the endpoint needs no authentication.
func (s *Server) PrometheusHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		s.writeMetrics(w, s.Config.PrometheusPerObject, "aggregated")
	})
	mux.HandleFunc("GET /metrics/per-object", func(w http.ResponseWriter, r *http.Request) {
		s.writeMetrics(w, true, "per-object")
	})
	mux.HandleFunc("GET /metrics/detailed", s.handleDetailedMetrics)
	mux.HandleFunc("GET /metrics/memory-breakdown", func(w http.ResponseWriter, r *http.Request) {
		m := newMetricWriter(w)
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		m.family("rabbitmq_memory_binary_bytes", "gauge", "Memory used by message bodies")
		m.sample("rabbitmq_memory_binary_bytes", "", ms.HeapAlloc)
		m.family("rabbitmq_memory_other_proc_bytes", "gauge", "Memory used by other processes")
		m.sample("rabbitmq_memory_other_proc_bytes", "", ms.StackInuse)
		m.flush()
	})
	return mux
}

// metricWriter buffers the Prometheus text exposition format.
type metricWriter struct {
	w io.Writer
	b strings.Builder
}

func newMetricWriter(w http.ResponseWriter) *metricWriter {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	return &metricWriter{w: w}
}

func (m *metricWriter) family(name, typ, help string) {
	fmt.Fprintf(&m.b, "# TYPE %s %s\n# HELP %s %s\n", name, typ, name, help)
}

func (m *metricWriter) sample(name, labels string, v any) {
	if labels != "" {
		labels = "{" + labels + "}"
	}
	switch x := v.(type) {
	case float64:
		fmt.Fprintf(&m.b, "%s%s %s\n", name, labels, strconv.FormatFloat(x, 'g', -1, 64))
	default:
		fmt.Fprintf(&m.b, "%s%s %v\n", name, labels, x)
	}
}

func (m *metricWriter) metric(name, typ, help string, v any) {
	m.family(name, typ, help)
	m.sample(name, "", v)
}

func (m *metricWriter) flush() { _, _ = io.WriteString(m.w, m.b.String()) }

// label renders name="value" with Prometheus escaping.
func label(name, value string) string {
	value = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(value)
	return name + `="` + value + `"`
}

type queueSample struct {
	vhost, name string
	info        broker.QueueInfo
}

func (s *Server) queueSamples(vhost string) []queueSample {
	var out []queueSample
	for _, v := range s.Broker.VHosts() {
		if vhost != "" && v.Name != vhost {
			continue
		}
		for _, q := range v.Queues() {
			out = append(out, queueSample{vhost: v.Name, name: q.Name, info: q.Info()})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].vhost != out[j].vhost {
			return out[i].vhost < out[j].vhost
		}
		return out[i].name < out[j].name
	})
	return out
}

type queueMetric struct {
	name, typ, help string
	value           func(broker.QueueInfo) any
}

var queueMetrics = []queueMetric{
	{"queue_messages_ready", "gauge", "Messages ready to be delivered to consumers", func(i broker.QueueInfo) any { return i.Ready }},
	{"queue_messages_unacked", "gauge", "Messages delivered to consumers but not yet acknowledged", func(i broker.QueueInfo) any { return i.Unacked }},
	{"queue_messages", "gauge", "Sum of ready and unacknowledged messages", func(i broker.QueueInfo) any { return i.Ready + i.Unacked }},
	{"queue_messages_ready_bytes", "gauge", "Size in bytes of ready messages", func(i broker.QueueInfo) any { return i.ReadyBytes }},
	{"queue_messages_unacked_bytes", "gauge", "Size in bytes of all unacknowledged messages", func(i broker.QueueInfo) any { return i.UnackedBytes }},
	{"queue_messages_bytes", "gauge", "Size in bytes of ready and unacknowledged messages", func(i broker.QueueInfo) any { return i.ReadyBytes + i.UnackedBytes }},
	{"queue_messages_ram", "gauge", "Ready and unacknowledged messages stored in memory", func(i broker.QueueInfo) any { return i.ReadyRAM + i.Unacked }},
	{"queue_messages_ram_bytes", "gauge", "Size of ready and unacknowledged messages stored in memory", func(i broker.QueueInfo) any { return i.ReadyRAMBytes + i.UnackedBytes }},
	{"queue_messages_paged_out", "gauge", "Messages paged out to disk", func(i broker.QueueInfo) any { return i.Paged }},
	{"queue_messages_paged_out_bytes", "gauge", "Size in bytes of messages paged out to disk", func(i broker.QueueInfo) any { return i.PagedBytes }},
	{"queue_consumers", "gauge", "Consumers on a queue", func(i broker.QueueInfo) any { return i.Consumers }},
	{"queue_messages_published_total", "counter", "Total number of messages published to queues", func(i broker.QueueInfo) any { return i.Stats.Publish }},
	{"queue_messages_delivered_total", "counter", "Total number of messages delivered to consumers", func(i broker.QueueInfo) any { return i.Stats.Deliver }},
	{"queue_messages_redelivered_total", "counter", "Total number of messages redelivered to consumers", func(i broker.QueueInfo) any { return i.Stats.Redeliver }},
	{"queue_messages_acked_total", "counter", "Total number of messages acknowledged by consumers on a queue", func(i broker.QueueInfo) any { return i.Stats.Ack }},
}

// writeQueueMetrics writes the queue families, one sample per queue when
// perObject is set and a single aggregated sample otherwise.
func writeQueueMetrics(m *metricWriter, prefix string, samples []queueSample, perObject bool, only map[string]bool) {
	for _, qm := range queueMetrics {
		if only != nil && !only[qm.name] {
			continue
		}
		name := prefix + qm.name
		m.family(name, qm.typ, qm.help)
		if perObject {
			for _, qs := range samples {
				m.sample(name, label("vhost", qs.vhost)+","+label("queue", qs.name), qm.value(qs.info))
			}
			continue
		}
		var total float64
		for _, qs := range samples {
			n, _ := number(qm.value(qs.info))
			total += n
		}
		m.sample(name, "", total)
	}
}

func (s *Server) writeMetrics(w http.ResponseWriter, perObject bool, endpoint string) {
	b := s.Broker
	st := b.Stats()
	m := newMetricWriter(w)
	conns := b.Connections()
	channels, consumers := 0, 0
	for _, c := range conns {
		channels += c.Channels
	}
	samples := s.queueSamples("")
	for _, qs := range samples {
		consumers += qs.info.Consumers
	}

	s.writeIdentity(m, endpoint)
	m.family("rabbitmq_build_info", "gauge", "RabbitMQ & Erlang/OTP version info")
	m.sample("rabbitmq_build_info", label("rabbitmq_version", s.Version)+","+label("prometheus_plugin_version", s.Version)+","+
		label("prometheus_client_version", "none")+","+label("erlang_version", "none")+","+label("go_version", runtime.Version()), 1)

	m.metric("rabbitmq_connections", "gauge", "Connections currently open", len(conns))
	m.metric("rabbitmq_connections_opened_total", "counter", "Total number of connections opened", st.ConnectionsOpened.Load())
	m.metric("rabbitmq_connections_closed_total", "counter", "Total number of connections closed or terminated", st.ConnectionsClosed.Load())
	m.metric("rabbitmq_channels", "gauge", "Channels currently open", channels)
	m.metric("rabbitmq_channel_consumers", "gauge", "Consumers on a channel", consumers)
	m.metric("rabbitmq_channels_opened_total", "counter", "Total number of channels opened", st.ChannelsOpened.Load())
	m.metric("rabbitmq_channels_closed_total", "counter", "Total number of channels closed", st.ChannelsClosed.Load())
	m.metric("rabbitmq_consumers", "gauge", "Consumers currently connected", consumers)
	m.metric("rabbitmq_queues", "gauge", "Queues available", len(samples))
	m.metric("rabbitmq_queues_declared_total", "counter", "Total number of queues declared", st.QueuesDeclared.Load())
	m.metric("rabbitmq_queues_created_total", "counter", "Total number of queues created", st.QueuesCreated.Load())
	m.metric("rabbitmq_queues_deleted_total", "counter", "Total number of queues deleted", st.QueuesDeleted.Load())

	writeQueueMetrics(m, "rabbitmq_", samples, perObject, nil)

	published, delivered, acked := st.Published.Load(), st.Delivered.Load(), st.Acked.Load()
	unroutable, returned := st.Unroutable.Load(), st.Returned.Load()
	dropped := uint64(0)
	if unroutable > returned {
		dropped = unroutable - returned
	}
	m.metric("rabbitmq_channel_messages_published_total", "counter", "Total number of messages published into an exchange on a channel", published)
	m.metric("rabbitmq_channel_messages_confirmed_total", "counter", "Total number of messages published into an exchange and confirmed on the channel", st.Confirmed.Load())
	m.metric("rabbitmq_channel_messages_unroutable_returned_total", "counter", "Total number of messages published as mandatory into an exchange and returned to the publisher as unroutable", returned)
	m.metric("rabbitmq_channel_messages_unroutable_dropped_total", "counter", "Total number of messages published as non-mandatory into an exchange and dropped as unroutable", dropped)
	m.metric("rabbitmq_channel_messages_delivered_total", "counter", "Total number of messages delivered to consumers", delivered)
	m.metric("rabbitmq_channel_messages_redelivered_total", "counter", "Total number of messages redelivered to consumers", st.Redelivered.Load())
	m.metric("rabbitmq_channel_messages_acked_total", "counter", "Total number of messages acknowledged by consumers", acked)
	m.metric("rabbitmq_channel_get_total", "counter", "Total number of messages fetched with basic.get", st.Gets.Load())
	m.metric("rabbitmq_channel_get_empty_total", "counter", "Total number of times basic.get operations fetched no message", st.GetEmpty.Load())

	m.metric("rabbitmq_global_messages_received_total", "counter", "Total number of messages received from publishers", published)
	m.metric("rabbitmq_global_messages_routed_total", "counter", "Total number of messages routed to queues or streams", st.Routed.Load())
	m.metric("rabbitmq_global_messages_unroutable_dropped_total", "counter", "Total number of messages published as non-mandatory into an exchange and dropped as unroutable", dropped)
	m.metric("rabbitmq_global_messages_unroutable_returned_total", "counter", "Total number of messages published as mandatory into an exchange and returned to the publisher as unroutable", returned)
	m.metric("rabbitmq_global_messages_confirmed_total", "counter", "Total number of messages confirmed to publishers", st.Confirmed.Load())
	m.metric("rabbitmq_global_messages_delivered_total", "counter", "Total number of messages delivered to consumers", delivered)
	m.metric("rabbitmq_global_messages_redelivered_total", "counter", "Total number of messages redelivered to consumers", st.Redelivered.Load())
	m.metric("rabbitmq_global_messages_acknowledged_total", "counter", "Total number of messages acknowledged by consumers", acked)
	m.metric("rabbitmq_global_messages_get_empty_total", "counter", "Total number of times basic.get operations fetched no message", st.GetEmpty.Load())
	m.metric("rabbitmq_global_consumers", "gauge", "Current number of consumers", consumers)
	m.metric("rabbitmq_global_publishers", "gauge", "Current number of publishers", 0)
	dl := label("queue_type", "rabbit_classic_queue") + "," + label("dead_letter_strategy", "at_most_once")
	for _, d := range []struct {
		name, help string
		v          uint64
	}{
		{"expired", "Total number of messages dead-lettered due to message TTL exceeded", st.DeadLetteredExpired.Load()},
		{"maxlen", "Total number of messages dead-lettered due to overflow drop-head or reject-publish-dlx", st.DeadLetteredMaxlen.Load()},
		{"rejected", "Total number of messages dead-lettered due to basic.reject or basic.nack", st.DeadLetteredRejected.Load()},
		{"delivery_limit", "Total number of messages dead-lettered due to delivery-limit exceeded", st.DeadLetteredDeliveryLimit.Load()},
	} {
		name := "rabbitmq_global_messages_dead_lettered_" + d.name + "_total"
		m.family(name, "counter", d.help)
		m.sample(name, dl, d.v)
	}

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rssBytes := rss(&ms)
	memLimit, diskLimit := s.alarmLimits()
	alarms := s.Broker.Alarms()
	m.metric("rabbitmq_process_resident_memory_bytes", "gauge", "Memory used in bytes", rssBytes)
	m.metric("rabbitmq_resident_memory_limit_bytes", "gauge", "Memory high watermark in bytes", memLimit)
	m.metric("rabbitmq_disk_space_available_bytes", "gauge", "Disk space available in bytes", sysinfo.DiskFree(s.Config.DataDir))
	m.metric("rabbitmq_disk_space_available_limit_bytes", "gauge", "Free disk space low watermark in bytes", diskLimit)
	m.metric("rabbitmq_process_open_fds", "gauge", "Open file descriptors", sysinfo.OpenFDs())
	m.metric("rabbitmq_process_max_fds", "gauge", "Open file descriptors limit", sysinfo.MaxFDs())
	m.metric("rabbitmq_alarms_memory_used_watermark", "gauge", "is 1 if VM memory watermark alarm is in effect", boolGauge(alarms.Has(broker.AlarmMemory)))
	m.metric("rabbitmq_alarms_free_disk_space_watermark", "gauge", "is 1 if free disk space watermark alarm is in effect", boolGauge(alarms.Has(broker.AlarmDisk)))
	m.metric("rabbitmq_erlang_uptime_seconds", "gauge", "Node uptime", time.Since(st.Started).Seconds())
	m.metric("bunnymq_goroutines", "gauge", "Goroutines running in the BunnyMQ process", runtime.NumGoroutine())
	m.flush()
}

func (s *Server) writeIdentity(m *metricWriter, endpoint string) {
	m.family("rabbitmq_identity_info", "gauge", "RabbitMQ node & cluster identity info")
	m.sample("rabbitmq_identity_info", label("rabbitmq_node", s.node())+","+label("rabbitmq_cluster", s.Broker.ClusterName())+","+
		label("rabbitmq_cluster_permanent_id", "rabbitmq-cluster-id-"+s.Broker.ClusterName())+","+label("rabbitmq_endpoint", endpoint), 1)
}

// detailedFamilies maps the queue families of /metrics/detailed to the
// metrics they contain.
var detailedFamilies = map[string][]string{
	"queue_coarse_metrics": {"queue_messages_ready", "queue_messages_unacked", "queue_messages"},
	"queue_consumer_count": {"queue_consumers"},
	"queue_metrics": {"queue_messages_ready_bytes", "queue_messages_unacked_bytes", "queue_messages_bytes",
		"queue_messages_ram", "queue_messages_ram_bytes", "queue_messages_paged_out", "queue_messages_paged_out_bytes"},
}

func (s *Server) handleDetailedMetrics(w http.ResponseWriter, r *http.Request) {
	m := newMetricWriter(w)
	s.writeIdentity(m, "detailed")
	q := r.URL.Query()
	only := map[string]bool{}
	for _, fam := range q["family"] {
		for _, name := range detailedFamilies[fam] {
			only[name] = true
		}
	}
	if len(only) > 0 {
		samples := s.queueSamples("")
		if vhosts := q["vhost"]; len(vhosts) > 0 {
			allowed := map[string]bool{}
			for _, v := range vhosts {
				allowed[v] = true
			}
			filtered := samples[:0]
			for _, qs := range samples {
				if allowed[qs.vhost] {
					filtered = append(filtered, qs)
				}
			}
			samples = filtered
		}
		writeQueueMetrics(m, "rabbitmq_detailed_", samples, true, only)
	}
	m.flush()
}
