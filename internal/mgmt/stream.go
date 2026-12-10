package mgmt

import (
	"fmt"
	"net/http"
	"slices"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/config"
)

// The /api/stream endpoints of RabbitMQ's rabbitmq_stream_management plugin:
// stream protocol connections, their publishers and their consumers. Like
// RabbitMQ, they exist only while the plugin is enabled.

func (s *Server) streamManagement() bool {
	return s.Config == nil || slices.Contains(s.Config.EnabledPlugins, config.PluginStreamManagement)
}

// streamOnly wraps a handler of the plugin.
func (s *Server) streamOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.streamManagement() {
			notFound(w)
			return
		}
		h(w, r)
	}
}

func (s *Server) registerStreamRoutes(rt *router, mgmt access) {
	const get, del = http.MethodGet, http.MethodDelete
	rt.handle(get, "stream/connections", mgmt, s.streamOnly(s.handleStreamConnections))
	rt.handle(get, "stream/connections/{vhost}", mgmt, s.streamOnly(s.handleStreamConnections))
	rt.handle(get, "stream/connections/{vhost}/{name}", mgmt, s.streamOnly(s.handleStreamConnectionGet))
	rt.handle(del, "stream/connections/{vhost}/{name}", mgmt, s.streamOnly(s.handleStreamConnectionDelete))
	rt.handle(get, "stream/connections/{vhost}/{name}/publishers", mgmt, s.streamOnly(s.handleStreamConnectionPublishers))
	rt.handle(get, "stream/connections/{vhost}/{name}/consumers", mgmt, s.streamOnly(s.handleStreamConnectionConsumers))
	rt.handle(get, "stream/publishers", mgmt, s.streamOnly(s.handleStreamPublishers))
	rt.handle(get, "stream/publishers/{vhost}", mgmt, s.streamOnly(s.handleStreamPublishers))
	rt.handle(get, "stream/publishers/{vhost}/{stream}", mgmt, s.streamOnly(s.handleStreamPublishers))
	rt.handle(get, "stream/consumers", mgmt, s.streamOnly(s.handleStreamConsumers))
	rt.handle(get, "stream/consumers/{vhost}", mgmt, s.streamOnly(s.handleStreamConsumers))
	rt.handle(get, "stream/consumers/{vhost}/{stream}", mgmt, s.streamOnly(s.handleStreamConsumers))
}

// streamConnections returns the visible stream protocol connections, of the
// request's vhost if it names one.
func (s *Server) streamConnections(r *http.Request) []broker.ConnectionInfo {
	var out []broker.ConnectionInfo
	for _, c := range s.visibleConnections(r) {
		if c.Protocol == "stream" {
			out = append(out, c)
		}
	}
	return out
}

func (s *Server) vhostExists(w http.ResponseWriter, r *http.Request) bool {
	if v := r.PathValue("vhost"); v != "" {
		if _, ok := s.Broker.VHost(v); !ok {
			notFound(w)
			return false
		}
	}
	return true
}

func (s *Server) handleStreamConnections(w http.ResponseWriter, r *http.Request) {
	if !s.vhostExists(w, r) {
		return
	}
	out := []map[string]any{}
	for _, c := range s.streamConnections(r) {
		out = append(out, s.connectionJSON(c))
	}
	writeList(w, r, out)
}

func (s *Server) findStreamConnection(r *http.Request) (broker.ConnectionInfo, bool) {
	for _, c := range s.streamConnections(r) {
		if c.Name() == r.PathValue("name") {
			return c, true
		}
	}
	return broker.ConnectionInfo{}, false
}

func (s *Server) handleStreamConnectionGet(w http.ResponseWriter, r *http.Request) {
	c, ok := s.findStreamConnection(r)
	if !ok {
		notFound(w)
		return
	}
	writeJSON(w, http.StatusOK, s.connectionJSON(c))
}

func (s *Server) handleStreamConnectionDelete(w http.ResponseWriter, r *http.Request) {
	c, ok := s.findStreamConnection(r)
	if !ok {
		notFound(w)
		return
	}
	if !s.Broker.CloseConnection(c.ID, r.Header.Get("X-Reason")) {
		badRequest(w, "connection cannot be closed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleStreamConnectionPublishers(w http.ResponseWriter, r *http.Request) {
	c, ok := s.findStreamConnection(r)
	if !ok {
		notFound(w)
		return
	}
	writeList(w, r, s.streamPublishersJSON([]broker.ConnectionInfo{c}, ""))
}

func (s *Server) handleStreamConnectionConsumers(w http.ResponseWriter, r *http.Request) {
	c, ok := s.findStreamConnection(r)
	if !ok {
		notFound(w)
		return
	}
	writeList(w, r, s.streamConsumersJSON([]broker.ConnectionInfo{c}, ""))
}

func (s *Server) handleStreamPublishers(w http.ResponseWriter, r *http.Request) {
	if !s.vhostExists(w, r) {
		return
	}
	writeList(w, r, s.streamPublishersJSON(s.streamConnections(r), r.PathValue("stream")))
}

func (s *Server) handleStreamConsumers(w http.ResponseWriter, r *http.Request) {
	if !s.vhostExists(w, r) {
		return
	}
	writeList(w, r, s.streamConsumersJSON(s.streamConnections(r), r.PathValue("stream")))
}

func (s *Server) streamConnectionDetails(c broker.ConnectionInfo) map[string]any {
	host, port := splitAddr(c.Remote)
	return map[string]any{"name": c.Name(), "node": s.node(), "peer_host": host, "peer_port": port, "user": c.User}
}

// streamPublishersJSON lists the publishers of connections, of one stream
// when stream is set.
func (s *Server) streamPublishersJSON(conns []broker.ConnectionInfo, stream string) []map[string]any {
	out := []map[string]any{}
	for _, c := range conns {
		if c.StreamClients == nil {
			continue
		}
		pubs, _ := c.StreamClients()
		for _, p := range pubs {
			if stream != "" && p.Stream != stream {
				continue
			}
			out = append(out, map[string]any{
				"connection_details": s.streamConnectionDetails(c),
				"publisher_id":       p.ID, "reference": p.Reference,
				"queue":     map[string]any{"name": p.Stream, "vhost": c.VHost},
				"published": p.Published, "confirmed": p.Confirmed, "errored": p.Errored,
			})
		}
	}
	return out
}

func activityStatus(sc broker.StreamConsumerInfo) string {
	switch {
	case !sc.SingleActive:
		return "up"
	case sc.Active:
		return "single_active"
	}
	return "waiting"
}

// streamConsumersJSON lists the subscriptions of connections, of one stream
// when stream is set.
func (s *Server) streamConsumersJSON(conns []broker.ConnectionInfo, stream string) []map[string]any {
	out := []map[string]any{}
	for _, c := range conns {
		if c.StreamClients == nil {
			continue
		}
		_, subs := c.StreamClients()
		for _, sc := range subs {
			if stream != "" && sc.Stream != stream {
				continue
			}
			props := map[string]any{}
			for k, v := range sc.Properties {
				props[k] = v
			}
			out = append(out, map[string]any{
				"connection_details": s.streamConnectionDetails(c),
				"subscription_id":    sc.ID,
				"queue":              map[string]any{"name": sc.Stream, "vhost": c.VHost},
				"offset":             sc.Offset, "offset_lag": sc.OffsetLag, "consumed": sc.Consumed,
				"credits": sc.Credits, "active": sc.Active, "activity_status": activityStatus(sc),
				"properties": props,
			})
		}
	}
	return out
}

// streamQueueConsumers returns the stream protocol subscriptions of a stream
// as the management API lists queue consumers, as RabbitMQ does.
func (s *Server) streamQueueConsumers(vhost, stream string) []map[string]any {
	out := []map[string]any{}
	for _, c := range s.Broker.Connections() {
		if c.Protocol != "stream" || c.VHost != vhost || c.StreamClients == nil {
			continue
		}
		_, subs := c.StreamClients()
		host, port := splitAddr(c.Remote)
		for _, sc := range subs {
			if sc.Stream != stream {
				continue
			}
			out = append(out, map[string]any{
				"arguments": map[string]any{},
				"channel_details": map[string]any{"connection_name": c.Name(), "name": "", "node": s.node(),
					"number": 0, "peer_host": host, "peer_port": port, "user": c.User},
				"ack_required": false, "active": sc.Active, "activity_status": activityStatus(sc),
				"consumer_tag": fmt.Sprintf("stream.subid-%d", sc.ID), "consumer_timeout": 1800000,
				"exclusive": false, "prefetch_count": 0,
				"queue": map[string]any{"name": stream, "vhost": vhost},
			})
		}
	}
	return out
}
