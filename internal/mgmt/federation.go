package mgmt

import (
	"net/http"
	"slices"
	"time"

	"github.com/rroblf01/bunnymq/internal/config"
)

// The federation management plugin's /api/federation-links.

func (s *Server) federationRoutes(rt *router) {
	const get, del = http.MethodGet, http.MethodDelete
	rt.handle(get, "federation-links", accessMonitoring, s.federationOnly(s.handleFederationLinks(false)))
	rt.handle(get, "federation-links/state/down", accessMonitoring, s.federationOnly(s.handleFederationLinks(true)))
	rt.handle(get, "federation-links/{vhost}", accessMonitoring, s.federationOnly(s.handleFederationLinks(false)))
	rt.handle(get, "federation-links/{vhost}/state/down", accessMonitoring, s.federationOnly(s.handleFederationLinks(true)))
	rt.handle(del, "federation-links/vhost/{vhost}/{id}/{node}/restart", accessPolicymaker, s.federationOnly(s.handleFederationRestart))
}

func (s *Server) federationOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// rabbitmqctl's federation commands need only rabbitmq_federation.
		cli := currentUser(r) == CLIUser
		if s.Federation == nil || !cli && s.Config != nil && !slices.Contains(s.Config.EnabledPlugins, config.PluginFederationManagement) {
			notFound(w)
			return
		}
		h(w, r)
	}
}

func (s *Server) handleFederationLinks(onlyDown bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vhosts, ok := s.visibleVHosts(r)
		if !ok {
			notFoundError(w, "Not Found")
			return
		}
		visible := map[string]bool{}
		for _, v := range vhosts {
			visible[v.Name] = true
		}
		out := []map[string]any{}
		for _, st := range s.Federation.Status(s.node(), onlyDown) {
			if vh, _ := st["vhost"].(string); visible[vh] {
				if ch := s.federationLocalChannel(r, st); ch != nil {
					st["local_channel"] = ch
				}
				out = append(out, st)
			}
		}
		writeList(w, r, out)
	}
}

// federationLocalChannel is the channel of a running link's local
// connection, as rabbit_federation_mgmt adds it.
func (s *Server) federationLocalChannel(r *http.Request, st map[string]any) map[string]any {
	conn, _ := st["local_connection"].(string)
	if conn == "" {
		return nil
	}
	for _, ch := range s.channels(r) {
		d, ok := ch["connection_details"].(map[string]any)
		if !ok || d["name"] != conn {
			continue
		}
		// The channel record as the management database holds it, which
		// differs a little from /api/channels.
		delete(ch, "global_prefetch_count")
		d["peer_host"], d["peer_port"] = "undefined", "undefined"
		ch["cached_segments"], ch["pending_raft_commands"], ch["reductions"] = 0, 0, 0
		ch["reductions_details"] = map[string]any{"rate": 0.0}
		ch["garbage_collection"] = map[string]any{"fullsweep_after": 65535, "max_heap_size": 0,
			"min_bin_vheap_size": 46422, "min_heap_size": 233, "minor_gcs": 0}
		ch["idle_since"] = time.Now().UTC().Format("2006-01-02T15:04:05.000+00:00")
		ch["user_who_performed_action"] = ch["user"]
		return ch
	}
	return nil
}

func (s *Server) handleFederationRestart(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.Broker.VHost(r.PathValue("vhost")); !ok || r.PathValue("node") != s.node() ||
		!s.Federation.Restart(r.PathValue("vhost"), r.PathValue("id")) {
		notFoundError(w, "Not Found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
