package mgmt

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"slices"

	"github.com/rroblf01/bunnymq/internal/amqpclient"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/federation"
)

// Runtime parameters (/api/parameters) and the shovel plugin's /api/shovels.

func (s *Server) parameterRoutes(rt *router) {
	const get, put, del = http.MethodGet, http.MethodPut, http.MethodDelete
	rt.handle(get, "parameters", accessManagement, s.handleParameters)
	rt.handle(get, "parameters/{component}", accessManagement, s.handleParameters)
	rt.handle(get, "parameters/{component}/{vhost}", accessManagement, s.handleParameters)
	rt.handle(get, "parameters/{component}/{vhost}/{name}", accessManagement, s.handleParameterGet)
	rt.handle(put, "parameters/{component}/{vhost}/{name}", accessPolicymaker, s.handleParameterPut)
	rt.handle(del, "parameters/{component}/{vhost}/{name}", accessPolicymaker, s.handleParameterDelete)

	rt.handle(get, "shovels", accessManagement, s.shovelsOnly(s.handleShovels))
	rt.handle(get, "shovels/{vhost}", accessManagement, s.shovelsOnly(s.handleShovels))
	rt.handle(get, "shovels/vhost/{vhost}/{name}", accessManagement, s.shovelsOnly(s.handleShovelGet))
	rt.handle(del, "shovels/vhost/{vhost}/{name}", accessPolicymaker, s.shovelsOnly(s.handleShovelDelete))
	rt.handle(del, "shovels/vhost/{vhost}/{name}/restart", accessPolicymaker, s.shovelsOnly(s.handleShovelRestart))
}

type parameterJSON struct {
	Value     json.RawMessage `json:"value"`
	VHost     string          `json:"vhost"`
	Component string          `json:"component"`
	Name      string          `json:"name"`
}

// parameters lists a vhost's parameters, its limits included as the
// "vhost-limits" component as in RabbitMQ.
func parameters(v *broker.VHost, component string) []parameterJSON {
	var out []parameterJSON
	if l := v.Limits(); len(l) > 0 && (component == "" || component == "vhost-limits") {
		raw, _ := json.Marshal(limitsJSON(l))
		out = append(out, parameterJSON{Value: raw, VHost: v.Name, Component: "vhost-limits", Name: "limits"})
	}
	for _, p := range v.Parameters(component) {
		out = append(out, parameterJSON{Value: p.Value, VHost: v.Name, Component: p.Component, Name: p.Name})
	}
	return out
}

func (s *Server) handleParameters(w http.ResponseWriter, r *http.Request) {
	vhosts, ok := s.visibleVHosts(r)
	if !ok {
		notFoundError(w, "Not Found")
		return
	}
	out := []map[string]any{}
	for _, v := range vhosts {
		for _, p := range parameters(v, r.PathValue("component")) {
			out = append(out, map[string]any{"value": p.Value, "vhost": p.VHost, "component": p.Component, "name": p.Name})
		}
	}
	writeList(w, r, out)
}

func (s *Server) findParameter(r *http.Request) (parameterJSON, bool) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		return parameterJSON{}, false
	}
	for _, p := range parameters(v, r.PathValue("component")) {
		if p.Name == r.PathValue("name") {
			return p, true
		}
	}
	return parameterJSON{}, false
}

func (s *Server) handleParameterGet(w http.ResponseWriter, r *http.Request) {
	p, ok := s.findParameter(r)
	if !ok {
		notFoundError(w, "Not Found")
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleParameterPut(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFoundError(w, "Not Found")
		return
	}
	var body map[string]json.RawMessage
	if err := readBody(r, &body); err != nil {
		badRequest(w, "not_json")
		return
	}
	value, ok := body["value"]
	if !ok {
		badRequest(w, "[{key_missing,value}]")
		return
	}
	component, name := r.PathValue("component"), r.PathValue("name")
	if component == "vhost-limits" {
		unsupported("vhost-limits parameters (use /api/vhost-limits)")(w, r)
		return
	}
	// RabbitMQ's handler crashes on a value that is not an object, or for
	// an upstream set, a list.
	want := byte('{')
	if component == federation.ComponentUpstreamSet {
		want = '['
	}
	if v := bytes.TrimSpace(value); len(v) == 0 || v[0] != want {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	_, existed := v.Parameter(component, name)
	if err := v.SetParameter(actor(r), component, name, value); err != nil {
		var ve *broker.ValidationError
		if errors.As(err, &ve) {
			badRequest(w, ve.Error())
			return
		}
		badRequest(w, err.Error())
		return
	}
	if existed {
		w.WriteHeader(http.StatusNoContent)
	} else {
		w.WriteHeader(http.StatusCreated)
	}
}

func (s *Server) handleParameterDelete(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok || !v.ClearParameter(actor(r), r.PathValue("component"), r.PathValue("name")) {
		notFoundError(w, "Not Found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---- shovels ---------------------------------------------------------------------

func (s *Server) shovelsOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// rabbitmqctl's shovel commands need only rabbitmq_shovel.
		cli := currentUser(r) == CLIUser
		if s.Shovels == nil || !cli && s.Config != nil && !slices.Contains(s.Config.EnabledPlugins, config.PluginShovelManagement) {
			notFound(w)
			return
		}
		h(w, r)
	}
}

func (s *Server) handleShovels(w http.ResponseWriter, r *http.Request) {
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
	for _, st := range s.Shovels.Status(s.node()) {
		if vh, _ := st["vhost"].(string); visible[vh] {
			out = append(out, st)
		}
	}
	writeList(w, r, out)
}

// handleShovelGet returns a shovel's definition with the credentials
// removed from its URIs.
func (s *Server) handleShovelGet(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFoundError(w, "Not Found")
		return
	}
	raw, ok := v.Parameter("shovel", r.PathValue("name"))
	if !ok {
		notFoundError(w, "Not Found")
		return
	}
	var def map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	_ = dec.Decode(&def)
	for _, k := range []string{"src-uri", "dest-uri"} {
		switch x := def[k].(type) {
		case string:
			def[k] = amqpclient.Redacted(x)
		case []any:
			for i, e := range x {
				if u, ok := e.(string); ok {
					x[i] = amqpclient.Redacted(u)
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"value": def, "vhost": v.Name, "component": "shovel", "name": r.PathValue("name")})
}

func (s *Server) handleShovelDelete(w http.ResponseWriter, r *http.Request) {
	if v, ok := s.Broker.VHost(r.PathValue("vhost")); ok {
		v.ClearParameter(actor(r), "shovel", r.PathValue("name"))
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleShovelRestart(w http.ResponseWriter, r *http.Request) {
	if !s.Shovels.Restart(r.PathValue("vhost"), r.PathValue("name")) {
		notFoundError(w, "Not Found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
