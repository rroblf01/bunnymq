package mgmt

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"regexp/syntax"
	"sort"
	"strconv"
	"strings"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// The vhost limits, user limits and topic permissions endpoints answer like
// RabbitMQ 4.3's management plugin, including its error reasons.

func notFoundError(w http.ResponseWriter, reason string) {
	writeJSON(w, http.StatusNotFound, map[string]any{"error": "not_found", "reason": reason})
}

// erlTerm renders a JSON value the way RabbitMQ prints it in validation
// errors: strings as binaries.
func erlTerm(v any) string {
	switch x := v.(type) {
	case string:
		return `<<"` + x + `">>`
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	case nil:
		return "null"
	default:
		b, _ := json.Marshal(x)
		return string(b)
	}
}

// limitValue reads the "value" of a limit PUT. It returns the reason of a
// refusal; prefix is RabbitMQ's validation prefix for the component.
func limitValue(r *http.Request, name string, known []string, prefix, component string) (int64, string) {
	var req map[string]any
	if err := readBody(r, &req); err != nil {
		return 0, err.Error()
	}
	v, ok := req["value"]
	if !ok {
		return 0, "[{key_missing,value}]"
	}
	isKnown := false
	for _, k := range known {
		isKnown = isKnown || k == name
	}
	if !isKnown {
		return 0, fmt.Sprintf("%sUnrecognised terms [{<<\"%s\">>,%s}] in %s%s", prefix, name, erlTerm(v), component, suffix(prefix))
	}
	n, isNum := v.(json.Number)
	if !isNum {
		return 0, fmt.Sprintf("%s%s should be a number, actually was %s%s", prefix, name, erlTerm(v), suffix(prefix))
	}
	if i, err := n.Int64(); err == nil {
		return i, ""
	}
	f, err := n.Float64()
	if err != nil {
		return 0, fmt.Sprintf("%s%s should be a number, actually was %s%s", prefix, name, erlTerm(v), suffix(prefix))
	}
	return int64(f), ""
}

func suffix(prefix string) string {
	if prefix == "" {
		return ""
	}
	return "\n"
}

func limitsJSON(l map[string]int64) map[string]any {
	out := make(map[string]any, len(l))
	for k, v := range l {
		out[k] = v
	}
	return out
}

// ---- vhost limits ----

func (s *Server) handleVHostLimits(w http.ResponseWriter, r *http.Request) {
	vhosts, ok := s.visibleVHosts(r)
	if !ok {
		notFoundError(w, "Not Found")
		return
	}
	out := []map[string]any{}
	for _, v := range vhosts {
		if l := v.Limits(); len(l) > 0 {
			out = append(out, map[string]any{"vhost": v.Name, "value": limitsJSON(l)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i]["vhost"].(string) < out[j]["vhost"].(string) })
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleVHostLimitPut(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFoundError(w, "vhost_not_found")
		return
	}
	name := r.PathValue("name")
	n, reason := limitValue(r, name, []string{broker.LimitMaxConnections, broker.LimitMaxQueues}, "Validation failed\n\n", "limits")
	if reason != "" {
		badRequest(w, reason)
		return
	}
	v.SetLimit(name, n)
	s.emitVHostLimits(r, v)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleVHostLimitDelete(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Broker.VHost(r.PathValue("vhost"))
	if !ok {
		notFoundError(w, "vhost_not_found")
		return
	}
	v.ClearLimit(r.PathValue("name"))
	s.emitVHostLimits(r, v)
	w.WriteHeader(http.StatusNoContent)
}

// emitVHostLimits publishes the events RabbitMQ publishes when the
// vhost-limits runtime parameter changes.
func (s *Server) emitVHostLimits(r *http.Request, v *broker.VHost) {
	who := actor(r)
	s.Broker.Emit("parameter.set", who, model.Table{"component": "vhost-limits", "name": "limits", "vhost": v.Name})
	h := model.Table{"name": "limits", "vhost": v.Name}
	for k, n := range v.Limits() {
		h[k] = n
	}
	s.Broker.Emit("vhost.limits.set", who, h)
}

// ---- user limits ----

func (s *Server) handleUserLimits(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("user")
	var users []auth.User
	if name != "" {
		u, ok := s.Broker.Auth().Get(name)
		if !ok {
			notFoundError(w, "Not Found")
			return
		}
		users = []auth.User{u}
	} else {
		users = s.Broker.Auth().List()
	}
	out := []map[string]any{}
	for _, u := range users {
		if len(u.Limits) > 0 {
			out = append(out, map[string]any{"user": u.Name, "value": limitsJSON(u.Limits)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i]["user"].(string) < out[j]["user"].(string) })
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleUserLimitPut(w http.ResponseWriter, r *http.Request) {
	user, name := r.PathValue("user"), r.PathValue("name")
	if _, ok := s.Broker.Auth().Get(user); !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "bad_request", "reason": []string{"no_such_user", user}})
		return
	}
	n, reason := limitValue(r, name, []string{auth.LimitMaxConnections, auth.LimitMaxChannels}, "", "user-limits")
	if reason != "" {
		badRequest(w, reason)
		return
	}
	if err := s.Broker.Auth().SetLimit(user, name, n); err != nil {
		badRequest(w, err.Error())
		return
	}
	s.Broker.Emit("user.limits.set", actor(r), model.Table{"name": "limits", "username": user, name: n})
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleUserLimitDelete(w http.ResponseWriter, r *http.Request) {
	if err := s.Broker.Auth().ClearLimit(r.PathValue("user"), r.PathValue("name")); err != nil {
		notFoundError(w, "Not Found")
		return
	}
	s.Broker.Emit("user.limits.cleared", actor(r), model.Table{"name": "limits", "username": r.PathValue("user")})
	w.WriteHeader(http.StatusNoContent)
}

// ---- topic permissions ----

func topicPermissionJSON(user string, p auth.TopicPermission) map[string]any {
	return map[string]any{"user": user, "vhost": p.VHost, "exchange": p.Exchange, "write": p.Write, "read": p.Read}
}

// topicPermissions lists topic permissions, filtered by user and vhost when
// they are not empty.
func (s *Server) topicPermissions(user, vhost string) []map[string]any {
	users := s.Broker.Auth().List()
	sort.Slice(users, func(i, j int) bool { return users[i].Name < users[j].Name })
	out := []map[string]any{}
	for _, u := range users {
		if user != "" && u.Name != user {
			continue
		}
		for _, p := range u.TopicPermissions {
			if vhost == "" || p.VHost == vhost {
				out = append(out, topicPermissionJSON(u.Name, p))
			}
		}
	}
	return out
}

func (s *Server) handleTopicPermissions(w http.ResponseWriter, r *http.Request) {
	writeList(w, r, s.topicPermissions("", ""))
}

func (s *Server) handleVHostTopicPermissions(w http.ResponseWriter, r *http.Request) {
	vhost := r.PathValue("vhost")
	if _, ok := s.Broker.VHost(vhost); !ok {
		notFoundError(w, "Not Found")
		return
	}
	writeList(w, r, s.topicPermissions("", vhost))
}

func (s *Server) handleUserTopicPermissions(w http.ResponseWriter, r *http.Request) {
	user := r.PathValue("name")
	if _, ok := s.Broker.Auth().Get(user); !ok {
		notFoundError(w, "Not Found")
		return
	}
	writeList(w, r, s.topicPermissions(user, ""))
}

func (s *Server) handleTopicPermissionGet(w http.ResponseWriter, r *http.Request) {
	out := s.topicPermissions(r.PathValue("user"), r.PathValue("vhost"))
	if len(out) == 0 {
		notFoundError(w, "Not Found")
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleTopicPermissionPut(w http.ResponseWriter, r *http.Request) {
	vhost, user := r.PathValue("vhost"), r.PathValue("user")
	var req map[string]any
	if err := readBody(r, &req); err != nil {
		badRequest(w, err.Error())
		return
	}
	var missing []string
	for _, k := range []string{"exchange", "write", "read"} {
		if _, ok := req[k]; !ok {
			missing = append(missing, "{key_missing,"+k+"}")
		}
	}
	if len(missing) > 0 {
		badRequest(w, "["+strings.Join(missing, ",")+"]")
		return
	}
	str := func(k string) string {
		v, _ := req[k].(string)
		return v
	}
	p := auth.TopicPermission{VHost: vhost, Exchange: str("exchange"), Write: str("write"), Read: str("read")}
	v, ok := s.Broker.VHost(vhost)
	if _, uok := s.Broker.Auth().Get(user); !ok || !uok {
		badRequest(w, "vhost_or_user_not_found")
		return
	}
	for _, re := range []string{p.Write, p.Read} {
		if reason := invalidRegexp(re); reason != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "bad_request", "reason": reason})
			return
		}
	}
	if _, ok := v.Exchange(p.Exchange); !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "bad_request", "reason": []string{"no_such_exchange", p.Exchange}})
		return
	}
	existed, err := s.Broker.Auth().SetTopicPermission(user, p)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	s.Broker.Emit("topic.permission.created", actor(r), model.Table{
		"user": user, "vhost": p.VHost, "exchange": p.Exchange, "write": p.Write, "read": p.Read,
	})
	if existed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

// invalidRegexp returns RabbitMQ's reason for a pattern that does not
// compile: ["invalid_regexp", pattern, [message as a charlist, offset]],
// with PCRE's wording for the common mistakes.
func invalidRegexp(pattern string) []any {
	_, err := regexp.Compile(pattern)
	if err == nil {
		return nil
	}
	msg, offset := err.Error(), len(pattern)
	if se, ok := err.(*syntax.Error); ok {
		switch se.Code {
		case syntax.ErrMissingParen:
			msg = "missing )"
		case syntax.ErrUnexpectedParen:
			msg = "unmatched parentheses"
			offset = strings.Index(pattern, se.Expr)
		case syntax.ErrMissingBracket:
			msg = "missing terminating ] for character class"
		case syntax.ErrMissingRepeatArgument:
			msg = "nothing to repeat"
			offset = strings.Index(pattern, se.Expr)
		case syntax.ErrTrailingBackslash:
			msg = "\\ at end of pattern"
		default:
			msg = string(se.Code)
		}
	}
	chars := make([]int, 0, len(msg))
	for _, c := range []byte(msg) {
		chars = append(chars, int(c))
	}
	return []any{"invalid_regexp", pattern, []any{chars, max(offset, 0)}}
}

func (s *Server) handleTopicPermissionDelete(w http.ResponseWriter, r *http.Request) {
	vhost, user, exchange := r.PathValue("vhost"), r.PathValue("user"), r.PathValue("exchange")
	if _, ok := s.Broker.VHost(vhost); !ok {
		notFoundError(w, "Not Found")
		return
	}
	removed, err := s.Broker.Auth().DeleteTopicPermissions(user, vhost, exchange)
	if err != nil || (!removed && exchange == "") {
		notFoundError(w, "Not Found")
		return
	}
	s.Broker.Emit("topic.permission.deleted", actor(r), model.Table{"user": user, "vhost": vhost})
	w.WriteHeader(http.StatusNoContent)
}
