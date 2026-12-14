package mgmt

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"time"
)

// ClusterView is what the management API needs of the cluster: its members
// and a way to ask them.
type ClusterView interface {
	Self() string
	Members() []string
	// Running lists the members this node reaches, itself included.
	Running() []string
	Call(ctx context.Context, node, method string, req []byte) ([]byte, error)
	HandleCall(method string, fn func(from string, req []byte) ([]byte, error))
}

// peerMethod asks another node's management API for what it alone knows:
// its connections, channels, consumers, node statistics.
const peerMethod = "mgmt.request"

// peerTimeout bounds a request to another node.
const peerTimeout = 10 * time.Second

type peerRequest struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Query  string `json:"query,omitempty"`
	User   string `json:"user"`
	Remote string `json:"remote,omitempty"`
	Body   []byte `json:"body,omitempty"`
}

type peerReply struct {
	Status int    `json:"status"`
	Body   []byte `json:"body,omitempty"`
}

const localKey ctxKey = "local"

// isLocal reports whether a request came from another node, which wants
// this node's own objects only.
func isLocal(r *http.Request) bool {
	v, _ := r.Context().Value(localKey).(bool)
	return v
}

// ClusterControl changes the node's membership, for rabbitmqctl.
type ClusterControl interface {
	// Join makes the node a member of the cluster node belongs to.
	Join(node string) (ClusterView, error)
	// Forget removes a member from the cluster.
	Forget(node string) error
}

func (s *Server) view() ClusterView {
	s.clusterMu.RLock()
	defer s.clusterMu.RUnlock()
	return s.Cluster
}

// SetCluster makes the API a cluster member's, as the node joins one.
func (s *Server) SetCluster(v ClusterView) {
	s.clusterMu.Lock()
	s.Cluster = v
	s.clusterMu.Unlock()
	s.ServePeers()
}

func (s *Server) handleCLIJoinCluster(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Node string `json:"node"`
	}
	if err := readBody(r, &req); err != nil || req.Node == "" {
		badRequest(w, "a node is required")
		return
	}
	if s.Control == nil {
		badRequest(w, "clustering is not available")
		return
	}
	if v := s.view(); v != nil {
		if slices.Contains(v.Members(), req.Node) {
			writeJSON(w, http.StatusOK, map[string]any{"ok": true})
			return
		}
		badRequest(w, "the node is already a member of another cluster; reset it first")
		return
	}
	v, err := s.Control.Join(req.Node)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	s.SetCluster(v)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleCLIForgetClusterNode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Node string `json:"node"`
	}
	if err := readBody(r, &req); err != nil || req.Node == "" {
		badRequest(w, "a node is required")
		return
	}
	if s.Control == nil || s.view() == nil {
		badRequest(w, "the node is not clustered")
		return
	}
	if err := s.Control.Forget(req.Node); err != nil {
		badRequest(w, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// ServePeers answers the other nodes' requests. The link is authenticated
// by the cluster's cookie; the request runs as the user who made it.
func (s *Server) ServePeers() {
	if s.view() == nil {
		return
	}
	rt := &router{s: s}
	s.routes(rt)
	s.view().HandleCall(peerMethod, func(_ string, data []byte) ([]byte, error) {
		var pr peerRequest
		if err := json.Unmarshal(data, &pr); err != nil {
			return nil, err
		}
		u := &url.URL{Path: pr.Path, RawPath: pr.Path, RawQuery: pr.Query}
		if p, err := url.PathUnescape(pr.Path); err == nil {
			u.Path = p
		}
		r := httptest.NewRequest(pr.Method, "/", bytes.NewReader(pr.Body))
		r.URL = u
		r.RequestURI = u.RequestURI()
		if pr.Remote != "" {
			r.RemoteAddr = pr.Remote
		}
		ctx := context.WithValue(context.WithValue(r.Context(), userKey, pr.User), localKey, true)
		rec := httptest.NewRecorder()
		rt.ServeHTTP(rec, r.WithContext(ctx))
		return json.Marshal(peerReply{Status: rec.Code, Body: rec.Body.Bytes()})
	})
}

// peers returns the other running members, or nothing when the request
// itself came from a node or the broker is not clustered.
func (s *Server) peers(r *http.Request) []string {
	if s.view() == nil || isLocal(r) {
		return nil
	}
	self := s.view().Self()
	var out []string
	for _, n := range s.view().Running() {
		if n != self {
			out = append(out, n)
		}
	}
	return out
}

// askPeer makes the same request of another node; query replaces the
// request's query string.
func (s *Server) askPeer(r *http.Request, node, path, query string) (peerReply, error) {
	data, err := json.Marshal(peerRequest{Method: r.Method, Path: path, Query: query,
		User: currentUser(r), Remote: r.RemoteAddr})
	if err != nil {
		return peerReply{}, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), peerTimeout)
	defer cancel()
	out, err := s.view().Call(ctx, node, peerMethod, data)
	if err != nil {
		return peerReply{}, err
	}
	var rep peerReply
	err = json.Unmarshal(out, &rep)
	return rep, err
}

// peerItems gathers the other nodes' items of a list endpoint, unfiltered:
// the caller filters, sorts and pages the whole list.
func (s *Server) peerItems(r *http.Request) []map[string]any {
	peers := s.peers(r)
	if len(peers) == 0 {
		return nil
	}
	var mu sync.Mutex
	var out []map[string]any
	var wg sync.WaitGroup
	for _, n := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rep, err := s.askPeer(r, n, r.URL.EscapedPath(), "")
			if err != nil || rep.Status != http.StatusOK {
				return
			}
			var items []map[string]any
			if json.Unmarshal(rep.Body, &items) != nil {
				return
			}
			mu.Lock()
			out = append(out, items...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return out
}

// writeClusterList writes a list of objects each node keeps for itself
// (connections, channels, consumers), with the other nodes' added. A node
// asked by another answers with its own, unfiltered.
func (s *Server) writeClusterList(w http.ResponseWriter, r *http.Request, items []map[string]any) {
	if isLocal(r) {
		writeJSON(w, http.StatusOK, items)
		return
	}
	items = append(items, s.peerItems(r)...)
	writeList(w, r, items)
}

// forwardToPeers serves a request for an object this node does not have
// (a connection or channel of another node) from the node that has it. It
// reports whether one answered.
func (s *Server) forwardToPeers(w http.ResponseWriter, r *http.Request) bool {
	for _, n := range s.peers(r) {
		rep, err := s.askPeer(r, n, r.URL.EscapedPath(), r.URL.RawQuery)
		if err != nil || rep.Status == http.StatusNotFound {
			continue
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(rep.Status)
		_, _ = w.Write(rep.Body)
		return true
	}
	return false
}

// forwardToNode serves a request about another node from that node.
func (s *Server) forwardToNode(w http.ResponseWriter, r *http.Request, node string) bool {
	if !slices.Contains(s.peers(r), node) {
		return false
	}
	rep, err := s.askPeer(r, node, r.URL.EscapedPath(), r.URL.RawQuery)
	if err != nil {
		return false
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(rep.Status)
	_, _ = w.Write(rep.Body)
	return true
}

// clusterNodes lists every member's node object: its own for the running
// ones, and what RabbitMQ shows of a node that is down otherwise.
func (s *Server) clusterNodes(r *http.Request) []map[string]any {
	self := s.nodeJSON()
	if s.view() == nil {
		return []map[string]any{self}
	}
	running := s.view().Running()
	byName := map[string]map[string]any{s.node(): self}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, n := range running {
		if n == s.node() {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			rep, err := s.askPeer(r, n, "/api/nodes/"+url.PathEscape(n), "")
			if err != nil || rep.Status != http.StatusOK {
				return
			}
			var node map[string]any
			if json.Unmarshal(rep.Body, &node) == nil {
				mu.Lock()
				byName[n] = node
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	members := s.view().Members()
	if !slices.Contains(members, s.node()) {
		members = append(members, s.node())
	}
	slices.Sort(members)
	out := make([]map[string]any, 0, len(members))
	for _, m := range members {
		if node, ok := byName[m]; ok {
			out = append(out, node)
			continue
		}
		out = append(out, map[string]any{"name": m, "running": false, "type": "disc",
			"being_drained": false, "cluster_links": []any{}})
	}
	return out
}

// clusterLinks describes this node's links to the other running nodes.
func (s *Server) clusterLinks() []any {
	links := []any{}
	if s.view() == nil {
		return links
	}
	for _, n := range s.view().Running() {
		if n == s.node() {
			continue
		}
		links = append(links, map[string]any{"name": n, "peer_addr": "", "peer_port": 25672,
			"sock_addr": "", "sock_port": 0, "recv_bytes": 0, "send_bytes": 0,
			"stats": map[string]any{"recv_bytes": 0, "recv_bytes_details": map[string]any{"rate": 0.0},
				"send_bytes": 0, "send_bytes_details": map[string]any{"rate": 0.0}}})
	}
	return links
}

// peerTotals counts the other nodes' connections and channels the request
// may see.
func (s *Server) peerTotals(r *http.Request) (conns, channels int) {
	if len(s.peers(r)) == 0 {
		return 0, 0
	}
	lr := r.Clone(r.Context())
	lr.URL = &url.URL{Path: "/api/connections", RawPath: "/api/connections"}
	for _, c := range s.peerItems(lr) {
		conns++
		if n, ok := c["channels"].(float64); ok {
			channels += int(n)
		}
	}
	return conns, channels
}

// clusterListeners lists the listeners of every running node, and this
// node's links to the others (clustering on 25672), as RabbitMQ does.
func (s *Server) clusterListeners(r *http.Request) []map[string]any {
	out := s.listeners()
	if s.view() == nil {
		return out
	}
	port := 25672
	if _, p, err := splitHostPort(s.Config.DistListen); err == nil {
		port = p
	}
	out = append(out, map[string]any{"node": s.node(), "protocol": "clustering", "ip_address": "::", "port": port})
	if isLocal(r) {
		return out
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, n := range s.peers(r) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rep, err := s.askPeer(r, n, "/api/overview", "columns=listeners")
			if err != nil || rep.Status != http.StatusOK {
				return
			}
			var ov struct {
				Listeners []map[string]any `json:"listeners"`
			}
			if json.Unmarshal(rep.Body, &ov) == nil {
				mu.Lock()
				out = append(out, ov.Listeners...)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return out
}
