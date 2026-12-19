package mgmt

import (
	"net/http"
	"slices"

	"github.com/rroblf01/bunnymq/internal/broker"
)

// quorumRequest is the body of the rabbitmq-queues routes.
type quorumRequest struct {
	VHost        string `json:"vhost"`
	Queue        string `json:"queue"`
	Node         string `json:"node"`
	Action       string `json:"action"`
	Strategy     string `json:"strategy"`
	VHostPattern string `json:"vhost_pattern"`
	QueuePattern string `json:"queue_pattern"`
}

func (s *Server) handleCLIQuorumStatus(w http.ResponseWriter, r *http.Request) {
	var req quorumRequest
	if err := readBody(r, &req); err != nil || req.Queue == "" {
		badRequest(w, "a queue is required")
		return
	}
	st, err := s.Broker.QuorumStatus(vhostOr(req.VHost), req.Queue)
	if err != nil {
		brokerError(w, err)
		return
	}
	if st == nil {
		st = []broker.QuorumMemberStatus{}
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleCLIQuorumMember(w http.ResponseWriter, r *http.Request) {
	var req quorumRequest
	if err := readBody(r, &req); err != nil || req.Queue == "" || req.Node == "" {
		badRequest(w, "a queue and a node are required")
		return
	}
	var err *broker.Error
	switch req.Action {
	case "add":
		err = s.Broker.QuorumAddMember(vhostOr(req.VHost), req.Queue, req.Node)
	case "delete":
		err = s.Broker.QuorumDeleteMember(vhostOr(req.VHost), req.Queue, req.Node)
	default:
		badRequest(w, "action must be add or delete")
		return
	}
	if err != nil {
		brokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// nodeRunning answers 503 as rabbitmq-queues reports a node it cannot
// reach, unless node is running.
func (s *Server) nodeRunning(w http.ResponseWriter, node string) bool {
	running := []string{s.node()}
	if v := s.view(); v != nil {
		running = v.Running()
	}
	if slices.Contains(running, node) {
		return true
	}
	healthFailed(w, "{:node_not_running, :"+node+"}", nil)
	return false
}

func (s *Server) handleCLIQuorumGrow(w http.ResponseWriter, r *http.Request) {
	var req quorumRequest
	if err := readBody(r, &req); err != nil || req.Node == "" {
		badRequest(w, "a node is required")
		return
	}
	if !s.nodeRunning(w, req.Node) {
		return
	}
	if req.Strategy != "all" && req.Strategy != "even" {
		badRequest(w, "strategy must be all or even")
		return
	}
	writeJSON(w, http.StatusOK, nonNil(s.Broker.QuorumGrow(req.Node, req.Strategy, req.VHostPattern, req.QueuePattern)))
}

func (s *Server) handleCLIQuorumShrink(w http.ResponseWriter, r *http.Request) {
	var req quorumRequest
	if err := readBody(r, &req); err != nil || req.Node == "" {
		badRequest(w, "a node is required")
		return
	}
	if !s.nodeRunning(w, req.Node) {
		return
	}
	writeJSON(w, http.StatusOK, nonNil(s.Broker.QuorumShrink(req.Node, req.VHostPattern, req.QueuePattern)))
}

func (s *Server) handleCLIQuorumRebalance(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.Broker.QuorumRebalance())
}

// handleRebalanceQueues starts moving quorum queue leaders and answers at
// once, as RabbitMQ's POST /api/rebalance/queues does.
func (s *Server) handleRebalanceQueues(w http.ResponseWriter, r *http.Request) {
	go s.Broker.QuorumRebalance()
	w.WriteHeader(http.StatusNoContent)
}

// handleQuorumCritical answers 503 with the quorum queues that would lose
// their majority if this node stopped.
func (s *Server) handleQuorumCritical(w http.ResponseWriter, r *http.Request) {
	critical := s.Broker.QuorumCritical(s.node())
	metadata := false
	if v := s.view(); v != nil && len(v.Members()) > 1 {
		// The metadata store is a Raft group of every member too.
		metadata = len(v.Running())-1 < len(v.Members())/2+1
	}
	if len(critical) == 0 && !metadata {
		healthOK(w)
		return
	}
	queues := make([]map[string]any, 0, len(critical)+1)
	for _, q := range critical {
		queues = append(queues, map[string]any{
			"name":          q.Name,
			"readable_name": "queue '" + q.Name + "' in vhost '" + q.VHost.Name + "'",
			"virtual_host":  q.VHost.Name,
			"type":          "rabbit_quorum_queue",
		})
	}
	if metadata {
		queues = append(queues, map[string]any{"name": "rabbitmq_metadata", "readable_name": "rabbitmq_metadata",
			"virtual_host": "(not applicable)", "type": "process"})
	}
	healthFailed(w, "There are quorum queues that would lose their quorum if the target node is shut down",
		map[string]any{"queues": queues})
}

func vhostOr(v string) string {
	if v == "" {
		return "/"
	}
	return v
}

func nonNil(c []broker.QuorumChange) []broker.QuorumChange {
	if c == nil {
		return []broker.QuorumChange{}
	}
	return c
}
