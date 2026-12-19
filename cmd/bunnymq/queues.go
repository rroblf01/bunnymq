package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
)

// ---- rabbitmq-queues ----

func runQueuesTool(argv []string) {
	x := newCLI("rabbitmq-queues", argv)
	switch cmd := x.arg(0); cmd {
	case "check_if_node_is_quorum_critical":
		x.quorumCritical()
	case "check_if_node_is_mirror_sync_critical":
		x.check("/api/health/checks/node-is-mirror-sync-critical", "Node %s reported no quorum critical queues")
	case "quorum_status":
		x.need(1, "quorum_status [--vhost <vhost>] <queue>")
		x.quorumStatus(x.arg(1))
	case "add_member":
		x.need(2, "add_member [--vhost <vhost>] <queue> <node> [--membership <promotable|voter>]")
		x.knownNode(x.arg(2))
		x.o.info("Adding a member for queue %s on node %s...", x.arg(1), x.arg(2))
		x.quorumMember("add", x.arg(1), x.arg(2))
	case "delete_member":
		x.need(2, "delete_member [--vhost <vhost>] <queue> <node>")
		x.o.info("Removing a replica of queue %s on node %s...", x.arg(1), x.arg(2))
		x.quorumMember("delete", x.arg(1), x.arg(2))
	case "grow":
		x.need(2, "grow <node> <all | even> [--vhost-pattern <pattern>] [--queue-pattern <pattern>]")
		x.o.info("Growing %s queues on %s...", x.arg(2), x.arg(1))
		x.quorumChanges("/api/cli/quorum-grow", x.arg(1), x.arg(2))
	case "shrink":
		x.need(1, "shrink <node> [--errors-only]")
		x.o.info("Shrinking queues on %s...", x.arg(1))
		x.quorumChanges("/api/cli/quorum-shrink", x.arg(1), "")
	case "rebalance":
		x.need(1, "rebalance < all | classic | quorum | stream > [--vhost-pattern <pattern>] [--queue-pattern <pattern>]")
		x.rebalance(x.arg(1))
	default:
		x.unsupported(cmd)
	}
}

// queueError prints a missing queue as rabbitmq-queues does, without the
// "Error:" heading, and exits 65.
func (x *cli) queueError(err error) {
	var ae *apiError
	if errors.As(err, &ae) && ae.status == http.StatusNotFound {
		fmt.Fprintln(os.Stderr, ae.reason)
		os.Exit(exitDataErr)
	}
	if errors.As(err, &ae) && (ae.status == http.StatusServiceUnavailable || ae.status == http.StatusBadRequest) {
		fail(exitUnavailable, "%s", ae.reason)
	}
	x.exitErr(err)
}

var quorumStatusCols = []string{"Node Name", "Raft State", "Membership", "Last Log Index", "Last Written",
	"Last Applied", "Commit Index", "Snapshot Index", "Term", "Machine Version"}

// quorumMachineVersion is the quorum queue state machine version RabbitMQ
// 4.x reports.
const quorumMachineVersion = 8

func (x *cli) quorumStatus(queue string) {
	x.o.info("Status of queue %s on node %s ...", queue, x.node)
	var members []struct {
		Node       string `json:"node"`
		State      string `json:"state"`
		Membership string `json:"membership"`
		LastIndex  uint64 `json:"last_index"`
		Applied    uint64 `json:"applied"`
		Commit     uint64 `json:"commit"`
		Snapshot   int64  `json:"snapshot"`
		Term       uint64 `json:"term"`
	}
	if err := x.c.call(http.MethodPost, "/api/cli/quorum-status", map[string]any{"vhost": x.o.vhost, "queue": queue}, &members); err != nil {
		x.queueError(err)
	}
	rows := make([][]any, 0, len(members))
	for _, m := range members {
		if m.State == "noconnection" {
			rows = append(rows, []any{m.Node, m.State, "", "", "", "", "", "", "", ""})
			continue
		}
		rows = append(rows, []any{m.Node, m.State, m.Membership, m.LastIndex, m.LastIndex, m.Applied, m.Commit,
			m.Snapshot, m.Term, quorumMachineVersion})
	}
	if x.o.json() {
		writeJSONLines(quorumStatusCols, rows)
		return
	}
	if !x.o.silent {
		boxTable(quorumStatusCols, rows)
	}
}

// knownNode exits with add_member's usage error unless node is a cluster
// member.
func (x *cli) knownNode(node string) {
	for _, n := range x.list("/api/nodes") {
		if n["name"] == node {
			return
		}
	}
	fmt.Fprintf(os.Stderr, "Error: node %s is not a member of the cluster\nArguments given:\n\t%s\n\nUsage\n\n%s [--node <node>] [--longnames] [--quiet] "+
		"add_member [--vhost <vhost>] <queue> <node> [--membership <promotable|voter>] [--timeout <timeout>]\n",
		node, strings.Join(x.o.args, " "), x.o.tool)
	os.Exit(exitUsage)
}

func (x *cli) quorumMember(action, queue, node string) {
	if err := x.c.call(http.MethodPost, "/api/cli/quorum-member",
		map[string]any{"vhost": x.o.vhost, "queue": queue, "node": node, "action": action}, nil); err != nil {
		x.queueError(err)
	}
}

// quorumChanges runs grow or shrink and prints one row a queue.
func (x *cli) quorumChanges(path, node, strategy string) {
	var res []map[string]any
	err := x.c.call(http.MethodPost, path, map[string]any{"node": node, "strategy": strategy,
		"vhost_pattern": x.o.flags["vhost-pattern"], "queue_pattern": x.o.flags["queue-pattern"]}, &res)
	if err != nil {
		x.queueError(err)
	}
	if x.o.flags["errors-only"] == "true" {
		kept := res[:0]
		for _, r := range res {
			if r["result"] != "ok" {
				kept = append(kept, r)
			}
		}
		res = kept
	}
	if len(res) == 0 {
		if x.o.json() {
			fmt.Println("[]")
		} else {
			fmt.Println()
		}
		return
	}
	cols := []string{"vhost", "name", "size", "result"}
	if x.o.json() {
		x.table(cols, res)
		return
	}
	for _, r := range res {
		if r["result"] != "ok" {
			r["result"] = "error"
		}
	}
	x.table(cols, res)
}

func (x *cli) rebalance(kind string) {
	switch kind {
	case "all":
		x.o.info("Re-balancing leaders of all queues...")
	case "classic", "quorum", "stream":
		x.o.info("Re-balancing leaders of %s queues...", kind)
	default:
		usageError(x.o, "invalid queue type: "+kind)
	}
	counts := map[string]json.Number{}
	if kind == "all" || kind == "quorum" {
		x.do(http.MethodPost, "/api/cli/quorum-rebalance", map[string]any{}, &counts)
	}
	nodes := make([]string, 0, len(counts))
	for n := range counts {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)
	cols := []string{"Node name", "Number of quorum queues"}
	rows := make([][]any, 0, len(nodes))
	for _, n := range nodes {
		rows = append(rows, []any{n, counts[n]})
	}
	if x.o.json() {
		value := make([]orderedRow, 0, len(rows))
		for _, r := range rows {
			value = append(value, orderedRow{cols, r})
		}
		data, _ := json.Marshal(struct {
			Node   string       `json:"node"`
			Value  []orderedRow `json:"value"`
			Result string       `json:"result"`
		}{x.node, value, "ok"})
		fmt.Println(string(data))
		return
	}
	if !x.o.silent && len(rows) > 0 {
		boxTable(cols, rows)
	}
}

// quorumCritical reports the queues that would lose their quorum if the
// node stopped, as check_if_node_is_quorum_critical does.
func (x *cli) quorumCritical() {
	x.o.info("Checking if node %s is critical for quorum of any queues/streams ...", x.node)
	err := x.c.call(http.MethodGet, "/api/health/checks/node-is-quorum-critical", nil, nil)
	var ae *apiError
	if errors.As(err, &ae) && ae.status == http.StatusServiceUnavailable {
		var res struct {
			Queues []struct {
				Name         string `json:"name"`
				ReadableName string `json:"readable_name"`
				Type         string `json:"type"`
				VirtualHost  string `json:"virtual_host"`
			} `json:"queues"`
		}
		_ = json.Unmarshal(ae.body, &res)
		if x.o.json() {
			data, _ := json.Marshal(map[string]any{
				"message": fmt.Sprintf("Node %s reported local queues with minimum online quorum", x.node),
				"queues":  res.Queues, "result": "error"})
			fmt.Fprintln(os.Stderr, string(data))
		} else {
			for _, q := range res.Queues {
				fmt.Fprintf(os.Stderr, "%s will become unavailable if node %s stops\n", q.ReadableName, x.node)
			}
		}
		os.Exit(exitUnavailable)
	}
	if err != nil {
		x.exitErr(err)
	}
	if x.o.json() {
		writeJSONOut(map[string]any{"result": "ok"})
		return
	}
	if !x.o.silent {
		fmt.Printf("Node %s reported no queues/streams with minimum quorum\n", x.node)
	}
}

// orderedRow marshals as a JSON object with its keys in column order.
type orderedRow struct {
	cols []string
	vals []any
}

func (r orderedRow) MarshalJSON() ([]byte, error) {
	var b strings.Builder
	b.WriteByte('{')
	for i, c := range r.cols {
		if i > 0 {
			b.WriteByte(',')
		}
		k, _ := json.Marshal(c)
		v, err := json.Marshal(r.vals[i])
		if err != nil {
			return nil, err
		}
		b.Write(k)
		b.WriteByte(':')
		b.Write(v)
	}
	b.WriteByte('}')
	return []byte(b.String()), nil
}

// writeJSONLines prints rows as RabbitMQ's CLI streams a list: one object a
// line, the separating commas leading.
func writeJSONLines(cols []string, rows [][]any) {
	fmt.Println("[")
	for i, r := range rows {
		data, _ := json.Marshal(orderedRow{cols, r})
		if i > 0 {
			fmt.Print(",")
		}
		fmt.Println(string(data))
	}
	fmt.Println("]")
}

// boxTable prints rows in the line-drawing table of RabbitMQ's pretty_table
// formatter: VT100 graphics characters with bold headers.
func boxTable(cols []string, rows [][]any) {
	cells := make([][]string, len(rows))
	widths := make([]int, len(cols))
	for i, c := range cols {
		widths[i] = len(c)
	}
	for r, row := range rows {
		cells[r] = make([]string, len(cols))
		for i := range cols {
			s := formatValue(row[i])
			cells[r][i] = s
			widths[i] = max(widths[i], len(s))
		}
	}
	const on, off = "\x1b(0", "\x1b(B"
	rule := func(left, mid, right string) {
		segs := make([]string, len(widths))
		for i, w := range widths {
			segs[i] = strings.Repeat("q", w+2)
		}
		fmt.Println(on + left + strings.Join(segs, mid) + right + off)
	}
	line := func(vals []string, bold bool) {
		var b strings.Builder
		for i, v := range vals {
			b.WriteString(on + "x" + off + " ")
			if bold {
				b.WriteString("\x1b[1m" + v + "\x1b[0m")
			} else {
				b.WriteString(v)
			}
			b.WriteString(strings.Repeat(" ", widths[i]-len(v)) + " ")
		}
		fmt.Println(b.String() + on + "x" + off)
	}
	rule("l", "w", "k")
	line(cols, true)
	for _, row := range cells {
		rule("t", "n", "u")
		line(row, false)
	}
	rule("m", "v", "j")
}
