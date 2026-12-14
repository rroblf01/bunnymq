package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/rroblf01/bunnymq/internal/config"
)

// Exit codes used by RabbitMQ's command line tools (sysexits.h).
const (
	exitOK          = 0
	exitUsage       = 64
	exitDataErr     = 65
	exitUnavailable = 69
	exitSoftware    = 70
	exitTempFail    = 75
)

// cliOpts holds the global and command options of rabbitmqctl and friends.
type cliOpts struct {
	tool      string
	quiet     bool
	silent    bool
	noHeaders bool
	node      string
	timeout   time.Duration
	vhost     string
	formatter string
	flags     map[string]string
	args      []string
}

// valueFlags take an argument; every other flag is boolean.
var valueFlags = map[string]string{
	"-n": "node", "--node": "node", "-t": "timeout", "--timeout": "timeout",
	"-p": "vhost", "--vhost": "vhost", "--formatter": "formatter",
	"--erlang-cookie": "erlang-cookie", "--priority": "priority", "--apply-to": "apply-to",
	"--description": "description", "--tags": "tags", "--default-queue-type": "default-queue-type",
	"--within": "within", "--unit": "unit", "--user": "user",
}

func parseCLI(tool string, argv []string) *cliOpts {
	o := &cliOpts{tool: tool, timeout: 60 * time.Second, vhost: "/", flags: map[string]string{}}
	for i := 0; i < len(argv); i++ {
		a := argv[i]
		if a == "--" {
			o.args = append(o.args, argv[i+1:]...)
			break
		}
		if !strings.HasPrefix(a, "-") || a == "-" {
			o.args = append(o.args, a)
			continue
		}
		name, value, hasValue := strings.Cut(a, "=")
		if key, ok := valueFlags[name]; ok {
			if !hasValue {
				if i+1 >= len(argv) {
					usageError(o, "option "+name+" requires a value")
				}
				i++
				value = argv[i]
			}
			o.flags[key] = value
			continue
		}
		switch name {
		case "-q", "--quiet":
			o.quiet = true
		case "-s", "--silent":
			o.quiet, o.silent = true, true
		case "--no-table-headers":
			o.noHeaders = true
		default:
			o.flags[strings.TrimLeft(name, "-")] = "true"
		}
	}
	if v := o.flags["vhost"]; v != "" {
		o.vhost = v
	}
	o.node = o.flags["node"]
	o.formatter = o.flags["formatter"]
	if t := o.flags["timeout"]; t != "" {
		if secs, err := strconv.ParseFloat(t, 64); err == nil {
			o.timeout = time.Duration(secs * float64(time.Second))
		}
	}
	return o
}

func (o *cliOpts) json() bool { return o.formatter == "json" }

// info prints an informational line, suppressed by --quiet like RabbitMQ.
func (o *cliOpts) info(format string, args ...any) {
	if !o.quiet && !o.json() {
		fmt.Printf(format+"\n", args...)
	}
}

func usageError(o *cliOpts, msg string) {
	fmt.Fprintf(os.Stderr, "Error: %s\nUsage: %s [--node <node>] [--quiet] [--timeout <seconds>] <command> [<args>]\n", msg, o.tool)
	os.Exit(exitUsage)
}

func fail(code int, format string, args ...any) {
	fmt.Fprintf(os.Stderr, "Error:\n"+format+"\n", args...)
	os.Exit(code)
}

// cli is one command line tool session.
type cli struct {
	o    *cliOpts
	cfg  *config.Config
	c    *ctlClient
	node string
}

func newCLI(tool string, argv []string) *cli {
	o := parseCLI(tool, argv)
	cfg, err := config.Load("")
	if err != nil {
		fail(exitSoftware, "configuration: %v", err)
	}
	node := o.node
	if node == "" {
		node = cfg.NodeName
	}
	return &cli{o: o, cfg: cfg, c: newCtlClient(cfg, o.timeout), node: node}
}

// doPolicy calls a policy endpoint and exits like rabbitmqctl's policy
// commands: a refused policy or a missing one is an "unavailable" error.
func (x *cli) doPolicy(method, path string, body any) {
	err := x.c.call(method, path, body, nil)
	var ae *apiError
	switch {
	case err == nil:
	case errors.As(err, &ae) && ae.status == http.StatusBadRequest:
		fail(exitUnavailable, "%s", ae.reason)
	case errors.As(err, &ae) && ae.status == http.StatusNotFound && method == http.MethodDelete:
		fail(exitUnavailable, "Parameter does not exist")
	default:
		x.exitErr(err)
	}
}

// do calls the management API and exits with RabbitMQ-style errors.
func (x *cli) do(method, path string, body, out any) {
	if err := x.c.call(method, path, body, out); err != nil {
		x.exitErr(err)
	}
}

func (x *cli) exitErr(err error) {
	if errors.Is(err, errNodeDown) {
		fmt.Fprintf(os.Stderr, "Error: unable to perform an operation on node '%s'. Please see diagnostics information and suggestions below.\n\n"+
			"Most common reasons for this are:\n\n * The node is not running\n * The control socket %s is not reachable from this user\n",
			x.node, x.c.path)
		os.Exit(exitUnavailable)
	}
	var ae *apiError
	if errors.As(err, &ae) && ae.status == http.StatusNotFound {
		fail(exitDataErr, "%s", ae.reason)
	}
	fail(exitSoftware, "%v", err)
}

func (x *cli) need(n int, usage string) {
	if len(x.o.args)-1 < n {
		usageError(x.o, "usage: "+x.o.tool+" "+usage)
	}
}

// arg returns positional argument i (the command is argument 0).
func (x *cli) arg(i int) string {
	if i < len(x.o.args) {
		return x.o.args[i]
	}
	return ""
}

// table prints rows as RabbitMQ does: tab-separated with a header line, or a
// JSON array of objects with --formatter json.
func (x *cli) table(cols []string, rows []map[string]any) {
	if x.o.json() {
		out := make([]map[string]any, 0, len(rows))
		for _, r := range rows {
			obj := map[string]any{}
			for _, c := range cols {
				obj[c] = r[c]
			}
			out = append(out, obj)
		}
		writeJSONOut(out)
		return
	}
	if !x.o.silent && !x.o.noHeaders {
		fmt.Println(strings.Join(cols, "\t"))
	}
	for _, r := range rows {
		vals := make([]string, len(cols))
		for i, c := range cols {
			vals[i] = formatValue(r[c])
		}
		fmt.Println(strings.Join(vals, "\t"))
	}
}

// tableOrBlank prints a table, or an empty line when there are no rows, as
// rabbitmqctl does for limits and topic permissions.
func (x *cli) tableOrBlank(cols []string, rows []map[string]any) {
	if len(rows) == 0 && !x.o.json() {
		fmt.Println()
		return
	}
	x.table(cols, rows)
}

// currentLimits returns the limits object of a vhost-limits or user-limits
// endpoint.
func (x *cli) currentLimits(path string) map[string]any {
	rows := x.list(path)
	if len(rows) == 0 {
		return nil
	}
	m, _ := rows[0]["value"].(map[string]any)
	return m
}

// replaceLimits sets the limits given as a JSON object, removing the others,
// like set_vhost_limits and set_user_limits.
func (x *cli) replaceLimits(path, definition string) {
	dec := json.NewDecoder(strings.NewReader(definition))
	dec.UseNumber()
	var want map[string]any
	if err := dec.Decode(&want); err != nil {
		fail(exitDataErr, "Could not parse JSON document: %v", err)
	}
	for name := range x.currentLimits(path) {
		if _, keep := want[name]; !keep {
			x.do(http.MethodDelete, path+"/"+esc(name), nil, nil)
		}
	}
	for name, value := range want {
		x.do(http.MethodPut, path+"/"+esc(name), map[string]any{"value": value}, nil)
	}
}

func writeJSONOut(v any) {
	data, _ := json.Marshal(v)
	fmt.Println(string(data))
}

func formatValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	case []any:
		parts := make([]string, len(x))
		for i, p := range x {
			parts[i] = formatValue(p)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}
	data, _ := json.Marshal(v)
	return string(data)
}

// columns returns the requested columns or the defaults.
func (x *cli) columns(from int, defaults ...string) []string {
	if len(x.o.args) > from {
		var cols []string
		for _, a := range x.o.args[from:] {
			for _, c := range strings.Split(a, ",") {
				if c = strings.TrimSpace(c); c != "" {
					cols = append(cols, c)
				}
			}
		}
		return cols
	}
	return defaults
}

func (x *cli) list(path string) []map[string]any {
	var rows []map[string]any
	x.do(http.MethodGet, path, nil, &rows)
	return rows
}

func runRabbitmqctl(argv []string) {
	x := newCLI("rabbitmqctl", argv)
	if len(x.o.args) == 0 {
		usageError(x.o, "no command given")
	}
	vh := x.o.vhost
	switch cmd := x.arg(0); cmd {
	case "status":
		x.status()
	case "cluster_status":
		x.clusterStatus()
	case "await_startup":
		x.awaitStartup()
	case "version":
		var ov map[string]any
		x.do(http.MethodGet, "/api/overview", nil, &ov)
		fmt.Println(formatValue(ov["rabbitmq_version"]))
	case "ping", "node_health_check":
		x.ping()

	case "list_queues":
		x.o.info("Timeout: %.1f seconds ...\nListing queues for vhost %s ...", x.o.timeout.Seconds(), vh)
		rows := x.list("/api/queues/" + esc(vh))
		for _, r := range rows {
			r["pid"] = "<" + x.node + ".1.0.0>"
			r["messages_ram"] = r["messages"]
			r["messages_ready_ram"] = r["messages_ready"]
			r["messages_unacknowledged_ram"] = r["messages_unacknowledged"]
		}
		x.table(x.columns(1, "name", "messages"), rows)
	case "list_exchanges":
		x.o.info("Listing exchanges for vhost %s ...", vh)
		x.table(x.columns(1, "name", "type"), x.list("/api/exchanges/"+esc(vh)))
	case "list_bindings":
		x.o.info("Listing bindings for vhost %s...", vh)
		rows := x.list("/api/bindings/" + esc(vh))
		for _, r := range rows {
			r["source_name"], r["source_kind"] = r["source"], "exchange"
			r["destination_name"], r["destination_kind"] = r["destination"], r["destination_type"]
		}
		x.table(x.columns(1, "source_name", "source_kind", "destination_name", "destination_kind", "routing_key", "arguments"), rows)
	case "list_users":
		x.o.info("Listing users ...")
		x.table([]string{"user", "tags"}, renameKey(x.list("/api/users"), "name", "user"))
	case "list_vhosts":
		x.o.info("Listing vhosts ...")
		x.table(x.columns(1, "name"), x.list("/api/vhosts"))
	case "list_permissions":
		x.o.info("Listing permissions for vhost \"%s\" ...", vh)
		x.table([]string{"user", "configure", "write", "read"}, x.list("/api/vhosts/"+esc(vh)+"/permissions"))
	case "list_user_permissions":
		x.need(1, "list_user_permissions <username>")
		x.o.info("Listing permissions for user \"%s\" ...", x.arg(1))
		x.table([]string{"vhost", "configure", "write", "read"}, x.list("/api/users/"+esc(x.arg(1))+"/permissions"))
	case "list_connections":
		x.o.info("Listing connections ...")
		x.table(x.columns(1, "user", "peer_host", "peer_port", "state"), x.list("/api/connections"))
	case "list_channels":
		x.o.info("Listing channels ...")
		rows := x.list("/api/channels")
		for _, r := range rows {
			r["pid"] = r["name"]
		}
		x.table(x.columns(1, "pid", "user", "consumer_count", "messages_unacknowledged"), rows)
	case "list_consumers":
		x.o.info("Listing consumers in vhost %s ...", vh)
		rows := x.list("/api/consumers/" + esc(vh))
		for _, r := range rows {
			if q, ok := r["queue"].(map[string]any); ok {
				r["queue_name"] = q["name"]
			}
			if ch, ok := r["channel_details"].(map[string]any); ok {
				r["channel_pid"] = ch["name"]
			}
		}
		x.table(x.columns(1, "queue_name", "channel_pid", "consumer_tag", "ack_required", "prefetch_count", "active", "arguments"), rows)
	case "list_policies":
		x.o.info("Listing policies for vhost \"%s\" ...", vh)
		x.table([]string{"vhost", "name", "pattern", "apply-to", "definition", "priority"}, x.list("/api/policies/"+esc(vh)))
	case "list_global_parameters":
		x.o.info("Listing global runtime parameters ...")
		x.table([]string{"name", "value"}, x.list("/api/global-parameters"))
	case "list_feature_flags":
		x.o.info("Listing feature flags ...")
		x.table(x.columns(1, "name", "state"), x.list("/api/feature-flags"))
	case "enable_feature_flag":
		x.need(1, "enable_feature_flag <name|all>")
		x.o.info("Enabling feature flag \"%s\" ...", x.arg(1))
		if x.arg(1) != "all" {
			x.do(http.MethodPut, "/api/feature-flags/"+esc(x.arg(1))+"/enable", map[string]any{}, nil)
		}
	case "list_parameters":
		x.o.info("Listing runtime parameters for vhost \"%s\" ...", vh)
		if err := x.c.call(http.MethodGet, "/api/vhosts/"+esc(vh), nil, nil); err != nil {
			var ae *apiError
			if errors.As(err, &ae) && ae.status == http.StatusNotFound {
				fmt.Fprintf(os.Stderr, "Virtual host '%s' does not exist\n", vh)
				os.Exit(exitDataErr)
			}
			x.exitErr(err)
		}
		var rows []map[string]any
		for _, r := range x.list("/api/parameters") {
			if r["vhost"] == vh {
				rows = append(rows, r)
			}
		}
		sort.SliceStable(rows, func(i, j int) bool {
			return formatValue(rows[i]["component"])+"\x00"+formatValue(rows[i]["name"]) < formatValue(rows[j]["component"])+"\x00"+formatValue(rows[j]["name"])
		})
		if x.o.json() {
			items := make([]json.RawMessage, 0, len(rows))
			for _, r := range rows {
				value, _ := json.Marshal(r["value"])
				item, _ := json.Marshal(struct {
					Name      any    `json:"name"`
					Value     string `json:"value"`
					Component any    `json:"component"`
				}{r["name"], string(value), r["component"]})
				items = append(items, item)
			}
			writeJSONStream(items)
			break
		}
		x.table([]string{"component", "name", "value"}, rows)
	case "set_parameter":
		x.need(3, "set_parameter [-p <vhost>] <component_name> <name> <value>")
		x.o.info("Setting runtime parameter \"%s\" for component \"%s\" to \"%s\" in vhost \"%s\" ...", x.arg(2), x.arg(1), x.arg(3), vh)
		dec := json.NewDecoder(strings.NewReader(x.arg(3)))
		dec.UseNumber()
		var value any
		if dec.Decode(&value) != nil || dec.More() {
			fail(exitUnavailable, "Could not parse JSON document: {error,{failed_to_decode_json,<<%q>>}}", x.arg(3))
		}
		x.doPolicy(http.MethodPut, "/api/parameters/"+esc(x.arg(1))+"/"+esc(vh)+"/"+esc(x.arg(2)), map[string]any{"value": value})
	case "clear_parameter":
		x.need(2, "clear_parameter [-p <vhost>] <component_name> <name>")
		x.o.info("Clearing runtime parameter \"%s\" for component \"%s\" on vhost \"%s\" ...", x.arg(2), x.arg(1), vh)
		x.doPolicy(http.MethodDelete, "/api/parameters/"+esc(x.arg(1))+"/"+esc(vh)+"/"+esc(x.arg(2)), nil)
	case "shovel_status":
		x.o.info("Shovel status on node %s", x.node)
		x.shovelStatus(x.list("/api/shovels"))
	case "restart_shovel":
		x.need(1, "restart_shovel [-p <vhost>] <name>")
		x.o.info("Restarting dynamic Shovel %s in virtual host %s on node %s", x.arg(1), vh, x.node)
		if err := x.c.call(http.MethodDelete, "/api/shovels/vhost/"+esc(vh)+"/"+esc(x.arg(1))+"/restart", nil, nil); err != nil {
			var ae *apiError
			if errors.As(err, &ae) && ae.status == http.StatusNotFound {
				fail(exitUnavailable, "Shovel with the given name was not found on the target node '%s' and / or virtual host '%s'", x.node, vh)
			}
			x.exitErr(err)
		}
	case "federation_status":
		onlyDown := x.o.flags["only-down"] == "true"
		if onlyDown {
			x.o.info("Listing federation links which are down on node %s...", x.node)
		} else {
			x.o.info("Listing federation links on node %s...", x.node)
		}
		path := "/api/federation-links"
		if onlyDown {
			path += "/state/down"
		}
		x.federationStatus(x.list(path))
	case "restart_federation_link":
		x.need(1, "restart_federation_link <link_id>")
		x.o.info("Restarting federation link %s on node %s", x.arg(1), x.node)
		var vhost string
		for _, l := range x.list("/api/federation-links") {
			if l["id"] == x.arg(1) {
				vhost = formatValue(l["vhost"])
			}
		}
		if vhost == "" {
			fail(exitUnavailable, "Link with the given ID was not found")
		}
		x.do(http.MethodDelete, "/api/federation-links/vhost/"+esc(vhost)+"/"+esc(x.arg(1))+"/"+esc(x.node)+"/restart", nil, nil)
	case "delete_shovel":
		x.need(1, "delete_shovel [-p <vhost>] <name>")
		x.o.info("Deleting shovel %s in vhost %s", x.arg(1), vh)
		found := false
		for _, r := range x.list("/api/shovels/" + esc(vh)) {
			if r["name"] == x.arg(1) {
				found = true
			}
		}
		x.do(http.MethodDelete, "/api/shovels/vhost/"+esc(vh)+"/"+esc(x.arg(1)), nil, nil)
		if !found {
			fail(exitUnavailable, "Shovel with the given name was not found on the target node '%s' and/or virtual host '%s'. "+
				"It may be failing to connect and report its state, will delete its runtime parameter...", x.node, vh)
		}
	case "list_operator_policies":
		x.o.info("Listing operator policy overrides for vhost \"%s\" ...", vh)
		x.table([]string{"vhost", "name", "pattern", "apply-to", "definition", "priority"}, x.list("/api/operator-policies/"+esc(vh)))
	case "list_deprecated_features":
		path := "/api/deprecated-features"
		if x.o.flags["used"] == "true" {
			x.o.info("Listing deprecated features in use ...")
			path += "/used"
		} else {
			x.o.info("Listing deprecated features ...")
		}
		x.table([]string{"name", "deprecation_phase", "state"}, x.list(path))
	case "list_vhost_limits":
		if x.o.flags["global"] == "true" {
			x.o.info("Listing limits for all vhosts ...")
			x.tableOrBlank([]string{"vhost", "limits"}, renameKey(x.list("/api/vhost-limits"), "value", "limits"))
			break
		}
		x.o.info("Listing limits for vhost \"%s\" ...", vh)
		rows := x.list("/api/vhost-limits/" + esc(vh))
		if len(rows) == 0 {
			fmt.Println()
			break
		}
		writeJSONOut(rows[0]["value"])
	case "trace_on", "trace_off":
		on := cmd == "trace_on"
		if on {
			x.o.info("Starting tracing for vhost \"%s\" ...", vh)
		} else {
			x.o.info("Stopping tracing for vhost \"%s\" ...", vh)
		}
		var cur map[string]any
		x.do(http.MethodGet, "/api/vhosts/"+esc(vh), nil, &cur)
		x.do(http.MethodPut, "/api/vhosts/"+esc(vh), map[string]any{
			"description": cur["description"], "tags": cur["tags"],
			"default_queue_type": cur["default_queue_type"], "tracing": on,
		}, nil)
	case "set_vhost_limits":
		x.need(1, "set_vhost_limits [-p <vhost>] <definition>")
		x.o.info("Setting vhost limits to \"%s\" for vhost \"%s\" ...", x.arg(1), vh)
		x.replaceLimits("/api/vhost-limits/"+esc(vh), x.arg(1))
	case "clear_vhost_limits":
		x.o.info("Clearing vhost \"%s\" limits ...", vh)
		for name := range x.currentLimits("/api/vhost-limits/" + esc(vh)) {
			x.do(http.MethodDelete, "/api/vhost-limits/"+esc(vh)+"/"+esc(name), nil, nil)
		}
	case "list_user_limits":
		if x.o.flags["global"] == "true" {
			x.o.info("Listing limits for all users ...")
			x.tableOrBlank([]string{"user", "limits"}, renameKey(x.list("/api/user-limits"), "value", "limits"))
			break
		}
		user := x.o.flags["user"]
		if user == "" {
			user = x.cfg.DefaultUser
		}
		if user == "" {
			user = "guest"
		}
		x.o.info("Listing limits for user \"%s\" ...", user)
		limits := x.currentLimits("/api/user-limits/" + esc(user))
		if limits == nil {
			limits = map[string]any{}
		}
		writeJSONOut(limits)
	case "set_user_limits":
		x.need(2, "set_user_limits <username> <definition>")
		x.o.info("Setting user limits to \"%s\" for user \"%s\" ...", x.arg(2), x.arg(1))
		x.replaceLimits("/api/user-limits/"+esc(x.arg(1)), x.arg(2))
	case "clear_user_limits":
		x.need(2, "clear_user_limits <username> <limit|all>")
		if x.arg(2) == "all" {
			x.o.info("Clearing all limits for user \"%s\" ...", x.arg(1))
			for name := range x.currentLimits("/api/user-limits/" + esc(x.arg(1))) {
				x.do(http.MethodDelete, "/api/user-limits/"+esc(x.arg(1))+"/"+esc(name), nil, nil)
			}
			break
		}
		x.o.info("Clearing \"%s\" limit for user \"%s\" ...", x.arg(2), x.arg(1))
		x.do(http.MethodDelete, "/api/user-limits/"+esc(x.arg(1))+"/"+esc(x.arg(2)), nil, nil)
	case "list_topic_permissions":
		x.o.info("Listing topic permissions for vhost \"%s\" ...", vh)
		x.tableOrBlank([]string{"user", "exchange", "write", "read"}, x.list("/api/vhosts/"+esc(vh)+"/topic-permissions"))
	case "list_user_topic_permissions":
		x.need(1, "list_user_topic_permissions <username>")
		x.o.info("Listing topic permissions for user \"%s\" ...", x.arg(1))
		x.o.noHeaders = true
		x.tableOrBlank([]string{"vhost", "exchange", "write", "read"}, x.list("/api/users/"+esc(x.arg(1))+"/topic-permissions"))
	case "set_topic_permissions":
		x.need(4, "set_topic_permissions [-p <vhost>] <username> <exchange> <write> <read>")
		x.o.info("Setting topic permissions on \"%s\" for user \"%s\" in vhost \"%s\" ...", x.arg(2), x.arg(1), vh)
		x.do(http.MethodPut, "/api/topic-permissions/"+esc(vh)+"/"+esc(x.arg(1)),
			map[string]any{"exchange": x.arg(2), "write": x.arg(3), "read": x.arg(4)}, nil)
	case "clear_topic_permissions":
		x.need(1, "clear_topic_permissions [-p <vhost>] <username> [<exchange>]")
		if len(x.o.args) > 2 {
			x.o.info("Clearing topic permissions on \"%s\" for user \"%s\" in vhost \"%s\" ...", x.arg(2), x.arg(1), vh)
			x.do(http.MethodDelete, "/api/topic-permissions/"+esc(vh)+"/"+esc(x.arg(1))+"/"+esc(x.arg(2)), nil, nil)
			break
		}
		x.o.info("Clearing topic permissions for user \"%s\" in vhost \"%s\" ...", x.arg(1), vh)
		if err := x.c.call(http.MethodDelete, "/api/topic-permissions/"+esc(vh)+"/"+esc(x.arg(1)), nil, nil); err != nil {
			var ae *apiError
			if !errors.As(err, &ae) || ae.status != http.StatusNotFound {
				x.exitErr(err)
			}
		}

	case "add_user":
		x.need(2, "add_user <username> <password>")
		x.o.info("Adding user \"%s\" ...", x.arg(1))
		if err := x.c.call(http.MethodGet, "/api/users/"+esc(x.arg(1)), nil, nil); err == nil {
			fail(exitSoftware, "User \"%s\" already exists", x.arg(1))
		}
		x.do(http.MethodPut, "/api/users/"+esc(x.arg(1)), map[string]any{"password": x.arg(2), "tags": ""}, nil)
		x.o.info("Done. Don't forget to grant the user permissions to some virtual hosts! See 'rabbitmqctl help set_permissions' to learn more.")
	case "delete_user":
		x.need(1, "delete_user <username>")
		x.o.info("Deleting user \"%s\" ...", x.arg(1))
		x.do(http.MethodDelete, "/api/users/"+esc(x.arg(1)), nil, nil)
	case "change_password":
		x.need(2, "change_password <username> <password>")
		x.o.info("Changing password for user \"%s\" ...", x.arg(1))
		var u map[string]any
		x.do(http.MethodGet, "/api/users/"+esc(x.arg(1)), nil, &u)
		x.do(http.MethodPut, "/api/users/"+esc(x.arg(1)), map[string]any{"password": x.arg(2), "tags": u["tags"]}, nil)
	case "clear_password":
		x.need(1, "clear_password <username>")
		x.o.info("Clearing password for user \"%s\" ...", x.arg(1))
		var u map[string]any
		x.do(http.MethodGet, "/api/users/"+esc(x.arg(1)), nil, &u)
		x.do(http.MethodPut, "/api/users/"+esc(x.arg(1)), map[string]any{"password_hash": "", "tags": u["tags"]}, nil)
	case "authenticate_user":
		x.need(2, "authenticate_user <username> <password>")
		x.o.info("Authenticating user \"%s\" ...", x.arg(1))
		if err := x.c.call(http.MethodPost, "/api/cli/authenticate", map[string]any{"user": x.arg(1), "password": x.arg(2)}, nil); err != nil {
			var ae *apiError
			if errors.As(err, &ae) && ae.status == http.StatusUnauthorized {
				fail(exitDataErr, "Error: failed to authenticate user \"%s\"\nUser \"%s\" can't be authenticated", x.arg(1), x.arg(1))
			}
			x.exitErr(err)
		}
		// RabbitMQ prints the result even with --quiet.
		if !x.o.silent {
			fmt.Println("Success")
		}
	case "set_user_tags":
		x.need(1, "set_user_tags <username> <tag> [...]")
		tags := x.o.args[2:]
		x.o.info("Setting tags for user \"%s\" to [%s] ...", x.arg(1), strings.Join(tags, ", "))
		x.do(http.MethodGet, "/api/users/"+esc(x.arg(1)), nil, nil)
		x.do(http.MethodPut, "/api/users/"+esc(x.arg(1)), map[string]any{"tags": strings.Join(tags, ",")}, nil)
	case "set_permissions":
		x.need(4, "set_permissions [-p <vhost>] <username> <conf> <write> <read>")
		x.o.info("Setting permissions for user \"%s\" in vhost \"%s\" ...", x.arg(1), vh)
		if err := x.c.call(http.MethodGet, "/api/users/"+esc(x.arg(1)), nil, nil); err != nil {
			var ae *apiError
			if errors.As(err, &ae) && ae.status == http.StatusNotFound {
				fail(exitDataErr, "User \"%s\" does not exist", x.arg(1))
			}
			x.exitErr(err)
		}
		x.do(http.MethodPut, "/api/permissions/"+esc(vh)+"/"+esc(x.arg(1)),
			map[string]any{"configure": x.arg(2), "write": x.arg(3), "read": x.arg(4)}, nil)
	case "clear_permissions":
		x.need(1, "clear_permissions [-p <vhost>] <username>")
		x.o.info("Clearing permissions for user \"%s\" in vhost \"%s\" ...", x.arg(1), vh)
		x.do(http.MethodDelete, "/api/permissions/"+esc(vh)+"/"+esc(x.arg(1)), nil, nil)
	case "add_vhost":
		x.need(1, "add_vhost <vhost> [--description <text>] [--tags <tags>] [--default-queue-type <type>]")
		x.o.info("Adding vhost \"%s\" ...", x.arg(1))
		x.do(http.MethodPut, "/api/vhosts/"+esc(x.arg(1)), map[string]any{
			"description": x.o.flags["description"], "tags": x.o.flags["tags"],
			"default_queue_type": x.o.flags["default-queue-type"],
		}, nil)
	case "delete_vhost":
		x.need(1, "delete_vhost <vhost>")
		x.o.info("Deleting vhost \"%s\" ...", x.arg(1))
		x.do(http.MethodDelete, "/api/vhosts/"+esc(x.arg(1)), nil, nil)
	case "set_policy":
		x.need(3, "set_policy [-p <vhost>] [--priority <n>] [--apply-to <kind>] <name> <pattern> <definition>")
		priority := 0
		if p := x.o.flags["priority"]; p != "" {
			priority, _ = strconv.Atoi(p)
		}
		applyTo := x.o.flags["apply-to"]
		if applyTo == "" {
			applyTo = "all"
		}
		var def map[string]any
		if err := json.Unmarshal([]byte(x.arg(3)), &def); err != nil {
			fail(exitDataErr, "Could not parse JSON document: %v", err)
		}
		x.o.info("Setting policy \"%s\" for pattern \"%s\" to \"%s\" with priority \"%d\" for vhost \"%s\" ...", x.arg(1), x.arg(2), x.arg(3), priority, vh)
		x.doPolicy(http.MethodPut, "/api/policies/"+esc(vh)+"/"+esc(x.arg(1)), map[string]any{
			"pattern": x.arg(2), "definition": def, "priority": priority, "apply-to": applyTo,
		})
	case "clear_policy":
		x.need(1, "clear_policy [-p <vhost>] <name>")
		x.o.info("Clearing policy \"%s\" on vhost \"%s\" ...", x.arg(1), vh)
		x.doPolicy(http.MethodDelete, "/api/policies/"+esc(vh)+"/"+esc(x.arg(1)), nil)
	case "set_operator_policy":
		x.need(3, "set_operator_policy [-p <vhost>] [--priority <n>] [--apply-to <kind>] <name> <pattern> <definition>")
		priority := 0
		if p := x.o.flags["priority"]; p != "" {
			priority, _ = strconv.Atoi(p)
		}
		applyTo := x.o.flags["apply-to"]
		if applyTo == "" {
			applyTo = "all"
		}
		var def map[string]any
		if err := json.Unmarshal([]byte(x.arg(3)), &def); err != nil {
			fail(exitDataErr, "Could not parse JSON document: %v", err)
		}
		x.o.info("Setting operator policy override \"%s\" for pattern \"%s\" to \"%s\" with priority \"%d\" for vhost \"%s\" ...", x.arg(1), x.arg(2), x.arg(3), priority, vh)
		x.doPolicy(http.MethodPut, "/api/operator-policies/"+esc(vh)+"/"+esc(x.arg(1)), map[string]any{
			"pattern": x.arg(2), "definition": def, "priority": priority, "apply-to": applyTo,
		})
	case "clear_operator_policy":
		x.need(1, "clear_operator_policy [-p <vhost>] <name>")
		x.o.info("Clearing operator policy \"%s\" on vhost \"%s\" ...", x.arg(1), vh)
		x.doPolicy(http.MethodDelete, "/api/operator-policies/"+esc(vh)+"/"+esc(x.arg(1)), nil)
	case "purge_queue":
		x.need(1, "purge_queue [-p <vhost>] <queue>")
		x.o.info("Purging queue '%s' in vhost '%s' ...", x.arg(1), vh)
		x.do(http.MethodDelete, "/api/queues/"+esc(vh)+"/"+esc(x.arg(1))+"/contents", nil, nil)
	case "delete_queue":
		x.need(1, "delete_queue [-p <vhost>] <queue> [--if-empty] [--if-unused]")
		x.o.info("Deleting queue '%s' on vhost '%s' ...", x.arg(1), vh)
		var q map[string]any
		x.do(http.MethodGet, "/api/queues/"+esc(vh)+"/"+esc(x.arg(1)), nil, &q)
		query := []string{}
		if x.o.flags["if-empty"] == "true" || x.o.flags["e"] == "true" {
			query = append(query, "if-empty=true")
		}
		if x.o.flags["if-unused"] == "true" || x.o.flags["u"] == "true" {
			query = append(query, "if-unused=true")
		}
		path := "/api/queues/" + esc(vh) + "/" + esc(x.arg(1))
		if len(query) > 0 {
			path += "?" + strings.Join(query, "&")
		}
		x.do(http.MethodDelete, path, nil, nil)
		x.o.info("Queue was successfully deleted with %s messages", formatValue(q["messages"]))
	case "join_cluster":
		x.need(1, "join_cluster [--disc|--ram] <existing_cluster_member>")
		target := x.arg(len(x.o.args) - 1)
		if !strings.Contains(target, "@") {
			target = "rabbit@" + target
		}
		x.o.info("Clustering node %s with %s", x.node, target)
		x.do(http.MethodPost, "/api/cli/join-cluster", map[string]any{"node": target}, nil)
	case "forget_cluster_node":
		x.need(1, "forget_cluster_node [--offline] <existing_cluster_member_node>")
		target := x.arg(len(x.o.args) - 1)
		if !strings.Contains(target, "@") {
			target = "rabbit@" + target
		}
		x.o.info("Removing node %s from the cluster", target)
		x.do(http.MethodPost, "/api/cli/forget-cluster-node", map[string]any{"node": target}, nil)
	case "stop_app":
		// The node keeps serving: join_cluster does not need it stopped.
		x.o.info("Stopping rabbit application on node %s ...", x.node)
		x.do(http.MethodGet, "/api/overview", nil, nil)
	case "start_app":
		x.o.info("Starting node %s ...", x.node)
		x.do(http.MethodGet, "/api/overview", nil, nil)
	case "set_cluster_name":
		x.need(1, "set_cluster_name <name>")
		x.o.info("Setting cluster name to %s ...", x.arg(1))
		x.do(http.MethodPut, "/api/cluster-name", map[string]any{"name": x.arg(1)}, nil)
	case "close_connection":
		x.need(2, "close_connection <connection name> <reason>")
		x.o.info("Closing connection %s, reason: %s...", x.arg(1), x.arg(2))
		x.closeConnection(x.arg(1), x.arg(2))
	case "close_all_connections":
		x.need(1, "close_all_connections [-p <vhost>] <reason>")
		x.o.info("Closing all connections ...")
		path := "/api/connections"
		if x.o.flags["vhost"] != "" {
			path = "/api/vhosts/" + esc(vh) + "/connections"
		}
		for _, c := range x.list(path) {
			x.closeConnection(formatValue(c["name"]), x.arg(1))
		}
	case "import_definitions":
		x.need(1, "import_definitions <file>")
		x.o.info("Importing definitions in JSON from a file at \"%s\" ...", x.arg(1))
		data, err := readInput(x.arg(1))
		if err != nil {
			fail(exitDataErr, "%v", err)
		}
		x.do(http.MethodPost, "/api/definitions", json.RawMessage(data), nil)
		x.o.info("Successfully started definition import. This process is asynchronous and can take some time.")
	case "export_definitions":
		x.need(1, "export_definitions <file|->")
		var defs json.RawMessage
		x.do(http.MethodGet, "/api/definitions", nil, &defs)
		if x.arg(1) == "-" {
			fmt.Println(string(defs))
			return
		}
		x.o.info("Exporting definitions in JSON to a file at \"%s\" ...", x.arg(1))
		if err := os.WriteFile(x.arg(1), append(defs, '\n'), 0o600); err != nil {
			fail(exitSoftware, "%v", err)
		}
	case "stop", "shutdown":
		x.stop(cmd)
	case "set_vm_memory_high_watermark":
		x.setMemoryWatermark()
	case "set_disk_free_limit":
		x.setDiskFreeLimit()
	default:
		x.unsupported(cmd)
	}
}

func (x *cli) unsupported(cmd string) {
	switch cmd {
	case "update_cluster_nodes", "change_cluster_node_type", "reset", "force_reset", "rename_cluster_node", "eval":
		fail(exitUsage, "'%s' is not supported by BunnyMQ", cmd)
	}
	usageError(x.o, fmt.Sprintf("command '%s' not found", cmd))
}

func renameKey(rows []map[string]any, from, to string) []map[string]any {
	for _, r := range rows {
		r[to] = r[from]
	}
	return rows
}

func readInput(path string) ([]byte, error) {
	if path == "-" {
		return io.ReadAll(os.Stdin)
	}
	return os.ReadFile(path)
}

func (x *cli) closeConnection(name, reason string) {
	req, _ := http.NewRequest(http.MethodDelete, "http://localhost/api/connections/"+esc(name), nil)
	req.Header.Set("X-Reason", reason)
	res, err := x.c.http.Do(req)
	if err != nil {
		x.exitErr(errNodeDown)
	}
	res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		fail(exitDataErr, "connection %s not found", name)
	}
}

func (x *cli) ping() {
	x.o.info("Will ping %s. This only checks if the OS process is running and registered with epmd. Timeout: %d ms.", x.node, x.o.timeout.Milliseconds())
	if err := x.c.call(http.MethodGet, "/api/overview", nil, nil); err != nil {
		fmt.Fprintf(os.Stderr, "Error:\nFailed to connect and authenticate to %s in %d ms\n", x.node, x.o.timeout.Milliseconds())
		os.Exit(exitUnavailable)
	}
	if x.o.json() {
		writeJSONOut(map[string]any{"result": "ok"})
		return
	}
	fmt.Println("Ping succeeded")
}

// awaitStartup polls the control socket until the broker answers, up to the
// timeout (300 s by default, as in RabbitMQ).
func (x *cli) awaitStartup() {
	timeout := x.o.timeout
	if x.o.flags["timeout"] == "" {
		timeout = 300 * time.Second
	}
	x.o.info("Will wait for the RabbitMQ application to boot on node %s ...", x.node)
	deadline := time.Now().Add(timeout)
	for {
		if err := x.c.call(http.MethodGet, "/api/overview", nil, nil); err == nil {
			return
		}
		if time.Now().After(deadline) {
			fmt.Fprintf(os.Stderr, "Error:\nRabbitMQ did not start on node %s within %s\n", x.node, timeout)
			os.Exit(exitTempFail)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (x *cli) stop(cmd string) {
	var nodes []map[string]any
	x.do(http.MethodGet, "/api/nodes", nil, &nodes)
	if len(nodes) == 0 {
		x.exitErr(errNodeDown)
	}
	pid, err := strconv.Atoi(formatValue(nodes[0]["os_pid"]))
	if err != nil {
		fail(exitSoftware, "cannot find the broker process")
	}
	x.o.info("Stopping and halting node %s ...", x.node)
	if cmd == "shutdown" {
		x.o.info("Shutting down RabbitMQ node %s running at PID %d", x.node, pid)
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		fail(exitSoftware, "cannot stop the broker: %v", err)
	}
	for i := 0; i < int(x.o.timeout/(100*time.Millisecond)); i++ {
		if syscall.Kill(pid, 0) != nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

type statusData struct {
	overview map[string]any
	node     map[string]any
}

func (x *cli) fetchStatus() statusData {
	var sd statusData
	x.do(http.MethodGet, "/api/overview", nil, &sd.overview)
	x.do(http.MethodGet, "/api/nodes/"+esc(formatValue(sd.overview["node"])), nil, &sd.node)
	return sd
}

func (x *cli) status() {
	sd := x.fetchStatus()
	if x.o.json() {
		writeJSONOut(map[string]any{
			"pid": sd.node["os_pid"], "os": "Linux", "uptime": sd.node["uptime"],
			"rabbitmq_version": sd.overview["rabbitmq_version"], "product_name": sd.overview["product_name"],
			"product_version": sd.overview["product_version"], "erlang_version": "none",
			"node_name": sd.overview["node"], "is_under_maintenance": false,
			"enabled_plugins": sd.node["enabled_plugins"], "listeners": sd.overview["listeners"],
			"memory":                         map[string]any{"total": map[string]any{"rss": sd.node["mem_used"]}},
			"vm_memory_high_watermark_limit": sd.node["mem_limit"], "disk_free": sd.node["disk_free"],
			"disk_free_limit": sd.node["disk_free_limit"], "alarms": alarmObjects(sd.node),
			"vm_memory_high_watermark_setting": x.watermarkSetting(),
			"data_directory":                   sd.node["db_dir"], "config_files": []any{}, "log_files": []any{"<stdout>"},
		})
		return
	}
	x.o.info("Status of node %s ...", x.node)
	uptime, _ := strconv.ParseFloat(formatValue(sd.node["uptime"]), 64)
	fmt.Printf("Runtime\n\nOS PID: %s\nOS: Linux\nUptime (seconds): %d\nIs under maintenance?: false\n"+
		"RabbitMQ version: %s\nRabbitMQ release series support status: see https://www.rabbitmq.com/release-information\n"+
		"Node name: %s\nErlang configuration: none (BunnyMQ is written in Go)\nCrypto library: %s\nErlang processes: %s used, %s limit\n\n",
		formatValue(sd.node["os_pid"]), int(uptime/1000), formatValue(sd.overview["rabbitmq_version"]),
		formatValue(sd.overview["node"]), formatValue(sd.node["crypto_lib_version"]),
		formatValue(sd.node["proc_used"]), formatValue(sd.node["proc_total"]))
	fmt.Printf("Plugins\n\nEnabled plugin file: %s\nEnabled plugins:\n\n", config.EnabledPluginsFile())
	for _, p := range anyList(sd.node["enabled_plugins"]) {
		fmt.Printf(" * %s\n", formatValue(p))
	}
	fmt.Printf("\nData directory\n\nNode data directory: %s\n\nConfig files\n\n", formatValue(sd.node["db_dir"]))
	for _, f := range config.RabbitConfigFiles() {
		if _, err := os.Stat(f); err == nil {
			fmt.Printf(" * %s\n", f)
		}
	}
	fmt.Printf("\nLog file(s)\n\n * <stdout>\n\nAlarms\n\n%s\n\nMemory\n\nTotal memory used: %s gb\nCalculation strategy: rss\nMemory high watermark setting: %s, computed to: %s gb\n\n",
		alarmSection(sd.node), gb(sd.node["mem_used"]), x.watermarkText(), gb(sd.node["mem_limit"]))
	fmt.Printf("Free Disk Space\n\nLow free disk space watermark: %s gb\nFree disk space: %s gb\n\n", gb(sd.node["disk_free_limit"]), gb(sd.node["disk_free"]))
	fmt.Printf("Totals\n\nConnection count: %s\nQueue count: %s\nVirtual host count: %d\n\nListeners\n\n",
		formatValue(lookupPath(sd.overview, "object_totals", "connections")), formatValue(lookupPath(sd.overview, "object_totals", "queues")),
		len(x.list("/api/vhosts")))
	x.printListeners(sd.overview["listeners"])
}

func (x *cli) printListeners(v any) {
	for _, l := range anyList(v) {
		m, _ := l.(map[string]any)
		proto := formatValue(m["protocol"])
		fmt.Printf("Interface: [%s], port: %s, protocol: %s, purpose: %s\n",
			strings.Trim(formatValue(m["ip_address"]), "[]"), formatValue(m["port"]), proto, listenerPurpose(proto))
	}
}

func listenerPurpose(proto string) string {
	switch proto {
	case "clustering":
		return "inter-node and CLI tool communication"
	case "amqp":
		return "AMQP 0-9-1 and AMQP 1.0"
	case "amqp/ssl":
		return "AMQP 0-9-1 and AMQP 1.0 over TLS"
	case "mqtt":
		return "MQTT"
	case "mqtt/ssl":
		return "MQTT over TLS"
	case "stomp":
		return "STOMP"
	case "stomp/ssl":
		return "STOMP over TLS"
	case "http":
		return "HTTP API"
	case "http/web-stomp":
		return "STOMP over WebSockets"
	case "http/web-mqtt":
		return "MQTT over WebSockets"
	case "http/prometheus":
		return "Prometheus exporter API over HTTP"
	}
	return proto
}

// gb formats bytes as RabbitMQ's tools do: gigabytes, up to 4 decimals.
func gb(v any) string {
	f, _ := strconv.ParseFloat(formatValue(v), 64)
	return strconv.FormatFloat(math.Round(f/1e5)/1e4, 'f', -1, 64)
}

func anyList(v any) []any {
	l, _ := v.([]any)
	return l
}

func lookupPath(m map[string]any, keys ...string) any {
	var cur any = m
	for _, k := range keys {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[k]
	}
	return cur
}

func (x *cli) clusterStatus() {
	sd := x.fetchStatus()
	ov := sd.overview
	var nodes []map[string]any
	x.do(http.MethodGet, "/api/nodes", nil, &nodes)
	var all, running []string
	cores := map[string]any{}
	versions := map[string]any{}
	maintenance := map[string]any{}
	var alarms []any
	for _, n := range nodes {
		name := formatValue(n["name"])
		all = append(all, name)
		if up, _ := n["running"].(bool); !up {
			continue
		}
		running = append(running, name)
		cores[name] = n["processors"]
		versions[name] = map[string]any{"rabbitmq_version": ov["rabbitmq_version"], "rabbitmq_name": "RabbitMQ", "erlang_version": "none"}
		maintenance[name] = "not under maintenance"
		alarms = append(alarms, alarmObjects(n)...)
	}
	if len(all) == 0 {
		node := formatValue(ov["node"])
		all, running = []string{node}, []string{node}
		cores[node] = runtime.NumCPU()
	}
	slices.Sort(all)
	slices.Sort(running)
	// Each node's listeners, by port as RabbitMQ lists them.
	listeners := map[string][]map[string]any{}
	for _, l := range anyList(ov["listeners"]) {
		m, _ := l.(map[string]any)
		node := formatValue(m["node"])
		listeners[node] = append(listeners[node], map[string]any{"node": node, "port": m["port"], "protocol": m["protocol"],
			"interface": "[" + strings.Trim(formatValue(m["ip_address"]), "[]") + "]", "purpose": listenerPurpose(formatValue(m["protocol"]))})
	}
	for _, ls := range listeners {
		slices.SortStableFunc(ls, func(a, b map[string]any) int {
			return strings.Compare(formatValue(a["port"]), formatValue(b["port"]))
		})
	}
	if alarms == nil {
		alarms = []any{}
	}
	if x.o.json() {
		ls := map[string]any{}
		for n, l := range listeners {
			ls[n] = l
		}
		writeJSONOut(map[string]any{
			"cluster_name": ov["cluster_name"], "cluster_tags": []any{}, "disk_nodes": all,
			"running_nodes": running, "alarms": alarms, "partitions": map[string]any{},
			"listeners": ls, "versions": versions, "cpu_cores": cores, "maintenance_status": maintenance,
			"feature_flags": []any{},
		})
		return
	}
	x.o.info("Cluster status of node %s ...", x.node)
	total := 0
	for _, c := range cores {
		n, _ := strconv.Atoi(formatValue(c))
		total += n
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Basics\n\nCluster name: %s\nTotal CPU cores available cluster-wide: %d\n\nCluster Tags\n\n(none)\n\n",
		formatValue(ov["cluster_name"]), total)
	fmt.Fprintf(&b, "Disk Nodes\n\n%s\n\nRunning Nodes\n\n%s\n\nVersions\n\n", strings.Join(all, "\n"), strings.Join(running, "\n"))
	for _, n := range running {
		fmt.Fprintf(&b, "%s: RabbitMQ %s (BunnyMQ)\n", n, formatValue(ov["rabbitmq_version"]))
	}
	b.WriteString("\nCPU Cores\n\n")
	for _, n := range running {
		fmt.Fprintf(&b, "Node: %s, available CPU cores: %s\n", n, formatValue(cores[n]))
	}
	b.WriteString("\nMaintenance status\n\n")
	for _, n := range running {
		fmt.Fprintf(&b, "Node: %s, status: not under maintenance\n", n)
	}
	fmt.Fprintf(&b, "\nAlarms\n\n%s\n\nNetwork Partitions\n\n(none)\n\nListeners\n\n", alarmSection(sd.node))
	for _, n := range running {
		for _, m := range listeners[n] {
			fmt.Fprintf(&b, "Node: %s, interface: %s, port: %s, protocol: %s, purpose: %s\n", n,
				formatValue(m["interface"]), formatValue(m["port"]), formatValue(m["protocol"]), m["purpose"])
		}
	}
	b.WriteString("\nFeature flags\n\nFlag: implicit_default_bindings, state: enabled\nFlag: quorum_queue, state: enabled\n")
	fmt.Print(b.String())
}

// ---- rabbitmq-diagnostics ----

func runDiagnostics(argv []string) {
	x := newCLI("rabbitmq-diagnostics", argv)
	if len(x.o.args) == 0 {
		usageError(x.o, "no command given")
	}
	switch cmd := x.arg(0); cmd {
	case "ping":
		x.ping()
	case "check_running", "is_running":
		x.o.info("Checking if RabbitMQ is running on node %s ...", x.node)
		x.check("/api/overview", "RabbitMQ on node %s is fully booted and running")
	case "is_booting":
		x.o.info("Asking node %s for its boot status ...", x.node)
		x.do(http.MethodGet, "/api/overview", nil, nil)
		fmt.Println("false")
	case "check_local_alarms":
		// A no-op in RabbitMQ 4.
		x.o.info("This command is DEPRECATED and is a no-op. It will be removed in a future version.")
		x.do(http.MethodGet, "/api/overview", nil, nil)
		if x.o.json() {
			writeJSONOut(map[string]any{"result": "ok"})
		} else if !x.o.silent {
			fmt.Printf("Node %s reported no local alarms\n", x.node)
		}
	case "alarms":
		x.alarms(false)
	case "check_alarms":
		x.alarms(true)
	case "check_virtual_hosts":
		x.o.info("Checking if all vhosts are running on node %s ...", x.node)
		x.check("/api/health/checks/virtual-hosts", "Node %s reported all vhosts as running")
	case "check_port_connectivity":
		x.portConnectivity()
	case "check_port_listener":
		x.need(1, "check_port_listener <port>")
		x.o.info("Checking if there is a listener on port %s on node %s ...", x.arg(1), x.node)
		x.check("/api/health/checks/port-listener/"+esc(x.arg(1)), "A listener for port "+x.arg(1)+" is running on node %s.")
	case "check_protocol_listener":
		x.need(1, "check_protocol_listener <protocol>")
		x.o.info("Checking if there is a listener for protocol %s on node %s ...", x.arg(1), x.node)
		x.check("/api/health/checks/protocol-listener/"+esc(x.arg(1)), "A listener for protocol "+x.arg(1)+" is running on node %s.")
	case "check_certificate_expiration":
		x.o.info("Checking certificate expiration on node %s ...", x.node)
		x.check("/api/health/checks/certificate-expiration/4/weeks", "No certificates are expiring within 4 weeks.%.0s")
	case "check_if_node_is_quorum_critical", "check_if_node_is_mirror_sync_critical", "check_if_any_deprecated_features_are_used":
		x.o.info("Checking node %s ...", x.node)
		x.check("/api/health/checks/node-is-quorum-critical", "Node %s reported no critical conditions")
	case "status":
		x.status()
	case "cluster_status":
		x.clusterStatus()
	case "listeners":
		var ov map[string]any
		x.do(http.MethodGet, "/api/overview", nil, &ov)
		if x.o.json() {
			writeJSONOut(ov["listeners"])
			return
		}
		x.o.info("Asking node %s to report its protocol listeners ...", x.node)
		x.printListeners(ov["listeners"])
	case "server_version":
		var ov map[string]any
		x.do(http.MethodGet, "/api/overview", nil, &ov)
		x.o.info("Asking node %s for its RabbitMQ version...", x.node)
		fmt.Println(formatValue(ov["rabbitmq_version"]))
	case "erlang_version":
		x.do(http.MethodGet, "/api/overview", nil, nil)
		x.o.info("Asking node %s for its Erlang/OTP version...", x.node)
		fmt.Println("none (BunnyMQ is written in Go)")
	case "await_startup":
		x.awaitStartup()
	case "memory_breakdown":
		var mem map[string]any
		x.do(http.MethodGet, "/api/nodes/"+esc(x.cfg.NodeName)+"/memory", nil, &mem)
		x.o.info("Reporting memory breakdown on node %s...", x.node)
		writeJSONOut(mem["memory"])
	case "environment", "log_location":
		x.do(http.MethodGet, "/api/overview", nil, nil)
		fmt.Println("<stdout>")
	default:
		x.unsupported(cmd)
	}
}

// check calls a health check endpoint and prints RabbitMQ's success message,
// or fails with exit code 69 like the RabbitMQ health checks.
func (x *cli) check(path, okFormat string) {
	var res map[string]any
	if err := x.c.call(http.MethodGet, path, nil, &res); err != nil {
		var ae *apiError
		if errors.As(err, &ae) && ae.status == http.StatusServiceUnavailable {
			if x.o.json() {
				writeJSONOut(map[string]any{"result": "error", "message": ae.reason})
			} else {
				fmt.Fprintf(os.Stderr, "Error:\n%s\n", ae.reason)
			}
			os.Exit(exitUnavailable)
		}
		x.exitErr(err)
	}
	msg := fmt.Sprintf(okFormat, x.node)
	if x.o.json() {
		writeJSONOut(map[string]any{"result": "ok", "message": msg})
		return
	}
	if !x.o.silent {
		fmt.Println(msg)
	}
}

// portConnectivity opens a TCP connection to every listener, like
// rabbitmq-diagnostics check_port_connectivity.
func (x *cli) portConnectivity() {
	var ov map[string]any
	x.do(http.MethodGet, "/api/overview", nil, &ov)
	x.o.info("Testing TCP connections to all active listeners on node %s ...", x.node)
	var ports, failed []string
	for _, l := range anyList(ov["listeners"]) {
		m, _ := l.(map[string]any)
		port := formatValue(m["port"])
		conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", port), 3*time.Second)
		if err != nil {
			failed = append(failed, port)
			continue
		}
		conn.Close()
		ports = append(ports, port)
	}
	sort.Strings(ports)
	if len(failed) > 0 {
		fmt.Fprintf(os.Stderr, "Error:\nConnection to ports %s on node %s has failed\n", strings.Join(failed, ", "), x.node)
		os.Exit(exitUnavailable)
	}
	x.o.info("Successfully connected to ports %s on node %s.", strings.Join(ports, ", "), x.node)
	if x.o.json() {
		writeJSONOut(map[string]any{"result": "ok"})
	}
}

// ---- rabbitmq-queues and rabbitmq-upgrade ----

func runQueuesTool(argv []string) {
	x := newCLI("rabbitmq-queues", argv)
	switch cmd := x.arg(0); cmd {
	case "check_if_node_is_quorum_critical", "check_if_node_is_mirror_sync_critical":
		x.check("/api/health/checks/node-is-quorum-critical", "Node %s reported no quorum critical queues")
	case "rebalance":
		x.do(http.MethodPost, "/api/rebalance/queues", map[string]any{}, nil)
		x.o.info("Rebalancing is not needed on a single BunnyMQ node.")
	default:
		x.unsupported(cmd)
	}
}

func runUpgradeTool(argv []string) {
	x := newCLI("rabbitmq-upgrade", argv)
	switch cmd := x.arg(0); cmd {
	case "drain", "revive", "post_upgrade", "await_online_quorum_plus_one", "await_online_synchronized_mirror", "await_quorum_plus_one":
		x.do(http.MethodGet, "/api/overview", nil, nil)
		x.o.info("Node %s: %s has nothing to do on a single BunnyMQ node.", x.node, cmd)
	default:
		x.unsupported(cmd)
	}
}

// alarmLines formats the alarms in effect on a node as RabbitMQ does.
func alarmLines(node map[string]any) []string {
	name := formatValue(node["name"])
	var out []string
	if on, _ := node["mem_alarm"].(bool); on {
		out = append(out, "Memory alarm on node "+name)
	}
	if on, _ := node["disk_free_alarm"].(bool); on {
		out = append(out, "Free disk space alarm on node "+name)
	}
	return out
}

func alarmSection(node map[string]any) string {
	if lines := alarmLines(node); len(lines) > 0 {
		return strings.Join(lines, "\n")
	}
	return "(none)"
}

// alarmObjects lists the alarms in effect as status --formatter json does.
func alarmObjects(node map[string]any) []any {
	out := []any{}
	for _, a := range [][2]string{{"mem_alarm", "memory"}, {"disk_free_alarm", "disk"}} {
		if on, _ := node[a[0]].(bool); on {
			out = append(out, map[string]any{"node": node["name"], "type": "resource_limit", "resource": a[1]})
		}
	}
	return out
}

// watermarkSetting returns the node's memory high watermark setting, as
// {"relative": f} or {"absolute": n}.
func (x *cli) watermarkSetting() map[string]any {
	var res struct {
		Setting map[string]any `json:"vm_memory_high_watermark"`
	}
	x.do(http.MethodGet, "/api/cli/alarm-limits", nil, &res)
	return res.Setting
}

func (x *cli) watermarkText() string {
	setting := x.watermarkSetting()
	if abs, ok := setting["absolute"]; ok {
		return gb(abs) + " gb"
	}
	return formatValue(setting["relative"]) + " of available memory"
}

// alarms implements rabbitmq-diagnostics alarms and check_alarms; the check
// fails with exit code 69 while an alarm is in effect.
func (x *cli) alarms(check bool) {
	if check {
		x.o.info("Asking node %s to report any local resource alarms ...", x.node)
	} else {
		x.o.info("Asking node %s to report any known resource alarms ...", x.node)
	}
	sd := x.fetchStatus()
	lines := alarmLines(sd.node)
	if len(lines) == 0 {
		switch {
		case x.o.json() && check:
			writeJSONOut(map[string]any{"result": "ok"})
		case x.o.json():
			writeJSONOut(map[string]any{"node": x.node, "result": "ok", "alarms": []any{}})
		case !x.o.silent:
			fmt.Printf("Node %s reported no alarms, local or clusterwide\n", x.node)
		}
		return
	}
	if x.o.json() {
		result := "ok"
		if check {
			result = "error"
		}
		writeJSONOut(map[string]any{"global": []any{}, "local": lines, "message": "Node " + x.node + " reported alarms", "result": result})
	} else {
		out := os.Stdout
		if check {
			out = os.Stderr
		}
		for _, l := range lines {
			fmt.Fprintln(out, l)
		}
	}
	if check {
		os.Exit(exitUnavailable)
	}
}

// badArgument fails like RabbitMQ's argument validation.
func (x *cli) badArgument(detail, usage string) {
	msg := "Bad argument."
	if detail != "" {
		msg = "Bad argument: " + detail
	}
	fmt.Fprintf(os.Stderr, "Error (argument validation): %s\nArguments given:\n\t%s\n\nUsage\n\n%s [--node <node>] [--longnames] [--quiet] %s\n",
		msg, strings.Join(x.o.args, " "), x.o.tool, usage)
	os.Exit(exitDataErr)
}

func (x *cli) setMemoryWatermark() {
	const usage = "set_vm_memory_high_watermark <fraction> | absolute <value>"
	args := x.o.args[1:]
	body := map[string]any{}
	switch {
	case len(args) == 2 && args[0] == "absolute":
		n, err := config.ParseByteSize(args[1])
		if err != nil {
			x.badArgument("", usage)
		}
		body["memory_absolute"] = n
		x.o.info("Setting memory threshold on %s to %s bytes ...", x.node, args[1])
	case len(args) == 1:
		f, err := strconv.ParseFloat(args[0], 64)
		if err != nil {
			x.badArgument("", usage)
		}
		if f < 0 || f > 1 {
			x.badArgument("The threshold should be a fraction between 0.0 and 1.0", usage)
		}
		body["memory_relative"] = f
		x.o.info("Setting memory threshold on %s to %s ...", x.node, args[0])
	default:
		x.badArgument("", usage)
	}
	x.do(http.MethodPut, "/api/cli/alarm-limits", body, nil)
}

func (x *cli) setDiskFreeLimit() {
	const usage = "set_disk_free_limit <disk_limit> | mem_relative <fraction>"
	args := x.o.args[1:]
	body := map[string]any{}
	switch {
	case len(args) == 2 && args[0] == "mem_relative":
		f, err := strconv.ParseFloat(args[1], 64)
		if err != nil || f < 0 {
			x.badArgument("", usage)
		}
		body["disk_relative"] = f
		x.o.info("Setting disk free limit on %s to %s times the total RAM ...", x.node, args[1])
	case len(args) == 1:
		n, err := config.ParseByteSize(args[0])
		if err != nil {
			x.badArgument("", usage)
		}
		body["disk_absolute"] = n
		x.o.info("Setting disk free limit on %s to %s bytes ...", x.node, args[0])
	default:
		x.badArgument("", usage)
	}
	x.do(http.MethodPut, "/api/cli/alarm-limits", body, nil)
}

// shovelStatus prints shovel_status as rabbitmqctl does: the header comes
// from the first shovel, and every row lists its own fields.
func (x *cli) shovelStatus(rows []map[string]any) {
	lines := make([][][2]string, 0, len(rows))
	for _, r := range rows {
		var f [][2]string
		add := func(k string, v any) { f = append(f, [2]string{k, formatValue(v)}) }
		if r["state"] == "terminated" {
			add("name", r["name"])
			add("type", r["type"])
			add("state", r["state"])
			add("source", r["src_uri"])
			add("destination", r["dest_uri"])
			add("vhost", r["vhost"])
			add("termination_reason", fmt.Sprintf("%q", formatValue(r["reason"])))
			add("last_changed", r["timestamp"])
		} else {
			for _, k := range []string{"name", "pending", "type", "state"} {
				add(k, r[k])
			}
			add("source", r["src_uri"])
			add("destination", r["dest_uri"])
			add("vhost", r["vhost"])
			add("termination_reason", "")
			add("destination_protocol", r["dest_protocol"])
			add("source_protocol", r["src_protocol"])
			add("last_changed", r["timestamp"])
			for _, k := range []string{"src_queue", "src_exchange", "src_exchange_key", "dest_queue", "dest_exchange", "dest_exchange_key"} {
				if v, ok := r[k]; ok {
					k = strings.Replace(strings.Replace(k, "src_", "source_", 1), "dest_", "destination_", 1)
					add(k, v)
				}
			}
			for _, k := range []string{"remaining", "remaining_unacked", "forwarded"} {
				add(k, r[k])
			}
		}
		lines = append(lines, f)
	}
	if x.o.json() {
		out := make([]json.RawMessage, 0, len(lines))
		for i, f := range lines {
			var b strings.Builder
			b.WriteByte('{')
			for j, kv := range f {
				if j > 0 {
					b.WriteByte(',')
				}
				k, _ := json.Marshal(kv[0])
				v, _ := json.Marshal(rows[i][statusKey(kv[0])])
				if kv[0] == "termination_reason" {
					v, _ = json.Marshal(formatValue(rows[i]["reason"]))
				}
				b.Write(k)
				b.WriteByte(':')
				b.Write(v)
			}
			b.WriteByte('}')
			out = append(out, json.RawMessage(b.String()))
		}
		writeJSONStream(out)
		return
	}
	for i, f := range lines {
		if i == 0 && !x.o.silent && !x.o.noHeaders {
			names := make([]string, len(f))
			for j, kv := range f {
				names[j] = kv[0]
			}
			fmt.Println(strings.Join(names, "\t"))
		}
		vals := make([]string, len(f))
		for j, kv := range f {
			vals[j] = kv[1]
		}
		fmt.Println(strings.Join(vals, "\t"))
	}
}

// statusKey maps a shovel_status column to its /api/shovels field.
func statusKey(col string) string {
	switch col {
	case "source":
		return "src_uri"
	case "destination":
		return "dest_uri"
	case "last_changed":
		return "timestamp"
	}
	col = strings.Replace(col, "source_", "src_", 1)
	return strings.Replace(col, "destination_", "dest_", 1)
}

// federationStatusKeys are federation_status's fields, in the order
// rabbitmqctl prints them.
var federationStatusKeys = []string{"error", "id", "status", "type", "exchange", "queue", "uri", "vhost",
	"last_changed", "local_connection", "upstream_exchange", "upstream_queue", "upstream"}

// federationStatus prints federation_status: a JSON array with --formatter
// json, else the list of Erlang maps RabbitMQ prints, wrapped at 80 columns.
func (x *cli) federationStatus(rows []map[string]any) {
	value := func(r map[string]any, k string) any {
		switch k {
		case "last_changed":
			return r["timestamp"]
		case "error":
			if r["error"] == nil {
				return ""
			}
		}
		if r[k] == nil {
			return ""
		}
		return r[k]
	}
	if x.o.json() {
		out := make([]json.RawMessage, 0, len(rows))
		for _, r := range rows {
			var b strings.Builder
			b.WriteByte('{')
			for i, k := range federationStatusKeys {
				if i > 0 {
					b.WriteByte(',')
				}
				kj, _ := json.Marshal(k)
				vj := marshalNoEscape(value(r, k))
				b.Write(kj)
				b.WriteByte(':')
				b.Write(vj)
			}
			b.WriteByte('}')
			out = append(out, json.RawMessage(b.String()))
		}
		writeJSONStream(out)
		return
	}
	bin := func(v any) string {
		return "<<" + strconv.Quote(formatValue(v)) + ">>"
	}
	maps := make([][]string, len(rows))
	for i, r := range rows {
		for _, k := range federationStatusKeys {
			var v string
			switch k {
			case "status", "type":
				v = formatValue(value(r, k))
			case "error":
				if e := formatValue(value(r, k)); e != "" {
					v = e
				} else {
					v = "<<>>"
				}
			default:
				if s := formatValue(value(r, k)); s != "" {
					v = bin(s)
				} else {
					v = "<<>>"
				}
			}
			maps[i] = append(maps[i], k+" => "+v)
		}
	}
	fmt.Println(erlMapList(maps))
}

// erlMapList prints a list of maps as io_lib_pretty does: on one line when
// it fits, else one map per line, each filling its lines.
func erlMapList(maps [][]string) string {
	const width = 80
	flat := make([]string, len(maps))
	for i, m := range maps {
		flat[i] = "#{" + strings.Join(m, ",") + "}"
	}
	if all := "[" + strings.Join(flat, ",") + "]"; len(all) < width {
		return all
	}
	var b strings.Builder
	b.WriteString("[")
	for i, m := range maps {
		if i > 0 {
			b.WriteString(",\n ")
		}
		if 1+len(flat[i])+1 < width {
			b.WriteString(flat[i])
			continue
		}
		b.WriteString("#{")
		cur := 3
		for j, pair := range m {
			// io_lib_pretty keeps the pair and its comma, or the closing
			// brace, short of the last column.
			if j > 0 && cur+len(pair)+1 >= width-1 {
				b.WriteString("\n   ")
				cur = 3
			}
			b.WriteString(pair)
			cur += len(pair)
			if j < len(m)-1 {
				b.WriteString(",")
				cur++
			}
		}
		b.WriteString("}")
	}
	b.WriteString("]")
	return b.String()
}

// marshalNoEscape is json.Marshal without HTML escaping, as Elixir's JSON
// encoder writes "<" and ">".
func marshalNoEscape(v any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

// writeJSONStream prints a list as rabbitmqctl's JSON formatter streams it:
// one object per line, the separating commas leading.
func writeJSONStream(items []json.RawMessage) {
	var b strings.Builder
	b.WriteString("[\n")
	for i, it := range items {
		if i > 0 {
			b.WriteString(",")
		}
		b.Write(marshalNoEscape(it))
		b.WriteString("\n")
	}
	b.WriteString("]")
	fmt.Println(b.String())
}
