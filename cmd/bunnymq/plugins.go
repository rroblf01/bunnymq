package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/rroblf01/bunnymq/internal/config"
)

// knownPlugins are listed by `rabbitmq-plugins list`. Unsupported ones can be
// enabled (so Dockerfiles written for RabbitMQ still build) but do nothing.
var knownPlugins = []string{
	"rabbitmq_amqp1_0", "rabbitmq_auth_backend_cache", "rabbitmq_auth_backend_http",
	"rabbitmq_auth_backend_ldap", "rabbitmq_auth_backend_oauth2", "rabbitmq_auth_mechanism_ssl",
	"rabbitmq_consistent_hash_exchange", "rabbitmq_event_exchange", "rabbitmq_federation",
	"rabbitmq_federation_management", "rabbitmq_jms_topic_exchange", "rabbitmq_management",
	"rabbitmq_management_agent", "rabbitmq_mqtt", "rabbitmq_peer_discovery_aws",
	"rabbitmq_peer_discovery_consul", "rabbitmq_peer_discovery_etcd", "rabbitmq_peer_discovery_k8s",
	"rabbitmq_prometheus", "rabbitmq_random_exchange", "rabbitmq_recent_history_exchange",
	"rabbitmq_sharding", "rabbitmq_shovel", "rabbitmq_shovel_management", "rabbitmq_stomp",
	"rabbitmq_stream", "rabbitmq_stream_management", "rabbitmq_top", "rabbitmq_tracing",
	"rabbitmq_trust_store", "rabbitmq_web_dispatch", "rabbitmq_web_mqtt", "rabbitmq_web_stomp",
	"rabbitmq_delayed_message_exchange",
}

// runPlugins implements rabbitmq-plugins. BunnyMQ applies plugin changes on
// the next start, so --offline and online modes behave the same.
func runPlugins(argv []string) {
	o := parseCLI("rabbitmq-plugins", argv)
	if len(o.args) == 0 {
		usageError(o, "no command given")
	}
	path := config.EnabledPluginsFile()
	current, _, err := config.LoadEnabledPlugins()
	if err != nil {
		fail(exitSoftware, "%v", err)
	}
	names := o.args[1:]
	switch cmd := o.args[0]; cmd {
	case "list":
		listPlugins(o, current, names)
	case "enable", "disable", "set":
		if cmd != "set" && len(names) == 0 && o.flags["all"] != "true" {
			usageError(o, "usage: rabbitmq-plugins "+cmd+" <plugin> [<plugin> ...]")
		}
		if o.flags["all"] == "true" {
			names = knownPlugins
		}
		next := applyPluginChange(cmd, current, names)
		for _, n := range names {
			if cmd != "disable" && !config.SupportedPlugin(n) {
				fmt.Fprintf(os.Stderr, "Warning: plugin %s is not supported by BunnyMQ and will have no effect\n", n)
			}
		}
		switch cmd {
		case "enable":
			o.info("Enabling plugins on node %s:\n%s", nodeName(o), strings.Join(names, "\n"))
		case "disable":
			o.info("Disabling plugins on node %s:\n%s", nodeName(o), strings.Join(names, "\n"))
		default:
			o.info("Enabling plugins on node %s:\n%s", nodeName(o), strings.Join(next, "\n"))
		}
		if err := writeEnabledPlugins(path, next); err != nil {
			fail(exitSoftware, "cannot write %s: %v", path, err)
		}
		o.info("The following plugins have been configured:\n  %s", strings.Join(next, "\n  "))
		o.info("Applying plugin configuration to %s... BunnyMQ applies plugin changes on the next start.", nodeName(o))
	case "directories":
		fmt.Printf("Plugin archives directory: /usr/local/bin\nPlugin expansion directory: /usr/local/bin\nEnabled plugins file: %s\n", path)
	case "is_enabled":
		for _, n := range names {
			if !contains(current, n) {
				fmt.Fprintf(os.Stderr, "Error:\nplugin %s is not enabled\n", n)
				os.Exit(exitUnavailable)
			}
		}
		o.info("Plugin(s) %s are enabled", strings.Join(names, ", "))
	default:
		usageError(o, fmt.Sprintf("command '%s' not found", cmd))
	}
}

func nodeName(o *cliOpts) string {
	if o.node != "" {
		return o.node
	}
	cfg, err := config.Load("")
	if err != nil {
		return "rabbit@localhost"
	}
	return cfg.NodeName
}

func applyPluginChange(cmd string, current, names []string) []string {
	var next []string
	switch cmd {
	case "set":
		next = append(next, names...)
	case "enable":
		next = append(next, current...)
		for _, n := range names {
			if !contains(next, n) {
				next = append(next, n)
			}
		}
	case "disable":
		for _, p := range current {
			if !contains(names, p) {
				next = append(next, p)
			}
		}
	}
	sort.Strings(next)
	return next
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func writeEnabledPlugins(path string, plugins []string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(config.FormatEnabledPlugins(plugins)), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// listPlugins prints the plugin table like `rabbitmq-plugins list`: [E*] for
// enabled plugins, [  ] otherwise.
func listPlugins(o *cliOpts, enabled, patterns []string) {
	pattern := ".*"
	if len(patterns) > 0 {
		pattern = patterns[0]
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		fail(exitDataErr, "invalid pattern: %v", err)
	}
	all := append([]string(nil), knownPlugins...)
	for _, p := range enabled {
		if !contains(all, p) {
			all = append(all, p)
		}
	}
	sort.Strings(all)
	onlyEnabled := o.flags["E"] == "true" || o.flags["enabled"] == "true" || o.flags["e"] == "true"
	if o.json() {
		var out []map[string]any
		for _, p := range all {
			if !re.MatchString(p) || (onlyEnabled && !contains(enabled, p)) {
				continue
			}
			state := "disabled"
			if contains(enabled, p) {
				state = "enabled"
			}
			out = append(out, map[string]any{"name": p, "enabled": state, "running": contains(enabled, p) && config.SupportedPlugin(p), "version": version})
		}
		writeJSONOut(map[string]any{"plugins": out, "status": "running"})
		return
	}
	o.info("Listing plugins with pattern \"%s\" ...", pattern)
	if !o.silent {
		fmt.Printf(" Configured: E = explicitly enabled; e = implicitly enabled\n | Status: * = running on %s\n |/\n", nodeName(o))
	}
	for _, p := range all {
		if !re.MatchString(p) || (onlyEnabled && !contains(enabled, p)) {
			continue
		}
		mark := "  "
		if contains(enabled, p) {
			mark = "E "
			if config.SupportedPlugin(p) {
				mark = "E*"
			}
		}
		fmt.Printf("[%s] %-34s %s\n", mark, p, version)
	}
}
