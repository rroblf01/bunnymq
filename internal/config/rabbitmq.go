package config

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Standard RabbitMQ file locations, as used by the official Docker image.
const (
	DefaultRabbitConfigFile     = "/etc/rabbitmq/rabbitmq.conf"
	DefaultRabbitConfigDir      = "/etc/rabbitmq/conf.d"
	DefaultRabbitEnabledPlugins = "/etc/rabbitmq/enabled_plugins"
)

// Plugins that BunnyMQ implements natively. Every other plugin name is
// accepted with a warning so existing configuration keeps working.
const (
	PluginManagement = "rabbitmq_management"
	PluginPrometheus = "rabbitmq_prometheus"
	PluginMQTT       = "rabbitmq_mqtt"
	PluginSTOMP      = "rabbitmq_stomp"
	PluginWebMQTT    = "rabbitmq_web_mqtt"
	PluginWebSTOMP   = "rabbitmq_web_stomp"
	PluginStream     = "rabbitmq_stream"
	// PluginStreamManagement adds the stream pages and /api/stream endpoints
	// to the management plugin.
	PluginStreamManagement = "rabbitmq_stream_management"
	// PluginConsistentHash adds the x-consistent-hash exchange type, and
	// PluginEventExchange the amq.rabbitmq.event exchange. Like RabbitMQ,
	// neither is enabled by default.
	PluginConsistentHash = "rabbitmq_consistent_hash_exchange"
	PluginEventExchange  = "rabbitmq_event_exchange"
	// PluginTracing adds the /api/traces endpoints that log the firehose to
	// files.
	PluginTracing = "rabbitmq_tracing"
	// PluginShovel runs dynamic shovels, and PluginShovelManagement adds
	// their /api/shovels endpoints and UI page.
	PluginShovel           = "rabbitmq_shovel"
	PluginShovelManagement = "rabbitmq_shovel_management"
	// PluginFederation runs federation links, and PluginFederationManagement
	// adds /api/federation-links and the UI's federation pages.
	PluginFederation           = "rabbitmq_federation"
	PluginFederationManagement = "rabbitmq_federation_management"
)

// DefaultPlugins is the plugin set used when no enabled_plugins file or
// RABBITMQ_ENABLED_PLUGINS variable says otherwise: every protocol BunnyMQ
// implements is enabled.
var DefaultPlugins = []string{PluginManagement, PluginPrometheus, PluginMQTT, PluginSTOMP, PluginWebMQTT, PluginWebSTOMP, PluginStream, PluginStreamManagement}

// supportedPlugins also lists plugins whose functionality is built in.
var supportedPlugins = map[string]bool{
	PluginManagement: true, PluginPrometheus: true, PluginMQTT: true, PluginSTOMP: true,
	PluginWebMQTT: true, PluginWebSTOMP: true, PluginStream: true, PluginStreamManagement: true,
	PluginConsistentHash: true, PluginEventExchange: true, PluginTracing: true,
	PluginShovel: true, PluginShovelManagement: true,
	PluginFederation: true, PluginFederationManagement: true, PluginAuthHTTP: true, PluginAuthCache: true, PluginAuthOAuth2: true, PluginAuthLDAP: true,
	"rabbitmq_management_agent": true, "rabbitmq_amqp1_0": true, "rabbitmq_web_dispatch": true,
}

// SupportedPlugin reports whether a plugin is implemented by BunnyMQ.
func SupportedPlugin(name string) bool { return supportedPlugins[name] }

// RabbitConfigFiles returns the rabbitmq.conf files to read, in order:
// RABBITMQ_CONFIG_FILE (or /etc/rabbitmq/rabbitmq.conf), then every *.conf
// file in RABBITMQ_CONFIG_FILES (or /etc/rabbitmq/conf.d) sorted by name.
func RabbitConfigFiles() []string {
	var files []string
	main := os.Getenv("RABBITMQ_CONFIG_FILE")
	if main == "" {
		main = DefaultRabbitConfigFile
	} else if filepath.Ext(main) == "" {
		// Older RabbitMQ releases accepted the path without extension.
		main += ".conf"
	}
	if st, err := os.Stat(main); err == nil && !st.IsDir() {
		files = append(files, main)
	}
	dir := os.Getenv("RABBITMQ_CONFIG_FILES")
	if dir == "" {
		dir = DefaultRabbitConfigDir
	}
	if matches, err := filepath.Glob(filepath.Join(dir, "*.conf")); err == nil {
		sort.Strings(matches)
		files = append(files, matches...)
	} else if st, err := os.Stat(dir); err == nil && !st.IsDir() {
		files = append(files, dir)
	}
	return files
}

// ParseRabbitConf parses the sysctl-style rabbitmq.conf format into ordered
// key/value pairs.
func ParseRabbitConf(path string) ([][2]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out [][2]string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		key, value, ok := strings.Cut(text, "=")
		if !ok {
			return nil, fmt.Errorf("%s:%d: expected key = value", path, line)
		}
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if i := strings.Index(value, " #"); i >= 0 {
			value = strings.TrimSpace(value[:i])
		}
		if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
			value = value[1 : len(value)-1]
		}
		out = append(out, [2]string{key, value})
	}
	return out, sc.Err()
}

// applyRabbitConf applies rabbitmq.conf settings. Unknown or unsupported keys
// are reported in cfg.Warnings instead of failing, so configuration written
// for RabbitMQ (including plugin settings BunnyMQ does not implement) works.
func applyRabbitConf(cfg *Config, path string) error {
	pairs, err := ParseRabbitConf(path)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, kv := range pairs {
		key, value := kv[0], kv[1]
		if err := applyRabbitKey(cfg, key, value, seen); err != nil {
			return fmt.Errorf("%s: %s: %v", path, key, err)
		}
	}
	return nil
}

func applyRabbitKey(cfg *Config, key, value string, seen map[string]bool) error {
	if handled, err := applyAuthKey(cfg, key, value); handled {
		return err
	}
	// listener sets the address of one protocol listener; BunnyMQ binds one
	// listener per protocol, so later ones are reported and ignored.
	listener := func(dst *string, name string) error {
		if value == "none" {
			*dst = ""
			return nil
		}
		addr, err := listenAddr(value)
		if err != nil {
			return err
		}
		if seen[name] {
			cfg.warn("only one listener per protocol is supported; ignoring %s = %s", key, value)
			return nil
		}
		seen[name] = true
		*dst = addr
		return nil
	}
	port := func(dst *string) error {
		addr, err := listenAddr(value)
		if err != nil {
			return err
		}
		host, _, _ := net.SplitHostPort(*dst)
		_, p, _ := net.SplitHostPort(addr)
		*dst = net.JoinHostPort(host, p)
		return nil
	}
	ip := func(dst *string) {
		_, p, _ := net.SplitHostPort(*dst)
		*dst = net.JoinHostPort(value, p)
	}
	switch {
	case key == "listeners.tcp", strings.HasPrefix(key, "listeners.tcp."):
		return listener(&cfg.AMQPListen, "amqp")
	case key == "listeners.ssl", strings.HasPrefix(key, "listeners.ssl."):
		return listener(&cfg.AMQPTLSListen, "amqps")
	case key == "ssl_options.certfile":
		cfg.TLSCert = value
	case key == "ssl_options.keyfile":
		cfg.TLSKey = value
	case key == "ssl_options.cacertfile":
		cfg.TLSClientCA = value
	case key == "ssl_options.verify":
		cfg.TLSVerifyPeer = value == "verify_peer"
	case key == "ssl_options.fail_if_no_peer_cert":
		cfg.TLSFailIfNoPeerCert = value == "true"
	case strings.HasPrefix(key, "ssl_options."):
		cfg.warn("unsupported TLS option %s ignored", key)

	case key == "management.tcp.port", key == "management.listener.port":
		return port(&cfg.MGMTListen)
	case key == "management.tcp.ip", key == "management.listener.ip":
		ip(&cfg.MGMTListen)
	case key == "management.load_definitions":
		cfg.LoadDefinitions = value
	case strings.HasPrefix(key, "management."), strings.HasPrefix(key, "management_agent."):
		cfg.warn("unsupported management setting %s ignored", key)

	case key == "prometheus.tcp.port":
		return port(&cfg.PrometheusListen)
	case key == "prometheus.tcp.ip":
		ip(&cfg.PrometheusListen)
	case key == "prometheus.return_per_object_metrics":
		cfg.PrometheusPerObject = value == "true"
	case strings.HasPrefix(key, "prometheus."):
		cfg.warn("unsupported prometheus setting %s ignored", key)

	case key == "mqtt.listeners.tcp", strings.HasPrefix(key, "mqtt.listeners.tcp."):
		return listener(&cfg.MQTTListen, "mqtt")
	case key == "mqtt.listeners.ssl", strings.HasPrefix(key, "mqtt.listeners.ssl."):
		return listener(&cfg.MQTTTLSListen, "mqtts")
	case key == "mqtt.vhost":
		cfg.MQTTVHost = value
	case key == "mqtt.ignore_colons_in_username":
		cfg.MQTTIgnoreColons = value == "true"
	case key == "tracing.dir":
		cfg.TracingDir = value
	case key == "tracing.username":
		cfg.TracingUsername = value
	case key == "tracing.password":
		cfg.TracingPassword = value
	case key == "mqtt.mailbox_soft_limit":
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid mqtt.mailbox_soft_limit %q", value)
		}
		cfg.MQTTMailboxSoftLimit = n
	case key == "mqtt.prefetch":
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 {
			return fmt.Errorf("invalid mqtt.prefetch %q", value)
		}
		cfg.MQTTPrefetch = n
	case key == "mqtt.max_session_expiry_interval_seconds":
		if value == "infinity" {
			cfg.MQTTMaxSessionExpiry = 0xFFFFFFFF
			break
		}
		n, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return fmt.Errorf("invalid mqtt.max_session_expiry_interval_seconds %q", value)
		}
		cfg.MQTTMaxSessionExpiry = uint32(n)
	case strings.HasPrefix(key, "mqtt."):
		cfg.warn("unsupported MQTT setting %s ignored", key)

	case key == "stomp.listeners.tcp", strings.HasPrefix(key, "stomp.listeners.tcp."):
		return listener(&cfg.STOMPListen, "stomp")
	case key == "stomp.listeners.ssl", strings.HasPrefix(key, "stomp.listeners.ssl."):
		return listener(&cfg.STOMPTLSListen, "stomps")
	case key == "stomp.default_vhost":
		cfg.STOMPVHost = value
	case strings.HasPrefix(key, "stomp."):
		cfg.warn("unsupported STOMP setting %s ignored", key)

	case key == "stream.listeners.tcp", strings.HasPrefix(key, "stream.listeners.tcp."):
		return listener(&cfg.StreamListen, "stream")
	case key == "stream.listeners.ssl", strings.HasPrefix(key, "stream.listeners.ssl."):
		return listener(&cfg.StreamTLSListen, "streams")
	case key == "stream.advertised_host":
		cfg.StreamAdvertisedHost = value
	case key == "stream.advertised_port":
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 || n > 65535 {
			return fmt.Errorf("invalid stream.advertised_port %q", value)
		}
		cfg.StreamAdvertisedPort = n
	case key == "stream.frame_max", key == "stream.heartbeat":
		n, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return fmt.Errorf("invalid %s %q", key, value)
		}
		if key == "stream.frame_max" {
			cfg.StreamFrameMax = uint32(n)
		} else {
			cfg.StreamHeartbeat = uint32(n)
		}
	case strings.HasPrefix(key, "stream."):
		cfg.warn("unsupported stream setting %s ignored", key)

	case key == "web_stomp.tcp.port":
		return port(&cfg.WebSTOMPListen)
	case key == "web_stomp.tcp.ip":
		ip(&cfg.WebSTOMPListen)
	case key == "web_mqtt.tcp.port":
		return port(&cfg.WebMQTTListen)
	case key == "web_mqtt.tcp.ip":
		ip(&cfg.WebMQTTListen)
	case strings.HasPrefix(key, "web_stomp."), strings.HasPrefix(key, "web_mqtt."):
		cfg.warn("unsupported Web-STOMP/Web-MQTT setting %s ignored", key)

	case key == "default_user":
		cfg.DefaultUser = value
	case key == "default_pass":
		cfg.DefaultPass = value
	case key == "default_vhost":
		cfg.DefaultVHost = value
	case strings.HasPrefix(key, "default_user_tags."):
		tag := strings.TrimPrefix(key, "default_user_tags.")
		cfg.DefaultUserTags = removeString(cfg.DefaultUserTags, tag)
		if value == "true" {
			cfg.DefaultUserTags = append(cfg.DefaultUserTags, tag)
		}
	case key == "default_permissions.configure":
		cfg.DefaultPermissions.Configure = value
	case key == "default_permissions.write":
		cfg.DefaultPermissions.Write = value
	case key == "default_permissions.read":
		cfg.DefaultPermissions.Read = value
	case key == "loopback_users":
		if value == "none" {
			cfg.LoopbackUsers = nil
		} else {
			cfg.LoopbackUsers = appendUnique(cfg.LoopbackUsers, value)
		}
	case strings.HasPrefix(key, "loopback_users."):
		user := strings.TrimPrefix(key, "loopback_users.")
		cfg.LoopbackUsers = removeString(cfg.LoopbackUsers, user)
		if value == "true" {
			cfg.LoopbackUsers = append(cfg.LoopbackUsers, user)
		}

	case key == "heartbeat":
		n, err := strconv.ParseUint(value, 10, 16)
		if err != nil {
			return err
		}
		cfg.Heartbeat = uint16(n)
	case key == "frame_max":
		n, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return err
		}
		cfg.FrameMax = uint32(n)
	case key == "channel_max":
		n, err := strconv.ParseUint(value, 10, 16)
		if err != nil {
			return err
		}
		cfg.ChannelMax = uint16(n)
	case key == "max_message_size":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return err
		}
		cfg.MaxMessageSize = n
	case key == "password_hashing_module":
		switch value {
		case "rabbit_password_hashing_sha256", "rabbit_password_hashing_sha512", "rabbit_password_hashing_md5":
			cfg.PasswordHashing = value
		default:
			return fmt.Errorf("unsupported hashing module %q", value)
		}
	case key == "cluster_name":
		cfg.ClusterName = value
	case key == "load_definitions":
		cfg.LoadDefinitions = value
	case key == "log.console.level", key == "log.default.level":
		cfg.LogLevel = rabbitLogLevel(value)
	case strings.HasPrefix(key, "log."):
		// Logs always go to the console.
	case key == "vm_memory_high_watermark.relative":
		f, err := strconv.ParseFloat(value, 64)
		if err != nil || f < 0 {
			return fmt.Errorf("invalid relative watermark %q", value)
		}
		cfg.MemoryHighWatermark, cfg.MemoryHighWatermarkAbsolute = f, 0
	case key == "vm_memory_high_watermark.absolute":
		n, err := ParseByteSize(value)
		if err != nil {
			return err
		}
		cfg.MemoryHighWatermarkAbsolute = n
	case key == "disk_free_limit.absolute":
		n, err := ParseByteSize(value)
		if err != nil {
			return err
		}
		cfg.DiskFreeLimit, cfg.DiskFreeLimitRelative = n, 0
	case key == "disk_free_limit.relative":
		f, err := strconv.ParseFloat(value, 64)
		if err != nil || f < 0 {
			return fmt.Errorf("invalid relative disk free limit %q", value)
		}
		cfg.DiskFreeLimitRelative = f
	case strings.HasPrefix(key, "vm_memory_high_watermark_paging_ratio"), key == "vm_memory_calculation_strategy",
		key == "memory_monitor_interval":
		// Memory is always measured as resident set size, as RabbitMQ's
		// default "rss" strategy, and there is no paging ratio.
	case key == "consumer_timeout":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid consumer_timeout %q", value)
		}
		cfg.ConsumerTimeout = n
	case key == "consumer_timeout_response":
		if value != "notify_consumer" && value != "close_channel" {
			return fmt.Errorf("invalid consumer_timeout_response %q", value)
		}
		cfg.ConsumerTimeoutResponse = value
	case key == "deprecated_features.permit.amqp_address_v1":
		b, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("invalid %s %q", key, value)
		}
		cfg.PermitAMQPAddressV1 = b
	case key == "anonymous_login_user":
		cfg.AnonymousLoginUser = value
		if value == "none" {
			cfg.AnonymousLoginUser = ""
		}
	case key == "anonymous_login_pass":
		cfg.AnonymousLoginPass = value
	case key == "cluster_formation.peer_discovery_backend":
		switch strings.TrimPrefix(value, "rabbit_peer_discovery_") {
		case "classic_config":
			cfg.PeerDiscovery = "classic_config"
		case "dns":
			cfg.PeerDiscovery = "dns"
		default:
			cfg.warn("unsupported peer discovery backend %s ignored", value)
		}
	case strings.HasPrefix(key, "cluster_formation.classic_config.nodes."):
		if !strings.Contains(value, "@") {
			return fmt.Errorf("invalid cluster node name %q", value)
		}
		cfg.ClusterNodes = append(cfg.ClusterNodes, value)
	case key == "cluster_formation.dns.hostname":
		cfg.ClusterDNSHost = value
	case strings.HasPrefix(key, "deprecated_features."), strings.HasPrefix(key, "cluster_formation."),
		strings.HasPrefix(key, "cluster_partition_handling"), strings.HasPrefix(key, "collect_statistics"):
		// Other cluster formation settings (target size, discovery retries,
		// node cleanup) and deprecation settings need no handling.
	default:
		cfg.warn("unsupported setting %s ignored", key)
	}
	return nil
}

// listenAddr converts a RabbitMQ listener value (a port, "ip:port" or
// "[ipv6]:port") into a Go listen address. A bare port listens on every
// interface, IPv4 and IPv6, like RabbitMQ.
func listenAddr(value string) (string, error) {
	if n, err := strconv.Atoi(value); err == nil {
		if n <= 0 || n > 65535 {
			return "", fmt.Errorf("invalid port %d", n)
		}
		return ":" + value, nil
	}
	host, p, err := net.SplitHostPort(value)
	if err != nil {
		// "::1:5672" style values without brackets.
		i := strings.LastIndex(value, ":")
		if i < 0 {
			return "", fmt.Errorf("invalid listener %q", value)
		}
		host, p = value[:i], value[i+1:]
	}
	if _, err := strconv.Atoi(p); err != nil {
		return "", fmt.Errorf("invalid listener %q", value)
	}
	if host == "::" || host == "0.0.0.0" {
		host = ""
	}
	return net.JoinHostPort(host, p), nil
}

func rabbitLogLevel(v string) string {
	switch v {
	case "debug":
		return "debug"
	case "warning", "warn":
		return "warn"
	case "error", "critical", "alert", "emergency", "none":
		return "error"
	}
	return "info"
}

// ParseEnabledPlugins parses an enabled_plugins file: an Erlang list such as
// "[rabbitmq_management,rabbitmq_mqtt].".
func ParseEnabledPlugins(data string) []string {
	data = strings.TrimSpace(data)
	data = strings.TrimSuffix(data, ".")
	data = strings.TrimSpace(data)
	data = strings.TrimPrefix(data, "[")
	data = strings.TrimSuffix(data, "]")
	var out []string
	for _, p := range strings.Split(data, ",") {
		p = strings.Trim(strings.TrimSpace(p), "'\"")
		if p != "" {
			out = appendUnique(out, p)
		}
	}
	return out
}

// FormatEnabledPlugins renders an enabled_plugins file.
func FormatEnabledPlugins(plugins []string) string {
	return "[" + strings.Join(plugins, ",") + "].\n"
}

// EnabledPluginsFile returns the enabled_plugins path in use.
func EnabledPluginsFile() string {
	if p := os.Getenv("RABBITMQ_ENABLED_PLUGINS_FILE"); p != "" {
		return p
	}
	return DefaultRabbitEnabledPlugins
}

// LoadEnabledPlugins returns the enabled plugins and whether they were set
// explicitly (by RABBITMQ_ENABLED_PLUGINS or an enabled_plugins file).
func LoadEnabledPlugins() ([]string, bool, error) {
	if v := os.Getenv("RABBITMQ_ENABLED_PLUGINS"); v != "" {
		if strings.EqualFold(v, "ALL") {
			return append([]string(nil), DefaultPlugins...), true, nil
		}
		return ParseEnabledPlugins(v), true, nil
	}
	b, err := os.ReadFile(EnabledPluginsFile())
	if err != nil {
		if os.IsNotExist(err) {
			return append([]string(nil), DefaultPlugins...), false, nil
		}
		return nil, false, err
	}
	return ParseEnabledPlugins(string(b)), true, nil
}

func applyPlugins(cfg *Config, plugins []string) {
	cfg.EnabledPlugins = plugins
	enabled := map[string]bool{}
	for _, p := range plugins {
		enabled[p] = true
		if !SupportedPlugin(p) {
			cfg.warn("plugin %s is not supported by BunnyMQ and is ignored", p)
		}
	}
	// Web plugins depend on their protocol plugin, and stream management on
	// the stream and management plugins, as in RabbitMQ.
	mqtt := enabled[PluginMQTT] || enabled[PluginWebMQTT]
	stomp := enabled[PluginSTOMP] || enabled[PluginWebSTOMP]
	if enabled[PluginStreamManagement] {
		enabled[PluginStream], enabled[PluginManagement] = true, true
	}
	if !enabled[PluginManagement] {
		cfg.MGMTListen = ""
	}
	if !enabled[PluginPrometheus] {
		cfg.PrometheusListen = ""
	}
	if !mqtt {
		cfg.MQTTListen, cfg.MQTTTLSListen = "", ""
	}
	if !stomp {
		cfg.STOMPListen, cfg.STOMPTLSListen = "", ""
	}
	if !enabled[PluginWebMQTT] {
		cfg.WebMQTTListen = ""
	}
	if !enabled[PluginStream] {
		cfg.StreamListen, cfg.StreamTLSListen = "", ""
	}
	if !enabled[PluginWebSTOMP] {
		cfg.WebSTOMPListen = ""
	}
	checkAuthBackends(cfg)
}

func appendUnique(list []string, v string) []string {
	for _, x := range list {
		if x == v {
			return list
		}
	}
	return append(list, v)
}

func removeString(list []string, v string) []string {
	out := list[:0]
	for _, x := range list {
		if x != v {
			out = append(out, x)
		}
	}
	return out
}

// ParseByteSize parses an information unit as rabbitmq.conf writes it: a
// number of bytes optionally followed by k/kiB/K/KiB, M/MiB, G/GiB, T/TiB
// (powers of 1024) or kB/KB, MB, GB, TB (powers of 1000).
func ParseByteSize(value string) (uint64, error) {
	v := strings.TrimSpace(value)
	i := 0
	for i < len(v) && v[i] >= '0' && v[i] <= '9' {
		i++
	}
	n, err := strconv.ParseUint(v[:i], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q", value)
	}
	mult := map[string]uint64{
		"":  1,
		"k": 1 << 10, "K": 1 << 10, "kiB": 1 << 10, "KiB": 1 << 10,
		"M": 1 << 20, "MiB": 1 << 20, "G": 1 << 30, "GiB": 1 << 30, "T": 1 << 40, "TiB": 1 << 40,
		"kB": 1e3, "KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12,
	}[strings.TrimSpace(v[i:])]
	if mult == 0 {
		return 0, fmt.Errorf("invalid size unit in %q", value)
	}
	return n * mult, nil
}
