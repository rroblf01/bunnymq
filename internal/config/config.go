// Package config loads BunnyMQ configuration from JSON and environment
// variables.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
)

// User is a configured broker account.
type User struct {
	Name     string `json:"name"`
	Password string `json:"password"`
	VHost    string `json:"vhost"`
}

// Config is the complete runtime configuration.
type Config struct {
	AMQPListen     string `json:"amqp_listen"`
	AMQPTLSListen  string `json:"amqp_tls_listen"`
	MQTTListen     string `json:"mqtt_listen"`
	MQTTTLSListen  string `json:"mqtt_tls_listen"`
	STOMPListen    string `json:"stomp_listen"`
	STOMPTLSListen string `json:"stomp_tls_listen"`
	// StreamListen and StreamTLSListen serve the RabbitMQ stream protocol
	// (the rabbitmq_stream plugin, ports 5552 and 5551).
	StreamListen    string `json:"stream_listen"`
	StreamTLSListen string `json:"stream_tls_listen"`
	MGMTListen      string `json:"mgmt_listen"`
	WebSTOMPListen  string `json:"web_stomp_listen"`
	WebMQTTListen   string `json:"web_mqtt_listen"`
	// PrometheusListen serves RabbitMQ-compatible metrics (rabbitmq_*), as
	// the rabbitmq_prometheus plugin does on port 15692.
	PrometheusListen    string `json:"prometheus_listen"`
	PrometheusPerObject bool   `json:"prometheus_per_object"`

	DataDir  string `json:"data_dir"`
	LogLevel string `json:"log_level"`

	DefaultUser        string      `json:"default_user"`
	DefaultPass        string      `json:"default_pass"`
	DefaultVHost       string      `json:"default_vhost"`
	DefaultUserTags    []string    `json:"default_user_tags"`
	DefaultPermissions Permissions `json:"default_permissions"`
	Users              []User      `json:"users"`
	VHosts             []string    `json:"vhosts"`
	LoopbackUsers      []string    `json:"loopback_users"`

	// MQTTVHost and STOMPVHost are the vhosts used by MQTT and STOMP
	// connections (mqtt.vhost and stomp.default_vhost); empty means the
	// default vhost.
	MQTTVHost string `json:"mqtt_vhost"`
	// MQTTIgnoreColons is mqtt.ignore_colons_in_username.
	MQTTIgnoreColons bool   `json:"mqtt_ignore_colons_in_username,omitempty"`
	STOMPVHost       string `json:"stomp_vhost"`
	// MQTTPrefetch is the number of unacknowledged QoS 1 deliveries per
	// MQTT connection (mqtt.prefetch, 10 as in RabbitMQ), and
	// MQTTMaxSessionExpiry the cap on session expiry intervals in seconds
	// (mqtt.max_session_expiry_interval_seconds, a day; 0xFFFFFFFF for
	// infinity).
	MQTTPrefetch int `json:"mqtt_prefetch"`
	// MQTTMailboxSoftLimit is mqtt.mailbox_soft_limit (200, as in RabbitMQ;
	// 0 never drops QoS 0 messages).
	MQTTMailboxSoftLimit int    `json:"mqtt_mailbox_soft_limit"`
	MQTTMaxSessionExpiry uint32 `json:"mqtt_max_session_expiry_interval_seconds"`
	// rabbitmq_tracing settings: the directory of the trace logs
	// (tracing.dir) and the user its tracers consume as (tracing.username
	// and tracing.password, guest by default as in RabbitMQ).
	TracingDir      string `json:"tracing_dir"`
	TracingUsername string `json:"tracing_username"`
	TracingPassword string `json:"-"`
	// Stream protocol settings: the host and port Metadata advertises
	// (stream.advertised_host and stream.advertised_port; the host name and
	// the listener's port when empty), and the frame size and heartbeat
	// offered in Tune (stream.frame_max, stream.heartbeat).
	StreamAdvertisedHost string `json:"stream_advertised_host"`
	StreamAdvertisedPort int    `json:"stream_advertised_port"`
	StreamFrameMax       uint32 `json:"stream_frame_max"`
	StreamHeartbeat      uint32 `json:"stream_heartbeat"`

	ClusterName     string `json:"cluster_name"`
	PasswordHashing string `json:"password_hashing_module"`
	LoadDefinitions string `json:"load_definitions"`

	NodeName       string `json:"node_name"`
	Heartbeat      uint16 `json:"heartbeat"`
	FrameMax       uint32 `json:"frame_max"`
	ChannelMax     uint16 `json:"channel_max"`
	MaxMessageSize int64  `json:"max_message_size"`
	SyncWrites     bool   `json:"sync_writes"`

	TLSCert             string `json:"tls_cert"`
	TLSKey              string `json:"tls_key"`
	TLSClientCA         string `json:"tls_client_ca"`
	TLSVerifyPeer       bool   `json:"tls_verify_peer"`
	TLSFailIfNoPeerCert bool   `json:"tls_fail_if_no_peer_cert"`

	// Resource alarm thresholds, as in rabbitmq.conf. The memory alarm goes
	// off when resident memory exceeds MemoryHighWatermarkAbsolute bytes, or
	// MemoryHighWatermark of the available memory when that is 0. The disk
	// alarm goes off when free disk space falls below DiskFreeLimit bytes, or
	// DiskFreeLimitRelative times the available memory when that is set.
	MemoryHighWatermark         float64 `json:"vm_memory_high_watermark"`
	MemoryHighWatermarkAbsolute uint64  `json:"vm_memory_high_watermark_absolute"`
	DiskFreeLimit               uint64  `json:"disk_free_limit"`
	DiskFreeLimitRelative       float64 `json:"disk_free_limit_relative"`

	// ConsumerTimeout is consumer_timeout in milliseconds (quorum queues).
	// ConsumerTimeoutResponse is notify_consumer (cancel the consumer and
	// return its messages) or close_channel.
	ConsumerTimeout         int64  `json:"consumer_timeout"`
	ConsumerTimeoutResponse string `json:"consumer_timeout_response"`

	// PermitAMQPAddressV1 is deprecated_features.permit.amqp_address_v1:
	// AMQP 1.0 clients may use the RabbitMQ 3 address formats.
	PermitAMQPAddressV1 bool `json:"permit_amqp_address_v1"`
	// AnonymousLoginUser and AnonymousLoginPass are the credentials of SASL
	// ANONYMOUS logins (anonymous_login_user, anonymous_login_pass); an empty
	// user disables them.
	AnonymousLoginUser string `json:"anonymous_login_user"`
	AnonymousLoginPass string `json:"anonymous_login_pass"`

	// AuthBackends is the auth_backends chain; empty means the internal
	// backend only. AuthHTTP and AuthCache configure the HTTP and cache
	// backends.
	AuthBackends     []AuthBackend        `json:"auth_backends"`
	AuthHTTP         AuthHTTP             `json:"auth_http"`
	AuthCache        AuthCache            `json:"auth_cache"`
	AuthOAuth2       AuthOAuth2           `json:"auth_oauth2"`
	AuthLDAP         AuthLDAP             `json:"auth_ldap"`
	authBackendIndex map[int]*AuthBackend `json:"-"`

	// Clustering, as rabbitmq.conf's cluster_formation settings: the peer
	// discovery backend (classic_config or dns), the nodes of classic_config
	// and the host name of dns. DistListen is the inter-node listener
	// (port 25672, RABBITMQ_DIST_PORT), and ErlangCookie the shared secret
	// (RABBITMQ_ERLANG_COOKIE, else the .erlang.cookie file).
	PeerDiscovery  string   `json:"peer_discovery_backend,omitempty"`
	ClusterNodes   []string `json:"cluster_nodes,omitempty"`
	ClusterDNSHost string   `json:"cluster_dns_hostname,omitempty"`
	DistListen     string   `json:"dist_listen"`
	ErlangCookie   string   `json:"-"`
	// ClusterTLS encrypts the links between nodes, with mutual TLS: each
	// node presents ClusterTLSCert and ClusterTLSKey (tls_cert and tls_key
	// by default) and checks the other's against ClusterTLSCA.
	ClusterTLS     bool   `json:"cluster_tls,omitempty"`
	ClusterTLSCert string `json:"cluster_tls_cert,omitempty"`
	ClusterTLSKey  string `json:"cluster_tls_key,omitempty"`
	ClusterTLSCA   string `json:"cluster_tls_ca,omitempty"`

	// EnabledPlugins is the effective plugin list (rabbitmq_* names).
	EnabledPlugins []string `json:"-"`
	// Warnings collects configuration that was accepted but ignored.
	Warnings []string `json:"-"`
}

// Permissions are the configure/write/read patterns granted to the default
// user on the default vhost.
type Permissions struct {
	Configure string `json:"configure"`
	Write     string `json:"write"`
	Read      string `json:"read"`
}

func (c *Config) warn(format string, args ...any) {
	c.Warnings = append(c.Warnings, fmt.Sprintf(format, args...))
}

func defaultNodeName() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "localhost"
	}
	if i := strings.IndexByte(host, '.'); i > 0 {
		host = host[:i]
	}
	return "rabbit@" + host
}

// Default returns the built-in configuration.
func Default() *Config {
	return &Config{
		AMQPListen:           ":5672",
		AMQPTLSListen:        ":5671",
		MQTTListen:           ":1883",
		MQTTPrefetch:         10,
		MQTTMailboxSoftLimit: 200,
		TracingDir:           "/var/tmp/rabbitmq-tracing",
		TracingUsername:      "guest",
		TracingPassword:      "guest",
		MQTTMaxSessionExpiry: 86400,
		MQTTTLSListen:        ":8883",
		STOMPListen:          ":61613",
		STOMPTLSListen:       ":61614",
		StreamListen:         ":5552",
		StreamTLSListen:      ":5551",
		StreamFrameMax:       1048576,
		StreamHeartbeat:      60,
		MGMTListen:           ":15672",
		WebSTOMPListen:       ":15674",
		WebMQTTListen:        ":15675",
		PrometheusListen:     ":15692",
		DataDir:              "./data",
		LogLevel:             "info",
		DefaultUser:          "guest",
		DefaultPass:          "guest",
		DefaultVHost:         "/",
		DefaultUserTags:      []string{"administrator"},
		DefaultPermissions:   Permissions{Configure: ".*", Write: ".*", Read: ".*"},
		VHosts:               []string{"/"},
		NodeName:             defaultNodeName(),
		DistListen:           ":25672",
		Heartbeat:            60,
		FrameMax:             131072,
		ChannelMax:           2047,
		MaxMessageSize:       128 << 20,
		SyncWrites:           true,

		MemoryHighWatermark: 0.6,
		DiskFreeLimit:       50_000_000,

		ConsumerTimeout:         1_800_000,
		ConsumerTimeoutResponse: "notify_consumer",

		AnonymousLoginUser: "guest",
		AnonymousLoginPass: "guest",
	}
}

// MemoryLimit returns the memory alarm threshold in bytes for a process with
// total bytes of memory available, or 0 when it cannot be computed.
func (c *Config) MemoryLimit(total uint64) uint64 {
	if c.MemoryHighWatermarkAbsolute > 0 {
		return c.MemoryHighWatermarkAbsolute
	}
	return uint64(float64(total) * c.MemoryHighWatermark)
}

// DiskFreeLimitBytes returns the free disk space alarm threshold in bytes.
func (c *Config) DiskFreeLimitBytes(total uint64) uint64 {
	if c.DiskFreeLimitRelative > 0 {
		return uint64(float64(total) * c.DiskFreeLimitRelative)
	}
	return c.DiskFreeLimit
}

// Load builds the configuration. Sources are applied in this order, later
// ones winning: built-in defaults, rabbitmq.conf and conf.d/*.conf, the
// optional BunnyMQ JSON file, the enabled plugins, RABBITMQ_* environment
// variables and finally BUNNYMQ_* environment variables.
func Load(path string) (*Config, error) {
	cfg := Default()
	for _, f := range RabbitConfigFiles() {
		if err := applyRabbitConf(cfg, f); err != nil {
			return nil, err
		}
	}
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		} else if len(b) > 0 {
			if err := json.Unmarshal(b, cfg); err != nil {
				return nil, err
			}
		}
	}
	plugins, _, err := LoadEnabledPlugins()
	if err != nil {
		return nil, err
	}
	applyPlugins(cfg, plugins)
	if err := applyRabbitEnv(cfg); err != nil {
		return nil, err
	}
	applyEnv(cfg)
	if cfg.DefaultVHost == "" {
		cfg.DefaultVHost = "/"
	}
	if cfg.DataDir == "" {
		return nil, errors.New("config: data_dir cannot be empty")
	}
	if cfg.FrameMax < 4096 {
		cfg.FrameMax = 4096
	}
	return cfg, nil
}

// applyRabbitEnv applies the environment variables understood by the official
// RabbitMQ Docker image.
func applyRabbitEnv(cfg *Config) error {
	read := func(key string, dst *string) error {
		if v := os.Getenv(key); v != "" {
			*dst = v
			return nil
		}
		// Docker secrets: RABBITMQ_DEFAULT_PASS_FILE=/run/secrets/...
		if path := os.Getenv(key + "_FILE"); path != "" {
			b, err := os.ReadFile(path)
			if err != nil {
				return fmt.Errorf("config: %s_FILE: %w", key, err)
			}
			*dst = strings.TrimRight(string(b), "\r\n")
		}
		return nil
	}
	for key, dst := range map[string]*string{
		"RABBITMQ_DEFAULT_USER":  &cfg.DefaultUser,
		"RABBITMQ_DEFAULT_PASS":  &cfg.DefaultPass,
		"RABBITMQ_DEFAULT_VHOST": &cfg.DefaultVHost,
		"RABBITMQ_NODENAME":      &cfg.NodeName,
	} {
		if err := read(key, dst); err != nil {
			return err
		}
	}
	if !strings.Contains(cfg.NodeName, "@") {
		cfg.NodeName += "@" + strings.TrimPrefix(defaultNodeName(), "rabbit@")
	}
	if v := os.Getenv("RABBITMQ_DIST_PORT"); v != "" {
		if _, err := strconv.Atoi(v); err != nil {
			return fmt.Errorf("config: invalid RABBITMQ_DIST_PORT %q", v)
		}
		h, _, _ := net.SplitHostPort(cfg.DistListen)
		cfg.DistListen = net.JoinHostPort(h, v)
	}
	if err := read("RABBITMQ_ERLANG_COOKIE", &cfg.ErlangCookie); err != nil {
		return err
	}
	host, port, _ := net.SplitHostPort(cfg.AMQPListen)
	if v := os.Getenv("RABBITMQ_NODE_IP_ADDRESS"); v != "" {
		host = v
	}
	if v := os.Getenv("RABBITMQ_NODE_PORT"); v != "" {
		port = v
	}
	if cfg.AMQPListen != "" {
		cfg.AMQPListen = net.JoinHostPort(host, port)
	}
	return nil
}

func applyEnv(cfg *Config) {
	set := func(key string, dst *string) {
		if v := os.Getenv(key); v != "" {
			*dst = v
		}
	}
	set("BUNNYMQ_AMQP_LISTEN", &cfg.AMQPListen)
	set("BUNNYMQ_AMQP_TLS_LISTEN", &cfg.AMQPTLSListen)
	set("BUNNYMQ_MQTT_LISTEN", &cfg.MQTTListen)
	set("BUNNYMQ_MQTT_TLS_LISTEN", &cfg.MQTTTLSListen)
	set("BUNNYMQ_STOMP_LISTEN", &cfg.STOMPListen)
	set("BUNNYMQ_STOMP_TLS_LISTEN", &cfg.STOMPTLSListen)
	set("BUNNYMQ_STREAM_LISTEN", &cfg.StreamListen)
	set("BUNNYMQ_STREAM_TLS_LISTEN", &cfg.StreamTLSListen)
	set("BUNNYMQ_MGMT_LISTEN", &cfg.MGMTListen)
	set("BUNNYMQ_WEB_STOMP_LISTEN", &cfg.WebSTOMPListen)
	set("BUNNYMQ_WEB_MQTT_LISTEN", &cfg.WebMQTTListen)
	set("BUNNYMQ_PROMETHEUS_LISTEN", &cfg.PrometheusListen)
	set("BUNNYMQ_DATA_DIR", &cfg.DataDir)
	set("BUNNYMQ_LOG_LEVEL", &cfg.LogLevel)
	set("BUNNYMQ_DEFAULT_USER", &cfg.DefaultUser)
	set("BUNNYMQ_DEFAULT_PASS", &cfg.DefaultPass)
	set("BUNNYMQ_DEFAULT_VHOST", &cfg.DefaultVHost)
	set("BUNNYMQ_NODE_NAME", &cfg.NodeName)
	set("BUNNYMQ_TLS_CERT", &cfg.TLSCert)
	set("BUNNYMQ_TLS_KEY", &cfg.TLSKey)
	set("BUNNYMQ_TLS_CLIENT_CA", &cfg.TLSClientCA)
	set("BUNNYMQ_CLUSTER_TLS_CERT", &cfg.ClusterTLSCert)
	set("BUNNYMQ_CLUSTER_TLS_KEY", &cfg.ClusterTLSKey)
	set("BUNNYMQ_CLUSTER_TLS_CA", &cfg.ClusterTLSCA)
	if v := os.Getenv("BUNNYMQ_CLUSTER_TLS"); v != "" {
		cfg.ClusterTLS = v == "1" || strings.EqualFold(v, "true")
	}

	if v := os.Getenv("BUNNYMQ_HEARTBEAT"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 16); err == nil {
			cfg.Heartbeat = uint16(n)
		}
	}
	if v := os.Getenv("BUNNYMQ_FRAME_MAX"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 32); err == nil {
			cfg.FrameMax = uint32(n)
		}
	}
	if v := os.Getenv("BUNNYMQ_CHANNEL_MAX"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 16); err == nil {
			cfg.ChannelMax = uint16(n)
		}
	}
	if v := os.Getenv("BUNNYMQ_MAX_MESSAGE_SIZE"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			cfg.MaxMessageSize = n
		}
	}
	if v := os.Getenv("BUNNYMQ_SYNC_WRITES"); v != "" {
		cfg.SyncWrites = v == "1" || strings.EqualFold(v, "true")
	}
	if v := os.Getenv("BUNNYMQ_LOOPBACK_USERS"); v != "" {
		if strings.EqualFold(v, "none") || v == "-" {
			cfg.LoopbackUsers = nil
		} else {
			cfg.LoopbackUsers = strings.Split(v, ",")
			for i := range cfg.LoopbackUsers {
				cfg.LoopbackUsers[i] = strings.TrimSpace(cfg.LoopbackUsers[i])
			}
		}
	}
}
