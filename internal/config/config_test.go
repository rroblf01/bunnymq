package config

import (
	"os"
	"path/filepath"
	"testing"
)

// isolate points every RabbitMQ file location at an empty directory so tests
// never read the host's /etc/rabbitmq.
func isolate(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("RABBITMQ_CONFIG_FILE", filepath.Join(dir, "rabbitmq.conf"))
	t.Setenv("RABBITMQ_CONFIG_FILES", filepath.Join(dir, "conf.d"))
	t.Setenv("RABBITMQ_ENABLED_PLUGINS_FILE", filepath.Join(dir, "enabled_plugins"))
	return dir
}

func write(t *testing.T, path, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestDefaults(t *testing.T) {
	isolate(t)
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AMQPListen != ":5672" || cfg.PrometheusListen != ":15692" || cfg.DefaultUser != "guest" {
		t.Fatalf("unexpected defaults %#v", cfg)
	}
	if cfg.DataDir == "" || cfg.FrameMax < 4096 {
		t.Fatalf("invalid defaults %#v", cfg)
	}
}

func TestFileAndEnvironment(t *testing.T) {
	dir := isolate(t)
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"default_user":"app","data_dir":"`+dir+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BUNNYMQ_DEFAULT_PASS", "secret")
	t.Setenv("BUNNYMQ_HEARTBEAT", "15")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DefaultUser != "app" || cfg.DefaultPass != "secret" {
		t.Fatalf("unexpected config %#v", cfg)
	}
	if cfg.Heartbeat != 15 {
		t.Fatalf("heartbeat=%d", cfg.Heartbeat)
	}
}

func TestEmptyFile(t *testing.T) {
	isolate(t)
	path := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err != nil {
		t.Fatal(err)
	}
}

func TestRabbitConf(t *testing.T) {
	dir := isolate(t)
	write(t, filepath.Join(dir, "rabbitmq.conf"), `
# Written for RabbitMQ.
listeners.tcp.default = 5673
listeners.ssl.default = 5674
ssl_options.certfile = /certs/server.pem
ssl_options.keyfile  = /certs/server.key
ssl_options.verify   = verify_peer
ssl_options.fail_if_no_peer_cert = true
management.tcp.port = 15673
prometheus.tcp.port = 15693
default_user = admin
default_pass = s3cret
default_vhost = app
default_user_tags.administrator = true
default_user_tags.monitoring = true
default_permissions.write = ^app
loopback_users.guest = false
heartbeat = 30
frame_max = 65536
cluster_name = prod
load_definitions = /etc/rabbitmq/definitions.json
mqtt.vhost = iot
stomp.default_vhost = web
log.console.level = debug
vm_memory_high_watermark.relative = 0.4
disk_free_limit.absolute = 2GB
consumer_timeout = 900000
consumer_timeout_response = close_channel
deprecated_features.permit.transient_nonexcl_queues = true
deprecated_features.permit.amqp_address_v1 = true
anonymous_login_user = none
federation.something = 1
`)
	write(t, filepath.Join(dir, "conf.d", "20-override.conf"), "heartbeat = 10\n")
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	checks := map[string][2]any{
		"amqp":        {cfg.AMQPListen, ":5673"},
		"amqps":       {cfg.AMQPTLSListen, ":5674"},
		"mgmt":        {cfg.MGMTListen, ":15673"},
		"prometheus":  {cfg.PrometheusListen, ":15693"},
		"user":        {cfg.DefaultUser, "admin"},
		"pass":        {cfg.DefaultPass, "s3cret"},
		"vhost":       {cfg.DefaultVHost, "app"},
		"write":       {cfg.DefaultPermissions.Write, "^app"},
		"configure":   {cfg.DefaultPermissions.Configure, ".*"},
		"heartbeat":   {cfg.Heartbeat, uint16(10)},
		"frame_max":   {cfg.FrameMax, uint32(65536)},
		"cluster":     {cfg.ClusterName, "prod"},
		"definitions": {cfg.LoadDefinitions, "/etc/rabbitmq/definitions.json"},
		"mqtt vhost":  {cfg.MQTTVHost, "iot"},
		"stomp vhost": {cfg.STOMPVHost, "web"},
		"log":         {cfg.LogLevel, "debug"},
		"cert":        {cfg.TLSCert, "/certs/server.pem"},
		"verify":      {cfg.TLSVerifyPeer, true},
		"fail":        {cfg.TLSFailIfNoPeerCert, true},
		"watermark":   {cfg.MemoryHighWatermark, 0.4},
		"disk limit":  {cfg.DiskFreeLimit, uint64(2_000_000_000)},
		"timeout":     {cfg.ConsumerTimeout, int64(900_000)},
		"response":    {cfg.ConsumerTimeoutResponse, "close_channel"},
		"address v1":  {cfg.PermitAMQPAddressV1, true},
		"anonymous":   {cfg.AnonymousLoginUser, ""},
	}
	for name, c := range checks {
		if c[0] != c[1] {
			t.Errorf("%s = %#v, want %#v", name, c[0], c[1])
		}
	}
	if len(cfg.DefaultUserTags) != 2 {
		t.Errorf("tags = %v", cfg.DefaultUserTags)
	}
	if len(cfg.Warnings) != 1 {
		t.Errorf("warnings = %v, want only the federation setting", cfg.Warnings)
	}
}

func TestListenersCanBeDisabled(t *testing.T) {
	dir := isolate(t)
	write(t, filepath.Join(dir, "rabbitmq.conf"), "listeners.tcp = none\nlisteners.tcp.local = 127.0.0.1:5672\n")
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AMQPListen != "127.0.0.1:5672" {
		t.Fatalf("amqp listener = %q", cfg.AMQPListen)
	}
}

func TestEnabledPluginsControlListeners(t *testing.T) {
	dir := isolate(t)
	write(t, filepath.Join(dir, "enabled_plugins"), "[rabbitmq_management,rabbitmq_web_mqtt,rabbitmq_federation].\n")
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MGMTListen == "" || cfg.MQTTListen == "" || cfg.WebMQTTListen == "" {
		t.Fatalf("enabled listeners missing: %#v", cfg)
	}
	if cfg.STOMPListen != "" || cfg.WebSTOMPListen != "" || cfg.PrometheusListen != "" {
		t.Fatalf("disabled plugins still listen: stomp=%q web-stomp=%q prometheus=%q", cfg.STOMPListen, cfg.WebSTOMPListen, cfg.PrometheusListen)
	}
	if len(cfg.Warnings) != 1 {
		t.Fatalf("warnings = %v, want the unsupported federation plugin", cfg.Warnings)
	}
}

func TestRabbitMQEnvironment(t *testing.T) {
	dir := isolate(t)
	write(t, filepath.Join(dir, "pass"), "from-secret\n")
	t.Setenv("RABBITMQ_DEFAULT_USER", "envuser")
	t.Setenv("RABBITMQ_DEFAULT_PASS_FILE", filepath.Join(dir, "pass"))
	t.Setenv("RABBITMQ_DEFAULT_VHOST", "envvhost")
	t.Setenv("RABBITMQ_NODENAME", "rabbit@node1")
	t.Setenv("RABBITMQ_NODE_PORT", "5680")
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DefaultUser != "envuser" || cfg.DefaultPass != "from-secret" || cfg.DefaultVHost != "envvhost" {
		t.Fatalf("unexpected credentials %q/%q/%q", cfg.DefaultUser, cfg.DefaultPass, cfg.DefaultVHost)
	}
	if cfg.NodeName != "rabbit@node1" || cfg.AMQPListen != ":5680" {
		t.Fatalf("node=%q amqp=%q", cfg.NodeName, cfg.AMQPListen)
	}
}

func TestParseEnabledPlugins(t *testing.T) {
	got := ParseEnabledPlugins("[rabbitmq_management, rabbitmq_mqtt,\n 'rabbitmq_stomp'].")
	if len(got) != 3 || got[2] != "rabbitmq_stomp" {
		t.Fatalf("plugins = %v", got)
	}
	if FormatEnabledPlugins(got) != "[rabbitmq_management,rabbitmq_mqtt,rabbitmq_stomp].\n" {
		t.Fatal("unexpected format")
	}
}

func TestParseByteSize(t *testing.T) {
	for in, want := range map[string]uint64{
		"1024": 1024, "10MB": 10_000_000, "2GB": 2_000_000_000, "512MiB": 512 << 20,
		"1G": 1 << 30, "3k": 3 << 10, "4kB": 4000, "1TB": 1e12,
	} {
		if got, err := ParseByteSize(in); err != nil || got != want {
			t.Errorf("ParseByteSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "MB", "10XB", "-1"} {
		if _, err := ParseByteSize(in); err == nil {
			t.Errorf("ParseByteSize(%q) succeeded", in)
		}
	}
}
