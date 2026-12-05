// Package config loads BunnyMQ configuration from JSON and environment
// variables.
package config

import (
	"encoding/json"
	"errors"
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
	MGMTListen     string `json:"mgmt_listen"`
	WebSTOMPListen string `json:"web_stomp_listen"`
	WebMQTTListen  string `json:"web_mqtt_listen"`

	DataDir  string `json:"data_dir"`
	LogLevel string `json:"log_level"`

	DefaultUser   string   `json:"default_user"`
	DefaultPass   string   `json:"default_pass"`
	DefaultVHost  string   `json:"default_vhost"`
	Users         []User   `json:"users"`
	VHosts        []string `json:"vhosts"`
	LoopbackUsers []string `json:"loopback_users"`

	NodeName       string `json:"node_name"`
	Heartbeat      uint16 `json:"heartbeat"`
	FrameMax       uint32 `json:"frame_max"`
	ChannelMax     uint16 `json:"channel_max"`
	MaxMessageSize int64  `json:"max_message_size"`
	SyncWrites     bool   `json:"sync_writes"`

	TLSCert     string `json:"tls_cert"`
	TLSKey      string `json:"tls_key"`
	TLSClientCA string `json:"tls_client_ca"`
}

// Default returns the built-in configuration.
func Default() *Config {
	return &Config{
		AMQPListen:     "0.0.0.0:5672",
		AMQPTLSListen:  "0.0.0.0:5671",
		MQTTListen:     "0.0.0.0:1883",
		MQTTTLSListen:  "0.0.0.0:8883",
		STOMPListen:    "0.0.0.0:61613",
		STOMPTLSListen: "0.0.0.0:61614",
		MGMTListen:     "0.0.0.0:15672",
		WebSTOMPListen: "0.0.0.0:15674",
		WebMQTTListen:  "0.0.0.0:15675",
		DataDir:        "./data",
		LogLevel:       "info",
		DefaultUser:    "guest",
		DefaultPass:    "guest",
		DefaultVHost:   "/",
		VHosts:         []string{"/"},
		NodeName:       "bunnymq@localhost",
		Heartbeat:      60,
		FrameMax:       131072,
		ChannelMax:     2047,
		MaxMessageSize: 128 << 20,
		SyncWrites:     true,
	}
}

// Load reads an optional JSON file and applies environment overrides.
func Load(path string) (*Config, error) {
	cfg := Default()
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
	set("BUNNYMQ_MGMT_LISTEN", &cfg.MGMTListen)
	set("BUNNYMQ_WEB_STOMP_LISTEN", &cfg.WebSTOMPListen)
	set("BUNNYMQ_WEB_MQTT_LISTEN", &cfg.WebMQTTListen)
	set("BUNNYMQ_DATA_DIR", &cfg.DataDir)
	set("BUNNYMQ_LOG_LEVEL", &cfg.LogLevel)
	set("BUNNYMQ_DEFAULT_USER", &cfg.DefaultUser)
	set("BUNNYMQ_DEFAULT_PASS", &cfg.DefaultPass)
	set("BUNNYMQ_DEFAULT_VHOST", &cfg.DefaultVHost)
	set("BUNNYMQ_NODE_NAME", &cfg.NodeName)
	set("BUNNYMQ_TLS_CERT", &cfg.TLSCert)
	set("BUNNYMQ_TLS_KEY", &cfg.TLSKey)
	set("BUNNYMQ_TLS_CLIENT_CA", &cfg.TLSClientCA)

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
