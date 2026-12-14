package config

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Authentication backend plugins.
const (
	PluginAuthHTTP   = "rabbitmq_auth_backend_http"
	PluginAuthCache  = "rabbitmq_auth_backend_cache"
	PluginAuthOAuth2 = "rabbitmq_auth_backend_oauth2"
	PluginAuthLDAP   = "rabbitmq_auth_backend_ldap"
)

// AuthBackend is one auth_backends entry: the backend that authenticates
// (empty for an authorization-only entry) and the one that authorizes.
// Names are the short forms internal, http, cache, oauth2 and ldap.
type AuthBackend struct {
	Authn string `json:"authn"`
	Authz string `json:"authz"`
}

// AuthHTTP is the auth_http section of the HTTP backend plugin.
type AuthHTTP struct {
	Method       string `json:"http_method"`
	UserPath     string `json:"user_path"`
	VHostPath    string `json:"vhost_path"`
	ResourcePath string `json:"resource_path"`
	TopicPath    string `json:"topic_path"`
	// RequestTimeout and ConnectionTimeout are in milliseconds.
	RequestTimeout    int `json:"request_timeout"`
	ConnectionTimeout int `json:"connection_timeout"`
}

// AuthCache is the auth_cache section of the cache backend plugin.
type AuthCache struct {
	Backend AuthBackend `json:"cached_backend"`
	// TTL is cache_ttl in milliseconds.
	TTL           int  `json:"cache_ttl"`
	CacheRefusals bool `json:"cache_refusals"`
}

// AuthBackendPlugin returns the plugin that provides a backend, or "" for
// the internal backend.
func AuthBackendPlugin(name string) string {
	switch name {
	case "http":
		return PluginAuthHTTP
	case "cache":
		return PluginAuthCache
	case "oauth2":
		return PluginAuthOAuth2
	case "ldap":
		return PluginAuthLDAP
	}
	return ""
}

func authBackendName(value string) (string, error) {
	switch value {
	case "internal", "rabbit_auth_backend_internal":
		return "internal", nil
	case "http", "rabbit_auth_backend_http":
		return "http", nil
	case "cache", "rabbit_auth_backend_cache":
		return "cache", nil
	case "oauth2", "rabbit_auth_backend_oauth2":
		return "oauth2", nil
	case "ldap", "rabbit_auth_backend_ldap":
		return "ldap", nil
	}
	return "", fmt.Errorf("unknown authentication backend %q", value)
}

// applyAuthKey handles auth_backends.*, auth_http.* and auth_cache.*.
func applyAuthKey(cfg *Config, key, value string) (bool, error) {
	switch {
	case strings.HasPrefix(key, "auth_backends."):
		rest := strings.TrimPrefix(key, "auth_backends.")
		idx, field, _ := strings.Cut(rest, ".")
		n, err := strconv.Atoi(idx)
		if err != nil || n < 1 {
			return true, fmt.Errorf("invalid backend index %q", idx)
		}
		name, err := authBackendName(value)
		if err != nil {
			return true, err
		}
		if cfg.authBackendIndex == nil {
			cfg.authBackendIndex = map[int]*AuthBackend{}
		}
		b := cfg.authBackendIndex[n]
		if b == nil {
			b = &AuthBackend{}
			cfg.authBackendIndex[n] = b
		}
		switch field {
		case "":
			b.Authn, b.Authz = name, name
		case "authn":
			b.Authn = name
		case "authz":
			b.Authz = name
		default:
			return true, fmt.Errorf("unknown field %q", field)
		}
		cfg.AuthBackends = sortedBackends(cfg.authBackendIndex)
	case strings.HasPrefix(key, "auth_http."):
		h := &cfg.AuthHTTP
		switch strings.TrimPrefix(key, "auth_http.") {
		case "http_method":
			if value != "get" && value != "post" {
				return true, fmt.Errorf("invalid http_method %q", value)
			}
			h.Method = value
		case "user_path":
			h.UserPath = value
		case "vhost_path":
			h.VHostPath = value
		case "resource_path":
			h.ResourcePath = value
		case "topic_path":
			h.TopicPath = value
		case "request_timeout", "connection_timeout":
			n, err := strconv.Atoi(value)
			if err != nil || n <= 0 {
				return true, fmt.Errorf("invalid timeout %q", value)
			}
			if strings.HasSuffix(key, "request_timeout") {
				h.RequestTimeout = n
			} else {
				h.ConnectionTimeout = n
			}
		default:
			cfg.warn("unsupported setting %s ignored", key)
		}
	case strings.HasPrefix(key, "auth_cache."):
		c := &cfg.AuthCache
		switch strings.TrimPrefix(key, "auth_cache.") {
		case "cached_backend", "cached_backend.authn", "cached_backend.authz":
			name, err := authBackendName(value)
			if err != nil {
				return true, err
			}
			if name == "cache" {
				return true, fmt.Errorf("the cache backend cannot cache itself")
			}
			switch {
			case strings.HasSuffix(key, ".authn"):
				c.Backend.Authn = name
			case strings.HasSuffix(key, ".authz"):
				c.Backend.Authz = name
			default:
				c.Backend.Authn, c.Backend.Authz = name, name
			}
		case "cache_ttl":
			n, err := strconv.Atoi(value)
			if err != nil || n < 0 {
				return true, fmt.Errorf("invalid cache_ttl %q", value)
			}
			c.TTL = n
		case "cache_refusals":
			b, err := strconv.ParseBool(value)
			if err != nil {
				return true, fmt.Errorf("invalid cache_refusals %q", value)
			}
			c.CacheRefusals = b
		case "cache_module", "cache_size":
			// The cache is always a TTL map.
		default:
			cfg.warn("unsupported setting %s ignored", key)
		}
	default:
		return false, nil
	}
	return true, nil
}

func sortedBackends(m map[int]*AuthBackend) []AuthBackend {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	out := make([]AuthBackend, 0, len(keys))
	for _, k := range keys {
		out = append(out, *m[k])
	}
	return out
}

// checkAuthBackends drops backends whose plugin is not enabled, as they
// cannot be loaded, and falls back to the internal backend when none is
// left. Called once the plugin list is known.
func checkAuthBackends(cfg *Config) {
	enabled := map[string]bool{}
	for _, p := range cfg.EnabledPlugins {
		enabled[p] = true
	}
	usable := func(name string) bool {
		p := AuthBackendPlugin(name)
		return p == "" || enabled[p]
	}
	if cfg.AuthCache.Backend.Authn == "" && cfg.AuthCache.Backend.Authz == "" {
		cfg.AuthCache.Backend = AuthBackend{Authn: "internal", Authz: "internal"}
	}
	var kept []AuthBackend
	for _, b := range cfg.AuthBackends {
		if b.Authz == "" {
			b.Authz = b.Authn
		}
		ok := (b.Authn == "" || usable(b.Authn)) && usable(b.Authz)
		if ok && (b.Authn == "cache" || b.Authz == "cache") {
			cb := cfg.AuthCache.Backend
			ok = (cb.Authn == "" || usable(cb.Authn)) && (cb.Authz == "" || usable(cb.Authz))
		}
		if !ok {
			cfg.warn("authentication backend %s/%s needs a plugin that is not enabled; ignored", b.Authn, b.Authz)
			continue
		}
		kept = append(kept, b)
	}
	if len(cfg.AuthBackends) > 0 && len(kept) == 0 {
		cfg.warn("no usable authentication backend; using the internal backend")
	}
	cfg.AuthBackends = kept
}
