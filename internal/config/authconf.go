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
	case strings.HasPrefix(key, "auth_ldap."):
		return true, applyLDAPKey(cfg, key, value)
	case strings.HasPrefix(key, "auth_oauth2."):
		return true, applyOAuth2Key(cfg, key, value)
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

// AuthOAuth2 is the auth_oauth2 section of the OAuth 2 backend plugin, as
// read from rabbitmq.conf; unset values are nil or empty.
type AuthOAuth2 struct {
	OAuth2ResourceServer
	DefaultKey string `json:"default_key"`
	// SigningKeys are PEM files by key id.
	SigningKeys map[string]string `json:"signing_keys"`
	JWKSURI     string            `json:"jwks_uri"`
	Issuer      string            `json:"issuer"`
	// DiscoveryPath and DiscoveryParams build the OpenID discovery URL.
	DiscoveryPath   string      `json:"discovery_endpoint_path"`
	DiscoveryParams [][2]string `json:"discovery_endpoint_params"`
	Algorithms      []string    `json:"algorithms"`
	// HTTPSCACertFile and HTTPSVerify configure downloads of keys.
	HTTPSCACertFile string `json:"https_cacertfile"`
	HTTPSVerifyNone bool   `json:"https_verify_none"`
	// ResourceServers are auth_oauth2.resource_servers.<name>.
	ResourceServers map[string]*OAuth2ResourceServer `json:"resource_servers"`
}

// OAuth2ResourceServer holds the settings of a resource server.
type OAuth2ResourceServer struct {
	ID                      string              `json:"id"`
	ScopePrefix             *string             `json:"scope_prefix"`
	AdditionalScopesKey     *string             `json:"additional_scopes_key"`
	PreferredUsernameClaims map[string]string   `json:"preferred_username_claims"`
	VerifyAud               *bool               `json:"verify_aud"`
	RequireExp              *bool               `json:"require_exp"`
	ScopeAliases            map[string][]string `json:"scope_aliases"`
	aliasIndex              map[string][2]string
}

// UsernameClaims returns the preferred username claims in order, nil when
// none is set.
func (r *OAuth2ResourceServer) UsernameClaims() []string {
	keys := make([]string, 0, len(r.PreferredUsernameClaims))
	for k := range r.PreferredUsernameClaims {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, errA := strconv.Atoi(keys[i])
		b, errB := strconv.Atoi(keys[j])
		if errA == nil && errB == nil {
			return a < b
		}
		return keys[i] < keys[j]
	})
	var out []string
	for _, k := range keys {
		out = append(out, r.PreferredUsernameClaims[k])
	}
	return out
}

// applyResourceServerKey sets one resource server setting; key is relative
// to the server.
func (r *OAuth2ResourceServer) apply(cfg *Config, full, key, value string) error {
	boolean := func() (*bool, error) {
		b, err := strconv.ParseBool(value)
		if err != nil {
			return nil, fmt.Errorf("invalid boolean %q", value)
		}
		return &b, nil
	}
	var err error
	switch {
	case key == "id", key == "resource_server_id":
		r.ID = value
	case key == "scope_prefix":
		r.ScopePrefix = &value
	case key == "additional_scopes_key":
		r.AdditionalScopesKey = &value
	case key == "verify_aud":
		r.VerifyAud, err = boolean()
	case key == "require_exp":
		r.RequireExp, err = boolean()
	case key == "preferred_username_claims":
		if r.PreferredUsernameClaims == nil {
			r.PreferredUsernameClaims = map[string]string{}
		}
		r.PreferredUsernameClaims[""] = value
	case strings.HasPrefix(key, "preferred_username_claims."):
		if r.PreferredUsernameClaims == nil {
			r.PreferredUsernameClaims = map[string]string{}
		}
		r.PreferredUsernameClaims[strings.TrimPrefix(key, "preferred_username_claims.")] = value
	case strings.HasPrefix(key, "scope_aliases."):
		if r.ScopeAliases == nil {
			r.ScopeAliases = map[string][]string{}
		}
		rest := strings.TrimPrefix(key, "scope_aliases.")
		if idx, attr, ok := strings.Cut(rest, "."); ok && (attr == "alias" || attr == "scope") {
			if r.aliasIndex == nil {
				r.aliasIndex = map[string][2]string{}
			}
			e := r.aliasIndex[idx]
			if attr == "alias" {
				e[0] = value
			} else {
				e[1] = value
			}
			r.aliasIndex[idx] = e
			if e[0] != "" && e[1] != "" {
				r.ScopeAliases[e[0]] = strings.Fields(e[1])
			}
		} else {
			r.ScopeAliases[rest] = strings.Fields(value)
		}
	case key == "resource_server_type", key == "oauth_provider_id":
		cfg.warn("unsupported setting %s ignored (rich authorization requests and multiple OAuth providers are not supported)", full)
	default:
		return errUnknownOAuth2Key
	}
	return err
}

var errUnknownOAuth2Key = fmt.Errorf("unknown key")

func applyOAuth2Key(cfg *Config, key, value string) error {
	o := &cfg.AuthOAuth2
	rest := strings.TrimPrefix(key, "auth_oauth2.")
	if name, sub, ok := strings.Cut(strings.TrimPrefix(rest, "resource_servers."), "."); ok && strings.HasPrefix(rest, "resource_servers.") {
		if o.ResourceServers == nil {
			o.ResourceServers = map[string]*OAuth2ResourceServer{}
		}
		rs := o.ResourceServers[name]
		if rs == nil {
			rs = &OAuth2ResourceServer{}
			o.ResourceServers[name] = rs
		}
		if err := rs.apply(cfg, key, sub, value); err != nil {
			if err == errUnknownOAuth2Key {
				cfg.warn("unsupported setting %s ignored", key)
				return nil
			}
			return err
		}
		return nil
	}
	switch {
	case rest == "default_key":
		o.DefaultKey = value
	case strings.HasPrefix(rest, "signing_keys."):
		if o.SigningKeys == nil {
			o.SigningKeys = map[string]string{}
		}
		o.SigningKeys[strings.TrimPrefix(rest, "signing_keys.")] = value
	case rest == "jwks_uri", rest == "jwks_url":
		o.JWKSURI = value
	case rest == "issuer":
		o.Issuer = value
	case rest == "discovery_endpoint_path":
		o.DiscoveryPath = value
	case strings.HasPrefix(rest, "discovery_endpoint_params."):
		o.DiscoveryParams = append(o.DiscoveryParams, [2]string{strings.TrimPrefix(rest, "discovery_endpoint_params."), value})
	case strings.HasPrefix(rest, "algorithms."):
		o.Algorithms = append(o.Algorithms, value)
	case rest == "https.cacertfile":
		o.HTTPSCACertFile = value
	case rest == "https.verify", rest == "https.peer_verification":
		o.HTTPSVerifyNone = value == "verify_none"
	case strings.HasPrefix(rest, "https."), rest == "token_endpoint", rest == "authorization_endpoint",
		rest == "end_session_endpoint", strings.HasPrefix(rest, "discovery."):
		// TLS details beyond the CA, and endpoints used only by the
		// management UI's login flow.
	case strings.HasPrefix(rest, "oauth_providers."), rest == "default_oauth_provider":
		cfg.warn("unsupported setting %s ignored (multiple OAuth providers are not supported)", key)
	default:
		if err := o.OAuth2ResourceServer.apply(cfg, key, rest, value); err != nil {
			if err == errUnknownOAuth2Key {
				cfg.warn("unsupported setting %s ignored", key)
				return nil
			}
			return err
		}
	}
	return nil
}

// AuthLDAP is the auth_ldap section of the LDAP backend plugin; unset
// values are empty and take RabbitMQ's defaults.
type AuthLDAP struct {
	Servers           []string          `json:"servers"`
	Port              int               `json:"port"`
	UseSSL            bool              `json:"use_ssl"`
	UseStartTLS       bool              `json:"use_starttls"`
	Timeout           int               `json:"timeout"`      // ms; 0: infinity
	IdleTimeout       *int              `json:"idle_timeout"` // ms; -1: infinity
	UserBindPattern   string            `json:"user_bind_pattern"`
	UserDNPattern     string            `json:"user_dn_pattern"`
	DNLookupAttribute string            `json:"dn_lookup_attribute"`
	DNLookupBase      string            `json:"dn_lookup_base"`
	GroupLookupBase   string            `json:"group_lookup_base"`
	DNLookupBind      map[string]string `json:"dn_lookup_bind"` // "", user_dn, password
	OtherBind         map[string]string `json:"other_bind"`
	// Queries are Erlang terms: vhost_access, resource_access,
	// topic_access and tags.
	Queries map[string]string `json:"queries"`
	// SSL options: cacertfile, certfile, keyfile, verify, sni,
	// hostname_verification.
	SSL       map[string]string `json:"ssl_options"`
	serverIdx map[string]string
}

func applyLDAPKey(cfg *Config, key, value string) error {
	l := &cfg.AuthLDAP
	rest := strings.TrimPrefix(key, "auth_ldap.")
	set := func(m *map[string]string, k string) {
		if *m == nil {
			*m = map[string]string{}
		}
		(*m)[k] = value
	}
	switch {
	case rest == "servers":
		if value == "none" {
			l.Servers, l.serverIdx = []string{}, nil
		}
	case strings.HasPrefix(rest, "servers."):
		if l.serverIdx == nil {
			l.serverIdx = map[string]string{}
		}
		l.serverIdx[strings.TrimPrefix(rest, "servers.")] = value
		keys := make([]string, 0, len(l.serverIdx))
		for k := range l.serverIdx {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			a, ea := strconv.Atoi(keys[i])
			b, eb := strconv.Atoi(keys[j])
			if ea == nil && eb == nil {
				return a < b
			}
			return keys[i] < keys[j]
		})
		l.Servers = nil
		for _, k := range keys {
			l.Servers = append(l.Servers, l.serverIdx[k])
		}
	case rest == "port", rest == "timeout", rest == "idle_timeout":
		n := -1
		if value != "infinity" {
			v, err := strconv.Atoi(value)
			if err != nil || v < 0 {
				return fmt.Errorf("invalid %s %q", rest, value)
			}
			n = v
		}
		switch rest {
		case "port":
			if n <= 0 {
				return fmt.Errorf("invalid port %q", value)
			}
			l.Port = n
		case "timeout":
			l.Timeout = max(n, 0)
		default:
			l.IdleTimeout = &n
		}
	case rest == "use_ssl", rest == "use_starttls":
		b, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("invalid boolean %q", value)
		}
		if rest == "use_ssl" {
			l.UseSSL = b
		} else {
			l.UseStartTLS = b
		}
	case rest == "user_bind_pattern":
		l.UserBindPattern = value
	case rest == "user_dn_pattern":
		l.UserDNPattern = value
	case rest == "dn_lookup_attribute", rest == "dn_lookup_base", rest == "group_lookup_base":
		if value == "none" {
			value = ""
		}
		switch rest {
		case "dn_lookup_attribute":
			l.DNLookupAttribute = value
		case "dn_lookup_base":
			l.DNLookupBase = value
		default:
			l.GroupLookupBase = value
		}
	case rest == "dn_lookup_bind", rest == "other_bind":
		if value != "as_user" && value != "anon" {
			return fmt.Errorf("invalid %s %q", rest, value)
		}
		if rest == "dn_lookup_bind" {
			set(&l.DNLookupBind, "")
		} else {
			set(&l.OtherBind, "")
		}
	case strings.HasPrefix(rest, "dn_lookup_bind."):
		set(&l.DNLookupBind, strings.TrimPrefix(rest, "dn_lookup_bind."))
	case strings.HasPrefix(rest, "other_bind."):
		set(&l.OtherBind, strings.TrimPrefix(rest, "other_bind."))
	case strings.HasPrefix(rest, "queries."):
		q := strings.TrimPrefix(rest, "queries.")
		if q != "vhost_access" && q != "resource_access" && q != "topic_access" && q != "tags" {
			cfg.warn("unsupported setting %s ignored", key)
			return nil
		}
		set(&l.Queries, q)
	case strings.HasPrefix(rest, "ssl_options."):
		set(&l.SSL, strings.TrimPrefix(rest, "ssl_options."))
	case rest == "log", rest == "connection_pool_size":
		// Logging goes through the broker's log; connections are pooled.
	default:
		cfg.warn("unsupported setting %s ignored", key)
	}
	return nil
}
