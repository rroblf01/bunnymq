package config

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestAuthBackends(t *testing.T) {
	dir := isolate(t)
	write(t, filepath.Join(dir, "enabled_plugins"), "[rabbitmq_management,rabbitmq_auth_backend_http,rabbitmq_auth_backend_cache].")
	write(t, filepath.Join(dir, "rabbitmq.conf"), `
auth_backends.1 = cache
auth_backends.2.authn = rabbit_auth_backend_http
auth_backends.2.authz = internal
auth_backends.3 = ldap
auth_backends.4 = internal
auth_http.http_method = post
auth_http.user_path = http://auth/user
auth_http.vhost_path = http://auth/vhost
auth_http.resource_path = http://auth/resource
auth_http.topic_path = http://auth/topic
auth_http.request_timeout = 5000
auth_cache.cached_backend = http
auth_cache.cache_ttl = 30000
auth_cache.cache_refusals = true
`)
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	want := []AuthBackend{{"cache", "cache"}, {"http", "internal"}, {"internal", "internal"}}
	if !reflect.DeepEqual(cfg.AuthBackends, want) {
		t.Fatalf("backends = %+v", cfg.AuthBackends)
	}
	if cfg.AuthHTTP != (AuthHTTP{Method: "post", UserPath: "http://auth/user", VHostPath: "http://auth/vhost",
		ResourcePath: "http://auth/resource", TopicPath: "http://auth/topic", RequestTimeout: 5000}) {
		t.Fatalf("auth_http = %+v", cfg.AuthHTTP)
	}
	if cfg.AuthCache != (AuthCache{Backend: AuthBackend{"http", "http"}, TTL: 30000, CacheRefusals: true}) {
		t.Fatalf("auth_cache = %+v", cfg.AuthCache)
	}
	// ldap's plugin is not enabled.
	if !strings.Contains(strings.Join(cfg.Warnings, "\n"), "ldap/ldap needs a plugin") {
		t.Fatalf("warnings = %q", cfg.Warnings)
	}
}

func TestAuthBackendErrors(t *testing.T) {
	for _, line := range []string{"auth_backends.1 = kerberos", "auth_backends.x = http", "auth_http.http_method = put",
		"auth_cache.cached_backend = cache"} {
		dir := isolate(t)
		write(t, filepath.Join(dir, "rabbitmq.conf"), line+"\n")
		if _, err := Load(""); err == nil {
			t.Errorf("%s: accepted", line)
		}
	}
}
