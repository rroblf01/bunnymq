package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"sync"
	"time"
)

// CacheBackend is rabbitmq_auth_backend_cache: it remembers the answers of
// another backend for a while. Successes are always cached, refusals only
// with CacheRefusals, errors never. Passwords are part of the login key
// only as an HMAC with a per-process salt.
type CacheBackend struct {
	Authn, Authz  Backend
	TTL           time.Duration
	CacheRefusals bool

	salt    []byte
	now     func() time.Time // the clock, replaced in tests
	mu      sync.Mutex
	entries map[string]cacheEntry
}

type cacheEntry struct {
	value   any
	expires time.Time
}

type cachedLogin struct {
	name  string
	tags  []string
	state any
	err   error
}

// NewCacheBackend caches authn and authz (the same backend for both in the
// usual configuration); ttl defaults to 15 s as in RabbitMQ.
func NewCacheBackend(authn, authz Backend, ttl time.Duration, cacheRefusals bool) *CacheBackend {
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	salt := make([]byte, 32)
	_, _ = rand.Read(salt)
	return &CacheBackend{Authn: authn, Authz: authz, TTL: ttl, CacheRefusals: cacheRefusals,
		salt: salt, now: time.Now, entries: make(map[string]cacheEntry)}
}

func (c *CacheBackend) Name() string { return "rabbit_auth_backend_cache" }

func (c *CacheBackend) get(key string) (any, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	if c.now().After(e.expires) {
		delete(c.entries, key)
		return nil, false
	}
	return e.value, true
}

func (c *CacheBackend) put(key string, value any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if len(c.entries) > 10000 {
		for k, e := range c.entries {
			if now.After(e.expires) {
				delete(c.entries, k)
			}
		}
	}
	c.entries[key] = cacheEntry{value: value, expires: now.Add(c.TTL)}
}

func key(parts ...string) string { return strings.Join(parts, "\x00") }

func (c *CacheBackend) Login(req LoginRequest) (string, []string, any, error) {
	mac := hmac.New(sha256.New, c.salt)
	mac.Write([]byte(req.Password))
	parts := []string{"login", req.Username, hex.EncodeToString(mac.Sum(nil))}
	for _, e := range req.Extra {
		parts = append(parts, e[0], e[1])
	}
	k := key(parts...)
	if v, ok := c.get(k); ok {
		l := v.(cachedLogin)
		return l.name, slices.Clone(l.tags), l.state, l.err
	}
	name, tags, state, err := c.Authn.Login(req)
	switch {
	case err == nil:
		c.put(k, cachedLogin{name: name, tags: tags, state: state})
	case err == ErrRefused && c.CacheRefusals:
		c.put(k, cachedLogin{err: err})
	}
	return name, tags, state, err
}

func (c *CacheBackend) Authorize(name string) ([]string, error) {
	if a, ok := c.Authz.(authorizer); ok && c.Authz != c.Authn {
		return a.Authorize(name)
	}
	return nil, nil
}

type cachedCheck struct{ ok bool }

func (c *CacheBackend) check(k string, fn func() (bool, error)) (bool, error) {
	if v, ok := c.get(k); ok {
		return v.(cachedCheck).ok, nil
	}
	ok, err := fn()
	if err == nil && (ok || c.CacheRefusals) {
		c.put(k, cachedCheck{ok: ok})
	}
	return ok, err
}

func identityKey(id *Identity) string { return id.Name + "\x01" + strings.Join(id.Tags, " ") }

func (c *CacheBackend) VHost(id *Identity, vhost, ip string, ctx [][2]string) (bool, error) {
	parts := []string{"vhost", identityKey(id), vhost, ip}
	for _, e := range ctx {
		parts = append(parts, e[0], e[1])
	}
	return c.check(key(parts...), func() (bool, error) { return c.Authz.VHost(id, vhost, ip, ctx) })
}

func (c *CacheBackend) Resource(id *Identity, vhost, kind, name, perm string) (bool, error) {
	return c.check(key("resource", identityKey(id), vhost, kind, name, perm), func() (bool, error) {
		return c.Authz.Resource(id, vhost, kind, name, perm)
	})
}

func (c *CacheBackend) Topic(id *Identity, vhost, exchange, perm, routingKey string, vars map[string]string) (bool, error) {
	parts := []string{"topic", identityKey(id), vhost, exchange, perm, routingKey}
	keys := make([]string, 0, len(vars))
	for k := range vars {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		parts = append(parts, k, vars[k])
	}
	return c.check(key(parts...), func() (bool, error) { return c.Authz.Topic(id, vhost, exchange, perm, routingKey, vars) })
}
