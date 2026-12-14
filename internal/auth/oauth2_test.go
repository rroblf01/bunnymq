package auth

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func sign(t *testing.T, header, claims map[string]any, key any) string {
	t.Helper()
	enc := func(v any) string {
		b, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(b)
	}
	signed := enc(header) + "." + enc(claims)
	digest := sha256.Sum256([]byte(signed))
	var sig []byte
	switch k := key.(type) {
	case *rsa.PrivateKey:
		sig, _ = rsa.SignPKCS1v15(rand.Reader, k, crypto.SHA256, digest[:])
	case *ecdsa.PrivateKey:
		r, s, _ := ecdsa.Sign(rand.Reader, k, digest[:])
		sig = append(r.FillBytes(make([]byte, 32)), s.FillBytes(make([]byte, 32))...)
	case []byte:
		m := hmac.New(sha256.New, k)
		m.Write([]byte(signed))
		sig = m.Sum(nil)
	}
	return signed + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestWildcardMatch(t *testing.T) {
	for _, c := range []struct {
		subject, pattern string
		want             bool
	}{
		{"abc", "abc", true}, {"abc", "ab", false}, {"abc", "*", true}, {"", "*", true},
		{"q-alice", "q-*", true}, {"x-q", "q-*", false}, {"abc", "a*c", true}, {"abc", "**", true},
		{"/", "%2F", true}, {"a b", "a+b", true}, {"abab", "*ab", false}, {"xab", "*ab", true},
		{"abc", "%zz", false}, {"a.b.c", "a.*.c", true},
	} {
		if got := wildcardMatch(c.subject, c.pattern); got != c.want {
			t.Errorf("match(%q, %q) = %v", c.subject, c.pattern, got)
		}
	}
}

func TestExpandScope(t *testing.T) {
	claims := map[string]any{"user_name": "a/b", "n": json.Number("1")}
	for scope, want := range map[string]string{
		"read:*/q-{user_name}":   "read:*/q-a%2Fb",
		"read:{vhost}/x":         "read:v%2A/x",
		"read:*/{n}":             "read:*/n",
		"read:*/{missing}":       "read:*/missing",
		"read:*/{a.b}":           "",
		"read:*/x.y":             "read:*/x.y",
		"read:*/{user_name}tail": "read:*/a%2Fbtail",
	} {
		if got := expandScope(scope, claims, "v*"); got != want {
			t.Errorf("expand(%q) = %q, want %q", scope, got, want)
		}
	}
}

func TestNormalizeScopes(t *testing.T) {
	prefix := "rmq."
	rs := &ResourceServer{ID: "rmq", ScopePrefix: &prefix, AdditionalScopesKey: "realm.roles extra",
		ScopeAliases: map[string][]string{"group": {"rmq.tag:administrator"}}}
	var claims map[string]any
	_ = json.Unmarshal([]byte(`{
		"scope": "rmq.read:*/* other.read:*/* group",
		"realm": {"roles": ["rmq.write:*/*"]},
		"extra": {"rmq": "configure:*/* tag:monitoring"},
		"authorization": {"permissions": [{"scopes": ["rmq.read:*/*", "rmq.read:v/x"]}]}
	}`), &claims)
	got, err := normalizeScopes(rs, claims)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"configure:*/*", "read:*/*", "read:v/x", "tag:administrator", "tag:monitoring", "write:*/*"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("scopes = %q", got)
	}
	if tags := tagsFrom(got); !reflect.DeepEqual(tags, []string{"administrator", "monitoring"}) {
		t.Fatalf("tags = %q", tags)
	}
}

func TestOAuth2Backend(t *testing.T) {
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	hsKey := []byte("secret-secret-secret")
	o := NewOAuth2Backend(map[string]any{"rsa": &rsaKey.PublicKey, "ec": &ecKey.PublicKey})
	o.DefaultKey = "rsa"
	prefix := "rabbitmq."
	o.Root = ResourceServer{ID: "rabbitmq", ScopePrefix: &prefix, VerifyAud: true, RequireExp: true,
		PreferredUsernameClaims: []string{"user_name", "sub"}}
	// JWKS with the HMAC key, downloaded for an unknown kid.
	jwks := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{
			map[string]any{"kty": "oct", "kid": "hs", "k": base64.RawURLEncoding.EncodeToString(hsKey)},
		}})
	}))
	defer jwks.Close()
	o.JWKSURI = jwks.URL

	exp := time.Now().Add(time.Hour).Unix()
	claims := map[string]any{"aud": "rabbitmq", "exp": exp, "sub": "s1", "user_name": "alice",
		"scope": []string{"rabbitmq.read:*/q-*", "rabbitmq.write:%2F/amq.topic/ok.*", "rabbitmq.tag:management"}}
	s := newStore(t)
	s.SetChain([]ChainEntry{{Authn: o, Authz: []Backend{o}}, {Authn: s.Internal(), Authz: []Backend{s.Internal()}}})

	for name, tok := range map[string]string{
		"rsa":     sign(t, map[string]any{"alg": "RS256", "kid": "rsa"}, claims, rsaKey),
		"default": sign(t, map[string]any{"alg": "RS256"}, claims, rsaKey),
		"ec":      sign(t, map[string]any{"alg": "ES256", "kid": "ec"}, claims, ecKey),
		"jwks":    sign(t, map[string]any{"alg": "HS256", "kid": "hs"}, claims, hsKey),
	} {
		user, ok := s.Login(LoginRequest{Username: "ignored", Password: tok})
		if !ok || user != "alice" {
			t.Fatalf("%s: login = %q %v", name, user, ok)
		}
	}
	if !reflect.DeepEqual(s.Tags("alice"), []string{"management"}) {
		t.Fatalf("tags = %q", s.Tags("alice"))
	}
	if !s.HasVHost("alice", "/") || !s.Can("alice", "/", "queue", "q-1", "read") || s.Can("alice", "/", "queue", "q-1", "write") {
		t.Fatal("resource checks")
	}
	if !s.CanTopic("alice", "/", "amq.topic", "ok.1", "write", nil) || s.CanTopic("alice", "/", "amq.topic", "no", "write", nil) {
		t.Fatal("topic checks")
	}
	if got := s.Expiry("alice").Unix(); got != exp {
		t.Fatalf("expiry = %d, want %d", got, exp)
	}

	bad := map[string]map[string]any{
		"expired": {"aud": "rabbitmq", "exp": time.Now().Add(-time.Minute).Unix(), "user_name": "x"},
		"no exp":  {"aud": "rabbitmq", "user_name": "x"},
		"aud":     {"aud": "other", "exp": exp, "user_name": "x"},
		"no aud":  {"exp": exp, "user_name": "x"},
	}
	for name, c := range bad {
		if _, ok := s.Login(LoginRequest{Password: sign(t, map[string]any{"alg": "RS256", "kid": "rsa"}, c, rsaKey)}); ok {
			t.Errorf("%s: accepted", name)
		}
	}
	other, _ := rsa.GenerateKey(rand.Reader, 2048)
	if _, ok := s.Login(LoginRequest{Password: sign(t, map[string]any{"alg": "RS256", "kid": "rsa"}, claims, other)}); ok {
		t.Error("bad signature accepted")
	}
	if _, ok := s.Login(LoginRequest{Password: sign(t, map[string]any{"alg": "HS256", "kid": "rsa"}, claims, hsKey)}); ok {
		t.Error("algorithm confusion accepted")
	}

	// Token refresh: same user, new scopes; another user is refused.
	c2 := map[string]any{"aud": "rabbitmq", "exp": exp + 60, "user_name": "alice", "scope": "rabbitmq.configure:*/*"}
	if err := s.UpdateSecret("alice", sign(t, map[string]any{"alg": "RS256"}, c2, rsaKey)); err != nil {
		t.Fatal(err)
	}
	if !s.Can("alice", "/", "queue", "x", "configure") || s.Can("alice", "/", "queue", "q-1", "read") || s.Expiry("alice").Unix() != exp+60 {
		t.Fatal("refresh not applied")
	}
	c2["user_name"] = "bob"
	if err := s.UpdateSecret("alice", sign(t, map[string]any{"alg": "RS256"}, c2, rsaKey)); err != ErrSecretRefused {
		t.Fatalf("username change: %v", err)
	}

	// Checks fail with the backend's error once the token has expired.
	o.Now = func() time.Time { return time.Unix(exp+120, 0) }
	ok, berr := s.Check("alice", "/", "queue", "x", "configure")
	if ok || berr == nil || !strings.Contains(berr.Describe("m", 0), `returned an error: "Provided JWT token has expired at timestamp`) {
		t.Fatalf("expired check = %v %+v", ok, berr)
	}
}

func TestParseJWK(t *testing.T) {
	k, _ := rsa.GenerateKey(rand.Reader, 1024)
	m := map[string]any{"kty": "RSA", "n": base64.RawURLEncoding.EncodeToString(k.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(k.E)).Bytes())}
	pk, err := ParseJWK(m)
	if err != nil || pk.(*rsa.PublicKey).N.Cmp(k.N) != 0 {
		t.Fatalf("rsa jwk: %v", err)
	}
	if _, err := ParseJWK(map[string]any{"kty": "MAC", "value": "s"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseJWK(map[string]any{"kty": "x"}); err == nil {
		t.Fatal("unknown kty accepted")
	}
}
