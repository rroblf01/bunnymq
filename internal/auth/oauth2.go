package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// OAuth2Backend is rabbitmq_auth_backend_oauth2 (RabbitMQ 4.3): the password
// is a JWT whose scopes grant permissions and tags. Rich authorization
// requests (resource_server_type) and multiple OAuth providers are not
// supported.
type OAuth2Backend struct {
	// Root is the auth_oauth2.* resource server; ID may be empty.
	Root ResourceServer
	// Servers are the auth_oauth2.resource_servers.*, by ID.
	Servers map[string]ResourceServer

	// DefaultKey names the key of tokens without a kid; Algorithms, when not
	// empty, restricts the signature algorithms.
	DefaultKey string
	Algorithms []string
	// JWKSURI is where keys are downloaded from when a token names an
	// unknown key; DiscoveryURL, when set, gives it (OpenID discovery).
	JWKSURI      string
	DiscoveryURL string
	Client       *http.Client

	// Now returns the current time; tests replace it.
	Now func() time.Time

	mu   sync.RWMutex
	keys map[string]any
}

// ResourceServer is the configuration of one resource server.
type ResourceServer struct {
	ID string
	// ScopePrefix filters and strips scopes; nil means none.
	ScopePrefix             *string
	AdditionalScopesKey     string
	PreferredUsernameClaims []string
	VerifyAud, RequireExp   bool
	ScopeAliases            map[string][]string
}

// NewOAuth2Backend returns a backend with static signing keys by kid.
func NewOAuth2Backend(keys map[string]any) *OAuth2Backend {
	if keys == nil {
		keys = map[string]any{}
	}
	return &OAuth2Backend{keys: keys, Servers: map[string]ResourceServer{}, Client: &http.Client{Timeout: 30 * time.Second}}
}

func (o *OAuth2Backend) Name() string { return "rabbit_auth_backend_oauth2" }

// oauthState is the Identity state of a user authenticated by a token.
type oauthState struct {
	claims     map[string]any
	scopes     []string
	requireExp bool
	expires    int64 // unix seconds; 0 for none
}

// refusal is a login refusal, with RabbitMQ's log message.
type refusal struct{ msg string }

func (r *refusal) Error() string { return r.msg }

const maxScopeCount = 2048

func (o *OAuth2Backend) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

func (o *OAuth2Backend) Login(req LoginRequest) (string, []string, any, error) {
	name, tags, st, err := o.decode(req.Password, true)
	if err != nil {
		return "", nil, nil, err
	}
	return name, tags, st, nil
}

// decode verifies a token and builds its state; the expiry is checked at
// login, not on token refresh.
func (o *OAuth2Backend) decode(token string, checkExpiry bool) (string, []string, *oauthState, error) {
	invalid := &refusal{"Authentication using an OAuth 2/JWT token failed: provided token is invalid"}
	t, err := parseJWT(token)
	if err != nil {
		return "", nil, nil, invalid
	}
	aud, ok := t.claims["aud"]
	if !ok {
		aud = nil
	}
	rs, err := o.resolve(aud, ok)
	if err != nil {
		return "", nil, nil, &refusal{fmt.Sprintf("Authentication using OAuth 2/JWT token failed: {error,%s}", err)}
	}
	if err := o.verify(t); err != nil {
		return "", nil, nil, &refusal{"Authentication using an OAuth 2/JWT token failed: " + err.Error()}
	}
	scopes, err := normalizeScopes(rs, t.claims)
	if err != nil {
		return "", nil, nil, &refusal{"Authentication using an OAuth 2/JWT token failed: {error," + err.Error() + "}"}
	}
	st := &oauthState{claims: t.claims, scopes: scopes, requireExp: rs.RequireExp}
	if exp, ok := t.claims["exp"].(json.Number); ok {
		if f, err := exp.Float64(); err == nil {
			st.expires = int64(f)
		}
	}
	if checkExpiry {
		if err := o.checkExpiry(st); err != nil {
			return "", nil, nil, &refusal{fmt.Sprintf("Authentication using an OAuth 2/JWT token failed: %q", err.Error())}
		}
	}
	return usernameFrom(rs.PreferredUsernameClaims, t.claims), tagsFrom(scopes), st, nil
}

func (o *OAuth2Backend) checkExpiry(st *oauthState) error {
	exp, ok := st.claims["exp"]
	if !ok {
		if st.requireExp {
			return errors.New("Provided JWT token has no exp claim")
		}
		return nil
	}
	n, isNum := exp.(json.Number)
	f, err := n.Float64()
	if !isNum || err != nil {
		return errors.New("Provided JWT token has an invalid exp claim: value is not a number")
	}
	now := o.now().Unix()
	if ts := int64(f); ts <= now {
		return fmt.Errorf("Provided JWT token has expired at timestamp %d (validated at %d)", ts, now)
	}
	return nil
}

// resolve picks the resource server of a token from its audience.
func (o *OAuth2Backend) resolve(aud any, present bool) (*ResourceServer, error) {
	unique := func(hasAud bool) (*ResourceServer, error) {
		var found []ResourceServer
		for _, s := range o.Servers {
			if !s.VerifyAud {
				found = append(found, s)
			}
		}
		if o.Root.ID != "" && !o.Root.VerifyAud {
			found = append(found, o.Root)
		}
		switch {
		case len(found) == 1:
			return &found[0], nil
		case len(found) == 0 && hasAud:
			return nil, errors.New("no_matching_aud_found")
		case len(found) == 0:
			return nil, errors.New("no_aud_found")
		case hasAud:
			return nil, errors.New("too_many_resources_with_verify_aud_false")
		}
		return nil, errors.New("no_aud_found_cannot_pick_one_from_too_many_resource_servers")
	}
	if !present {
		return unique(false)
	}
	var auds []any
	switch a := aud.(type) {
	case string:
		for _, s := range strings.Split(a, " ") {
			if s != "" {
				auds = append(auds, s)
			}
		}
	case []any:
		auds = a
	}
	var matched []string
	for _, a := range auds {
		s, ok := a.(string)
		if !ok {
			continue
		}
		if _, ok := o.Servers[s]; ok || (s == o.Root.ID && s != "") {
			matched = append(matched, s)
		}
	}
	switch len(matched) {
	case 0:
		return unique(true)
	case 1:
		if rs, ok := o.Servers[matched[0]]; ok && matched[0] != o.Root.ID {
			return &rs, nil
		}
		return &o.Root, nil
	}
	return nil, errors.New("aud_matched_many_resource_servers_only_one_allowed")
}

// verify checks a token's signature with its key.
func (o *OAuth2Backend) verify(t *jwtParts) error {
	kid, ok := t.header["kid"].(string)
	if !ok {
		kid = o.DefaultKey
	}
	key, err := o.key(kid)
	if err != nil {
		return err
	}
	if !t.verify(key, o.Algorithms) {
		return errors.New("signature_invalid")
	}
	return nil
}

func (o *OAuth2Backend) key(kid string) (any, error) {
	o.mu.RLock()
	k, ok := o.keys[kid]
	o.mu.RUnlock()
	if ok {
		return k, nil
	}
	uri := o.JWKSURI
	if uri == "" && o.DiscoveryURL != "" {
		var err error
		if uri, err = o.discover(); err != nil {
			return nil, err
		}
	}
	if uri == "" {
		return nil, errors.New("{error,key_not_found}")
	}
	if err := o.download(uri); err != nil {
		return nil, err
	}
	o.mu.RLock()
	k, ok = o.keys[kid]
	o.mu.RUnlock()
	if !ok {
		return nil, errors.New("{error,key_not_found}")
	}
	return k, nil
}

func (o *OAuth2Backend) getJSON(uri string) (map[string]any, error) {
	res, err := o.Client.Get(uri)
	if err != nil {
		return nil, fmt.Errorf("{error,%q}", err.Error())
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("{error,{unexpected_status_code,%d}}", res.StatusCode)
	}
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, errors.New("{error,invalid_jwks_response}")
	}
	return m, nil
}

func (o *OAuth2Backend) discover() (string, error) {
	m, err := o.getJSON(o.DiscoveryURL)
	if err != nil {
		return "", err
	}
	uri, _ := m["jwks_uri"].(string)
	if uri == "" {
		return "", errors.New("{error,key_not_found}")
	}
	return uri, nil
}

// download fetches a JWKS; its keys are added to the static ones, replacing
// those with the same kid.
func (o *OAuth2Backend) download(uri string) error {
	m, err := o.getJSON(uri)
	if err != nil {
		return err
	}
	list, _ := m["keys"].([]any)
	keys := map[string]any{}
	for _, item := range list {
		jm, ok := item.(map[string]any)
		if !ok {
			return errors.New("{error,invalid_jwks_response}")
		}
		k, err := ParseJWK(jm)
		if err != nil {
			continue
		}
		kid, _ := jm["kid"].(string)
		keys[kid] = k
	}
	if len(keys) == 0 {
		return errors.New("{error,empty_jwks_response}")
	}
	o.mu.Lock()
	for kid, k := range keys {
		o.keys[kid] = k
	}
	o.mu.Unlock()
	return nil
}

// usernameFrom returns the first preferred claim holding a string.
func usernameFrom(claims []string, token map[string]any) string {
	for _, c := range claims {
		if s, ok := token[c].(string); ok {
			return s
		}
	}
	return "unknown"
}

// knownTags are the tags a token may grant: RabbitMQ keeps only tags that
// are existing atoms, which in practice are these.
var knownTags = map[string]bool{
	"administrator": true, "monitoring": true, "management": true, "policymaker": true, "impersonator": true,
}

func tagsFrom(scopes []string) []string {
	var tags []string
	for _, s := range scopes {
		if t, ok := strings.CutPrefix(s, "tag:"); ok && knownTags[t] && !slices.Contains(tags, t) {
			tags = append(tags, t)
		}
	}
	slices.Sort(tags)
	return tags
}

// ---- scopes ------------------------------------------------------------

func stringsOf(v any) []string {
	var out []string
	switch x := v.(type) {
	case string:
		for _, s := range strings.Split(x, " ") {
			if s != "" {
				out = append(out, s)
			}
		}
	case []any:
		for _, e := range x {
			if s, ok := e.(string); ok {
				out = append(out, s)
			}
		}
	}
	return out
}

// scopeList maps a claim value to scopes: a list, a space-separated string,
// or a map whose entry for the resource server lists unprefixed scopes.
func scopeList(rsID string, v any) []string {
	switch x := v.(type) {
	case []any:
		return stringsOf(x)
	case string:
		return stringsOf(x)
	case map[string]any:
		var out []string
		for _, s := range stringsOf(x[rsID]) {
			out = append(out, rsID+"."+s)
		}
		return out
	}
	return nil
}

// tokenValue walks a dot-separated path through maps and lists of maps,
// as extract_token_value does.
func tokenValue(rsID string, payload map[string]any, path string) []string {
	var keys []string
	for _, k := range strings.Split(path, ".") {
		if k != "" {
			keys = append(keys, k)
		}
	}
	return fromMap(rsID, payload, nil, keys)
}

func fromMap(rsID string, m map[string]any, acc []string, keys []string) []string {
	if len(keys) == 0 {
		return acc
	}
	v, ok := m[keys[0]]
	if !ok {
		return acc
	}
	if len(keys) == 1 {
		return append(acc, scopeList(rsID, v)...)
	}
	switch x := v.(type) {
	case map[string]any:
		return fromMap(rsID, x, acc, keys[1:])
	case []any:
		return fromList(rsID, x, acc, keys[1:])
	}
	return acc
}

func fromList(rsID string, list []any, acc []string, keys []string) []string {
	for _, e := range list {
		if len(keys) == 0 {
			acc = append(acc, scopeList(rsID, e)...)
			continue
		}
		h, ok := e.(map[string]any)
		if !ok {
			continue
		}
		v, ok := h[keys[0]]
		if !ok {
			continue
		}
		switch x := v.(type) {
		case map[string]any:
			acc = fromMap(rsID, x, acc, keys[1:])
		case []any:
			acc = fromList(rsID, x, acc, keys[1:])
		default:
			acc = append(acc, scopeList(rsID, x)...)
		}
	}
	return acc
}

// normalizeScopes computes a token's scopes as normalize_token_scope does.
func normalizeScopes(rs *ResourceServer, claims map[string]any) ([]string, error) {
	scopes := stringsOf(claims["scope"])
	if rpt := tokenValue(rs.ID, claims, "authorization.permissions.scopes"); len(rpt) > 0 {
		scopes = append(rpt, scopes...)
	}
	if rs.AdditionalScopesKey != "" {
		var extra []string
		for _, p := range strings.Split(rs.AdditionalScopesKey, " ") {
			if p != "" {
				extra = append(extra, tokenValue(rs.ID, claims, p)...)
			}
		}
		scopes = append(extra, scopes...)
	}
	if rs.ScopeAliases != nil {
		expanded := slices.Clone(scopes)
		for _, s := range scopes {
			expanded = append(expanded, rs.ScopeAliases[s]...)
		}
		scopes = expanded
	}
	if rs.ScopePrefix != nil && *rs.ScopePrefix != "" {
		prefix := *rs.ScopePrefix
		kept := scopes[:0:0]
		for _, s := range scopes {
			if rest, ok := strings.CutPrefix(s, prefix); ok {
				kept = append(kept, rest)
			}
		}
		scopes = kept
	}
	slices.Sort(scopes)
	scopes = slices.Compact(scopes)
	if len(scopes) > maxScopeCount {
		return nil, errors.New("too_many_scopes")
	}
	return scopes, nil
}

// expandScope substitutes {vhost} and {claim} variables as parse_scope
// does: the scope is split on '{', '.', '*' and '}'; a variable must be one
// element followed by '}', otherwise the whole scope becomes empty. Values
// are URL-encoded so that they match literally.
func expandScope(scope string, claims map[string]any, vhost string) string {
	var elems []string
	cur := strings.Builder{}
	for _, r := range scope {
		if r == '{' || r == '.' || r == '*' || r == '}' {
			elems = append(elems, cur.String(), string(r))
			cur.Reset()
			continue
		}
		cur.WriteRune(r)
	}
	elems = append(elems, cur.String())
	for len(elems) > 0 && elems[len(elems)-1] == "" {
		elems = elems[:len(elems)-1]
	}
	var out strings.Builder
	const (
		text = iota
		name
		closing
	)
	stage := text
	for _, e := range elems {
		switch stage {
		case text:
			if e == "{" {
				stage = name
			} else {
				out.WriteString(e)
			}
		case name:
			v := e
			if e == "vhost" {
				v = vhost
			} else if s, ok := claims[e].(string); ok {
				v = s
			}
			out.WriteString(url.QueryEscape(v))
			stage = closing
		case closing:
			if e != "}" {
				return ""
			}
			stage = text
		}
	}
	return out.String()
}

type permScope struct {
	vhost, name, routingKey string
	hasKey                  bool
	perm                    string
}

func permissionScopes(scopes []string, claims map[string]any, vhost string) []permScope {
	var out []permScope
	for _, s := range scopes {
		s = expandScope(s, claims, vhost)
		perm, rest, ok := strings.Cut(s, ":")
		if !ok || (perm != "read" && perm != "write" && perm != "configure") {
			continue
		}
		parts := strings.Split(rest, "/")
		switch len(parts) {
		case 2:
			out = append(out, permScope{vhost: parts[0], name: parts[1], perm: perm})
		case 3:
			out = append(out, permScope{vhost: parts[0], name: parts[1], routingKey: parts[2], hasKey: true, perm: perm})
		}
	}
	return out
}

// wildcardMatch is RabbitMQ's wildcard:match: '*' matches any sequence, the
// other parts are URL-decoded and matched left to right at their first
// occurrence (without backtracking).
func wildcardMatch(subject, pattern string) bool {
	raw := strings.Split(pattern, "*")
	parts := make([]string, len(raw))
	for i, p := range raw {
		d, err := url.QueryUnescape(p)
		if err != nil {
			return false
		}
		parts[i] = d
	}
	if !strings.HasPrefix(subject, parts[0]) {
		return false
	}
	pos, rest := len(parts[0]), parts[1:]
	for {
		switch {
		case len(rest) == 1 && rest[0] == "":
			return true
		case len(rest) == 0:
			return pos == len(subject)
		case pos == len(subject):
			return false
		case rest[0] == "":
			rest = rest[1:]
			continue
		}
		i := strings.Index(subject[pos:], rest[0])
		if i < 0 {
			return false
		}
		pos += i + len(rest[0])
		rest = rest[1:]
	}
}

// ---- authorization -----------------------------------------------------

func (o *OAuth2Backend) state(id *Identity) (*oauthState, error) {
	st, ok := id.State.(*oauthState)
	if !ok {
		return nil, errors.New("no token")
	}
	if err := o.checkExpiry(st); err != nil {
		return nil, erlString(err.Error())
	}
	return st, nil
}

// erlString is an error RabbitMQ reports as an Erlang string.
type erlString string

func (e erlString) Error() string           { return string(e) }
func (e erlString) ErlangTerm(_ int) string { return fmt.Sprintf("%q", string(e)) }

func (o *OAuth2Backend) VHost(id *Identity, vhost, _ string, _ [][2]string) (bool, error) {
	st, err := o.state(id)
	if err != nil {
		return false, err
	}
	for _, p := range permissionScopes(st.scopes, st.claims, vhost) {
		if wildcardMatch(vhost, p.vhost) {
			return true, nil
		}
	}
	return false, nil
}

func (o *OAuth2Backend) Resource(id *Identity, vhost, _, name, perm string) (bool, error) {
	st, err := o.state(id)
	if err != nil {
		return false, err
	}
	for _, p := range permissionScopes(st.scopes, st.claims, vhost) {
		if p.perm == perm && wildcardMatch(vhost, p.vhost) && wildcardMatch(name, p.name) {
			return true, nil
		}
	}
	return false, nil
}

func (o *OAuth2Backend) Topic(id *Identity, vhost, exchange, perm, routingKey string, _ map[string]string) (bool, error) {
	st, err := o.state(id)
	if err != nil {
		return false, err
	}
	for _, p := range permissionScopes(st.scopes, st.claims, vhost) {
		if p.hasKey && p.perm == perm && wildcardMatch(vhost, p.vhost) && wildcardMatch(exchange, p.name) &&
			wildcardMatch(routingKey, p.routingKey) {
			return true, nil
		}
	}
	return false, nil
}

// Expiry is when the user's token expires, or zero.
func (o *OAuth2Backend) Expiry(id *Identity) time.Time {
	if st, ok := id.State.(*oauthState); ok && st.expires != 0 {
		return time.Unix(st.expires, 0)
	}
	return time.Time{}
}

// Update replaces the token of an identity (AMQP connection.update-secret).
func (o *OAuth2Backend) Update(id *Identity, secret string) (any, []string, error) {
	old, ok := id.State.(*oauthState)
	if !ok {
		return nil, nil, errors.New("no token")
	}
	t, err := parseJWT(secret)
	if err != nil {
		return nil, nil, ErrRefused
	}
	aud, present := t.claims["aud"]
	rs, err := o.resolve(aud, present)
	if err != nil {
		return nil, nil, err
	}
	name, tags, st, err := o.decode(secret, false)
	if err != nil {
		return nil, nil, ErrRefused
	}
	if usernameFrom(rs.PreferredUsernameClaims, old.claims) != name {
		return nil, nil, ErrRefused
	}
	return st, tags, nil
}
