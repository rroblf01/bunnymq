package auth

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
)

// Authentication and authorization backends, as RabbitMQ's auth_backends:
// a list of entries, each with one backend that authenticates (authn) and
// the backends that then authorize the user (authz). Entries are tried in
// order until one authenticates the user; a refusal or an error moves on to
// the next one. Every authz backend of the entry must then allow each
// access. Without a configured chain only the internal backend (the users
// of this Store) is used.

// LoginRequest is what a client presents to log in.
type LoginRequest struct {
	Username string
	Password string
	Remote   net.Addr
	// Extra are protocol-specific credentials sent along to the backends,
	// in order: the vhost for STOMP, the vhost and client id for MQTT. An
	// entry named "password" places the password among them (its value is
	// ignored); otherwise the password comes first.
	Extra [][2]string
}

// Identity is a user authenticated by a backend other than the internal
// one, with what its authz backends need to check its accesses.
type Identity struct {
	Name  string
	Tags  []string
	Authz []Backend
	// State is backend-specific, such as a decoded OAuth 2 token.
	State any
}

// ErrBackendCrash is a backend failure that crashes the check in RabbitMQ
// (an AMQP connection is then closed with INTERNAL_ERROR).
var ErrBackendCrash = errors.New("crash")

// ErrRefused is returned by a backend that refuses a login.
var ErrRefused = errors.New("refused")

// Backend is an authentication and authorization backend.
type Backend interface {
	// Name is the backend's RabbitMQ module, used in error messages.
	Name() string
	// Login authenticates a user. It returns the user's name (a token-based
	// backend reads it from the token) and tags, or ErrRefused or another
	// error.
	Login(req LoginRequest) (name string, tags []string, state any, err error)
	// VHost, Resource and Topic check an access. An error is reported to the
	// client as a backend error and refuses the access.
	// ctx is the connection's context, such as the MQTT client id.
	VHost(id *Identity, vhost, ip string, ctx [][2]string) (bool, error)
	Resource(id *Identity, vhost, kind, name, perm string) (bool, error)
	Topic(id *Identity, vhost, exchange, perm, routingKey string, vars map[string]string) (bool, error)
}

// authorizer is implemented by authz backends that must accept a user that
// another backend authenticated (RabbitMQ's user_login_authorization).
type authorizer interface {
	Authorize(name string) (tags []string, err error)
}

// ChainEntry is one auth_backends entry.
type ChainEntry struct {
	Authn Backend
	Authz []Backend
}

type chainEntry = ChainEntry

// SetChain configures the auth_backends chain. Internal returns the
// backend to use for "internal".
func (s *Store) SetChain(entries []ChainEntry) {
	s.mu.Lock()
	s.chain = entries
	s.mu.Unlock()
}

// Internal is the internal backend: the users of this store.
func (s *Store) Internal() Backend { return internalBackend{s} }

// Authenticate checks a username and password.
func (s *Store) Authenticate(username, password string, remote net.Addr) bool {
	_, ok := s.Login(LoginRequest{Username: username, Password: password, Remote: remote})
	return ok
}

// Login authenticates a client through the backend chain and returns the
// user's name.
func (s *Store) Login(req LoginRequest) (string, bool) {
	s.mu.RLock()
	chain := s.chain
	s.mu.RUnlock()
	if len(chain) == 0 {
		if s.authenticateInternal(req.Username, req.Password, req.Remote) {
			s.forget(req.Username)
			return req.Username, true
		}
		return "", false
	}
	for _, e := range chain {
		name, tags, state, err := e.Authn.Login(req)
		if err != nil {
			continue
		}
		id := &Identity{Name: name, Tags: tags, State: state}
		refused := false
		for _, z := range e.Authz {
			if z != e.Authn {
				if a, ok := z.(authorizer); ok {
					t, err := a.Authorize(name)
					if err != nil {
						refused = true
						break
					}
					id.Tags = append(id.Tags, t...)
				}
			}
			id.Authz = append(id.Authz, z)
		}
		if refused {
			continue
		}
		if len(id.Authz) == 1 && isInternal(id.Authz[0]) && isInternal(e.Authn) {
			s.forget(name)
		} else {
			s.remember(id)
		}
		return name, true
	}
	return "", false
}

func isInternal(b Backend) bool {
	_, ok := b.(internalBackend)
	return ok
}

func (s *Store) remember(id *Identity) {
	s.idMu.Lock()
	if s.identities == nil {
		s.identities = make(map[string]*Identity)
	}
	s.identities[id.Name] = id
	s.idMu.Unlock()
}

func (s *Store) forget(name string) {
	s.idMu.Lock()
	delete(s.identities, name)
	s.idMu.Unlock()
}

// identity returns the external identity of a user, or nil for a user of
// the internal backend.
func (s *Store) identity(name string) *Identity {
	s.idMu.RLock()
	defer s.idMu.RUnlock()
	return s.identities[name]
}

// refresher is implemented by backends whose credentials expire and can be
// replaced on an open connection (OAuth 2 tokens).
type refresher interface {
	Expiry(id *Identity) time.Time
	Update(id *Identity, secret string) (state any, tags []string, err error)
}

// Expiry returns when a user's credentials expire, or the zero time.
func (s *Store) Expiry(username string) time.Time {
	id := s.identity(username)
	if id == nil {
		return time.Time{}
	}
	var at time.Time
	for _, z := range id.Authz {
		if r, ok := z.(refresher); ok {
			if t := r.Expiry(id); !t.IsZero() && (at.IsZero() || t.Before(at)) {
				at = t
			}
		}
	}
	return at
}

// ErrSecretRefused is UpdateSecret's error when a backend refuses the new
// secret.
var ErrSecretRefused = errors.New("New secret was refused by one of the backends")

// UpdateSecret replaces the secret (token) of a user whose credentials
// expire, as RabbitMQ's update_state. Users without expiring credentials
// are left alone.
func (s *Store) UpdateSecret(username, secret string) error {
	id := s.identity(username)
	if id == nil {
		return nil
	}
	next := *id
	refreshed := false
	var tags []string
	for _, z := range id.Authz {
		r, ok := z.(refresher)
		if !ok || r.Expiry(id).IsZero() {
			continue
		}
		st, t, err := r.Update(id, secret)
		if err == ErrRefused {
			return ErrSecretRefused
		}
		if err != nil {
			return err
		}
		next.State = st
		tags = append(tags, t...)
		refreshed = true
	}
	if refreshed {
		next.Tags = tags
		s.remember(&next)
	}
	return nil
}

// IsInternal reports whether a user was authenticated by the internal
// backend.
func (s *Store) IsInternal(name string) bool { return s.identity(name) == nil }

// HasTag reports whether a user carries a tag.
func (s *Store) HasTag(username, tag string) bool {
	if id := s.identity(username); id != nil {
		return hasTag(id.Tags, tag)
	}
	return s.hasTagInternal(username, tag)
}

// Tags returns a user's tags.
func (s *Store) Tags(username string) []string {
	if id := s.identity(username); id != nil {
		return append([]string(nil), id.Tags...)
	}
	return s.tagsInternal(username)
}

// HasVHost reports whether a user may access a virtual host.
func (s *Store) HasVHost(username, vhost string) bool {
	return s.HasVHostFrom(username, vhost, nil, nil)
}

// HasVHostFrom reports whether a user connecting from remote may access a
// virtual host; ctx is the connection's context for the backends.
func (s *Store) HasVHostFrom(username, vhost string, remote net.Addr, ctx [][2]string) bool {
	ok, _ := s.CheckVHostFrom(username, vhost, remote, ctx)
	return ok
}

// CheckVHostFrom is HasVHostFrom, also returning a backend error.
func (s *Store) CheckVHostFrom(username, vhost string, remote net.Addr, ctx [][2]string) (bool, *BackendError) {
	id := s.identity(username)
	if id == nil {
		return s.hasVHostInternal(username, vhost), nil
	}
	ip := "unknown"
	if remote != nil {
		if h, _, err := net.SplitHostPort(remote.String()); err == nil {
			ip = h
		}
	}
	for _, z := range id.Authz {
		ok, err := z.VHost(id, vhost, ip, ctx)
		if err != nil {
			return false, &BackendError{Backend: z.Name(), Err: err}
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// Can checks an action (configure, write or read) on a resource (a queue
// or an exchange) of a vhost.
func (s *Store) Can(username, vhost, kind, name, action string) bool {
	ok, _ := s.Check(username, vhost, kind, name, action)
	return ok
}

// Check is Can, also returning the error of the backend that failed, if
// any, for the refusal message.
func (s *Store) Check(username, vhost, kind, name, action string) (bool, *BackendError) {
	id := s.identity(username)
	if id == nil {
		return s.canInternal(username, vhost, name, action), nil
	}
	for _, z := range id.Authz {
		ok, err := z.Resource(id, vhost, kind, name, action)
		if err != nil {
			return false, &BackendError{Backend: z.Name(), Err: err}
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// HasTopicPermissions reports whether topic accesses of a user must be
// checked: always for users of other backends.
func (s *Store) HasTopicPermissions(username, vhost string) bool {
	if s.identity(username) != nil {
		return true
	}
	return s.hasTopicPermissionsInternal(username, vhost)
}

// CanTopic checks write or read access to a routing key on a topic
// exchange.
func (s *Store) CanTopic(username, vhost, exchange, routingKey, action string, vars map[string]string) bool {
	ok, _ := s.CheckTopic(username, vhost, exchange, routingKey, action, vars)
	return ok
}

// CheckTopic is CanTopic, also returning a backend error.
func (s *Store) CheckTopic(username, vhost, exchange, routingKey, action string, vars map[string]string) (bool, *BackendError) {
	id := s.identity(username)
	if id == nil {
		return s.canTopicInternal(username, vhost, exchange, routingKey, action, vars), nil
	}
	all := map[string]string{"username": username, "vhost": vhost}
	for k, v := range vars {
		all[k] = v
	}
	for _, z := range id.Authz {
		ok, err := z.Topic(id, vhost, exchange, action, routingKey, all)
		if err != nil {
			return false, &BackendError{Backend: z.Name(), Err: err}
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// BackendError is an authorization backend's failure.
type BackendError struct {
	Backend string
	Err     error
}

// erlangTerm is implemented by errors that RabbitMQ reports as an Erlang
// term.
type erlangTerm interface {
	ErlangTerm(column int) string
}

// Describe appends the backend error to a refusal message as RabbitMQ does:
// ", backend <module> returned an error: <term>". column is where msg
// starts in the reply text, for the term's line breaks.
func (e *BackendError) Describe(msg string, column int) string {
	msg += ", backend " + e.Backend + " returned an error: "
	if t, ok := e.Err.(erlangTerm); ok {
		return msg + t.ErlangTerm(column+len(msg))
	}
	return msg + e.Err.Error()
}

// ---- the internal backend ----------------------------------------------

type internalBackend struct{ s *Store }

func (b internalBackend) Name() string { return "rabbit_auth_backend_internal" }

func (b internalBackend) Login(req LoginRequest) (string, []string, any, error) {
	if !b.s.authenticateInternal(req.Username, req.Password, req.Remote) {
		return "", nil, nil, ErrRefused
	}
	return req.Username, b.s.tagsInternal(req.Username), nil, nil
}

func (b internalBackend) Authorize(name string) ([]string, error) {
	if _, ok := b.s.Get(name); !ok {
		return nil, fmt.Errorf("user '%s' - not found", name)
	}
	return b.s.tagsInternal(name), nil
}

func (b internalBackend) VHost(id *Identity, vhost, _ string, _ [][2]string) (bool, error) {
	return b.s.hasVHostInternal(id.Name, vhost), nil
}

func (b internalBackend) Resource(id *Identity, vhost, _, name, perm string) (bool, error) {
	return b.s.canInternal(id.Name, vhost, name, perm), nil
}

func (b internalBackend) Topic(id *Identity, vhost, exchange, perm, routingKey string, vars map[string]string) (bool, error) {
	return b.s.canTopicInternal(id.Name, vhost, exchange, routingKey, perm, vars), nil
}

// ParseTags splits a tag list the way RabbitMQ's backends do: on spaces,
// ignoring empty items.
func ParseTags(s string) []string {
	var out []string
	for _, t := range strings.Split(s, " ") {
		if t != "" {
			out = append(out, t)
		}
	}
	return out
}
