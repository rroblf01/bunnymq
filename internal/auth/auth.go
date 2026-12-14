// Package auth implements users, password hashing and vhost permissions.
package auth

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

// Permission grants configure/write/read access to a virtual host using regular
// expressions, mirroring RabbitMQ's permission model.
type Permission struct {
	VHost     string `json:"vhost"`
	Configure string `json:"configure"`
	Write     string `json:"write"`
	Read      string `json:"read"`
}

// TopicPermission restricts the routing keys a user may publish with
// (write) and bind with (read) on a topic exchange of a virtual host, as in
// RabbitMQ.
type TopicPermission struct {
	VHost    string `json:"vhost"`
	Exchange string `json:"exchange"`
	Write    string `json:"write"`
	Read     string `json:"read"`
}

// User limits, as in RabbitMQ.
const (
	LimitMaxConnections = "max-connections"
	LimitMaxChannels    = "max-channels"
)

// User is a broker account.
type User struct {
	Name             string            `json:"name"`
	Password         string            `json:"password_hash,omitempty"`
	Tags             []string          `json:"tags,omitempty"`
	Permissions      []Permission      `json:"permissions,omitempty"`
	TopicPermissions []TopicPermission `json:"topic_permissions,omitempty"`
	// Limits holds max-connections and max-channels; a negative value means
	// no limit.
	Limits map[string]int64 `json:"limits,omitempty"`
}

func (u User) clone() User {
	u.Permissions = append([]Permission(nil), u.Permissions...)
	u.TopicPermissions = append([]TopicPermission(nil), u.TopicPermissions...)
	if u.Limits != nil {
		l := make(map[string]int64, len(u.Limits))
		for k, v := range u.Limits {
			l[k] = v
		}
		u.Limits = l
	}
	return u
}

// SeedUser is used by configuration to create users on first start.
type SeedUser struct {
	Name     string
	Password string
	VHost    string
	Tags     []string
	// Configure, Write and Read default to ".*" when empty.
	Configure, Write, Read string
}

// Management user tags, as in RabbitMQ.
const (
	TagAdministrator = "administrator"
	TagMonitoring    = "monitoring"
	TagPolicymaker   = "policymaker"
	TagManagement    = "management"
)

// Store keeps users in memory and persists them atomically to users.json.
type Store struct {
	mu       sync.RWMutex
	users    map[string]*User
	path     string
	loopback map[string]bool

	// chain is the auth_backends configuration; empty means the internal
	// backend alone. identities holds the users the chain authenticated
	// with another backend than the internal one, by name.
	chain      []chainEntry
	idMu       sync.RWMutex
	identities map[string]*Identity
}

// New creates a store, loading users.json when present.
func New(dataDir string, seeds []SeedUser, loopbackUsers []string) (*Store, error) {
	s := &Store{
		users:    make(map[string]*User),
		path:     filepath.Join(dataDir, "users.json"),
		loopback: make(map[string]bool),
	}
	for _, name := range loopbackUsers {
		s.loopback[name] = true
	}
	if err := s.load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if len(s.users) == 0 {
		for _, seed := range seeds {
			if seed.Name == "" {
				continue
			}
			vhost := seed.VHost
			if vhost == "" {
				vhost = "/"
			}
			u := &User{
				Name: seed.Name,
				Tags: seed.Tags,
				Permissions: []Permission{{
					VHost:     vhost,
					Configure: orAll(seed.Configure),
					Write:     orAll(seed.Write),
					Read:      orAll(seed.Read),
				}},
			}
			if err := SetPassword(u, seed.Password); err != nil {
				return nil, err
			}
			s.users[u.Name] = u
		}
		if err := s.saveLocked(); err != nil {
			return nil, err
		}
	} else if len(seeds) > 0 && !s.anyAdministratorLocked() {
		// Data directories created before management tags were enforced have
		// no administrator: grant the tag to the configured default user so
		// it keeps access to the management API after an upgrade.
		if u, ok := s.users[seeds[0].Name]; ok && len(seeds[0].Tags) > 0 {
			u.Tags = appendMissing(u.Tags, seeds[0].Tags...)
			if err := s.saveLocked(); err != nil {
				return nil, err
			}
		}
	}
	return s, nil
}

func orAll(pattern string) string {
	if pattern == "" {
		return ".*"
	}
	return pattern
}

func (s *Store) anyAdministratorLocked() bool {
	for _, u := range s.users {
		if hasTag(u.Tags, TagAdministrator) {
			return true
		}
	}
	return false
}

func appendMissing(tags []string, add ...string) []string {
	for _, t := range add {
		if !hasTag(tags, t) {
			tags = append(tags, t)
		}
	}
	return tags
}

func hasTag(tags []string, tag string) bool {
	for _, t := range tags {
		if t == tag {
			return true
		}
	}
	return false
}

// HasTag reports whether a user carries a management tag.
func (s *Store) hasTagInternal(username, tag string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u := s.users[username]
	return u != nil && hasTag(u.Tags, tag)
}

// Tags returns a user's tags.
func (s *Store) tagsInternal(username string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if u := s.users[username]; u != nil {
		return append([]string(nil), u.Tags...)
	}
	return nil
}

// Update modifies a user, creating it when absent, and persists the change.
func (s *Store) Update(name string, fn func(u *User) error) error {
	if name == "" {
		return errors.New("auth: empty user name")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[name]
	var copyU User
	if ok {
		copyU = u.clone()
	} else {
		copyU = User{Name: name}
	}
	if err := fn(&copyU); err != nil {
		return err
	}
	s.users[name] = &copyU
	return s.saveLocked()
}

// SetPermission grants or replaces a user's permissions in a virtual host.
func (s *Store) SetPermission(name string, p Permission) error {
	for _, re := range []string{p.Configure, p.Write, p.Read} {
		if _, err := regexp.Compile(re); err != nil {
			return fmt.Errorf("auth: invalid permission pattern %q: %v", re, err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[name]
	if !ok {
		return fmt.Errorf("auth: user %q not found", name)
	}
	c := u.clone()
	perms := make([]Permission, 0, len(u.Permissions)+1)
	for _, old := range u.Permissions {
		if old.VHost != p.VHost {
			perms = append(perms, old)
		}
	}
	c.Permissions = append(perms, p)
	s.users[name] = &c
	return s.saveLocked()
}

// DeleteVHostPermissions revokes every user's permissions and topic
// permissions on a vhost.
func (s *Store) DeleteVHostPermissions(vhost string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := false
	for name, u := range s.users {
		c := u.clone()
		perms := c.Permissions[:0]
		for _, p := range c.Permissions {
			if p.VHost == vhost {
				changed = true
				continue
			}
			perms = append(perms, p)
		}
		c.Permissions = perms
		tps := c.TopicPermissions[:0]
		for _, p := range c.TopicPermissions {
			if p.VHost == vhost {
				changed = true
				continue
			}
			tps = append(tps, p)
		}
		c.TopicPermissions = tps
		s.users[name] = &c
	}
	if changed {
		_ = s.saveLocked()
	}
}

// DeletePermission revokes a user's permissions in a virtual host.
func (s *Store) DeletePermission(name, vhost string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[name]
	if !ok {
		return fmt.Errorf("auth: user %q not found", name)
	}
	c := u.clone()
	perms := c.Permissions[:0]
	found := false
	for _, old := range c.Permissions {
		if old.VHost == vhost {
			found = true
			continue
		}
		perms = append(perms, old)
	}
	if !found {
		return fmt.Errorf("auth: no permissions for user %q in vhost %q", name, vhost)
	}
	c.Permissions = perms
	s.users[name] = &c
	return s.saveLocked()
}

func (s *Store) load() error {
	b, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}
	var users []*User
	if err := json.Unmarshal(b, &users); err != nil {
		return err
	}
	for _, u := range users {
		if u.Name != "" {
			s.users[u.Name] = u
		}
	}
	return nil
}

func (s *Store) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	users := make([]*User, 0, len(s.users))
	for _, u := range s.users {
		users = append(users, u)
	}
	b, err := json.MarshalIndent(users, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

// Authenticate validates a username and password. The remote address is used
// to enforce loopback-only accounts.
func (s *Store) authenticateInternal(username, password string, remote net.Addr) bool {
	s.mu.RLock()
	u := s.users[username]
	restricted := s.loopback[username]
	s.mu.RUnlock()
	if u == nil {
		return false
	}
	if !VerifyPassword(u, password) {
		return false
	}
	if restricted {
		host, _, err := net.SplitHostPort(remote.String())
		if err != nil {
			return false
		}
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return false
		}
	}
	return true
}

// permissionRegexps caches compiled permission patterns: Can runs on every
// publish and declaration, and users share a handful of patterns. A pattern
// that does not compile is cached as nil and grants nothing.
var permissionRegexps sync.Map // string -> *regexp.Regexp

func compilePermission(pattern string) *regexp.Regexp {
	if re, ok := permissionRegexps.Load(pattern); ok {
		return re.(*regexp.Regexp)
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		re = nil
	}
	permissionRegexps.Store(pattern, re)
	return re
}

// Can checks an action (configure, write or read) on a resource in a vhost.
func (s *Store) canInternal(username, vhost, resource, action string) bool {
	s.mu.RLock()
	u := s.users[username]
	s.mu.RUnlock()
	if u == nil {
		return false
	}
	for _, p := range u.Permissions {
		if p.VHost != vhost {
			continue
		}
		pattern := p.Read
		switch action {
		case "configure":
			pattern = p.Configure
		case "write":
			pattern = p.Write
		}
		if pattern == "" {
			continue
		}
		if pattern == ".*" {
			return true
		}
		re := compilePermission(pattern)
		if re != nil && re.MatchString(resource) {
			return true
		}
	}
	return false
}

// HasVHost reports whether a user has any permission in a virtual host.
func (s *Store) hasVHostInternal(username, vhost string) bool {
	s.mu.RLock()
	u := s.users[username]
	s.mu.RUnlock()
	if u == nil {
		return false
	}
	for _, p := range u.Permissions {
		if p.VHost == vhost {
			return true
		}
	}
	return false
}

// Get returns a copy of a user.
func (s *Store) Get(name string) (User, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u, ok := s.users[name]
	if !ok {
		return User{}, false
	}
	return u.clone(), true
}

// ErrUserNotFound is returned for an operation on a missing user.
var ErrUserNotFound = errors.New("auth: user not found")

// SetTopicPermission grants or replaces a user's topic permission on an
// exchange of a virtual host. It reports whether one existed.
func (s *Store) SetTopicPermission(name string, p TopicPermission) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[name]
	if !ok {
		return false, ErrUserNotFound
	}
	c := u.clone()
	existed := false
	for i, old := range c.TopicPermissions {
		if old.VHost == p.VHost && old.Exchange == p.Exchange {
			c.TopicPermissions[i] = p
			existed = true
		}
	}
	if !existed {
		c.TopicPermissions = append(c.TopicPermissions, p)
	}
	s.users[name] = &c
	return existed, s.saveLocked()
}

// DeleteTopicPermissions revokes a user's topic permissions in a virtual
// host: on one exchange, or on every exchange when exchange is empty. It
// reports whether any was removed.
func (s *Store) DeleteTopicPermissions(name, vhost, exchange string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[name]
	if !ok {
		return false, ErrUserNotFound
	}
	c := u.clone()
	kept := c.TopicPermissions[:0]
	for _, p := range c.TopicPermissions {
		if p.VHost == vhost && (exchange == "" || p.Exchange == exchange) {
			continue
		}
		kept = append(kept, p)
	}
	if len(kept) == len(u.TopicPermissions) {
		return false, nil
	}
	c.TopicPermissions = kept
	s.users[name] = &c
	return true, s.saveLocked()
}

// CanTopic checks write or read access to a routing key on a topic exchange
// like rabbit_auth_backend_internal: without a topic permission for the
// exchange access is granted; otherwise the routing key must match the
// pattern after {username}, {vhost} and the other variables are expanded. An
// empty pattern matches only the empty routing key.
func (s *Store) canTopicInternal(username, vhost, exchange, routingKey, action string, vars map[string]string) bool {
	s.mu.RLock()
	u := s.users[username]
	s.mu.RUnlock()
	if u == nil {
		return false
	}
	for _, p := range u.TopicPermissions {
		if p.VHost != vhost || p.Exchange != exchange {
			continue
		}
		pattern := p.Read
		if action == "write" {
			pattern = p.Write
		}
		if pattern == "" {
			pattern = "^$"
		}
		if strings.Contains(pattern, "{") {
			pattern = expandTopicPattern(pattern, username, vhost, vars)
		}
		re := compilePermission(pattern)
		return re != nil && re.MatchString(routingKey)
	}
	return true
}

func expandTopicPattern(pattern, username, vhost string, vars map[string]string) string {
	pattern = strings.ReplaceAll(pattern, "{username}", username)
	pattern = strings.ReplaceAll(pattern, "{vhost}", vhost)
	for k, v := range vars {
		pattern = strings.ReplaceAll(pattern, "{"+k+"}", v)
	}
	return pattern
}

// HasTopicPermissions reports whether a user has topic permissions in a
// virtual host, so callers can skip building the check's arguments.
func (s *Store) hasTopicPermissionsInternal(username, vhost string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if u := s.users[username]; u != nil {
		for _, p := range u.TopicPermissions {
			if p.VHost == vhost {
				return true
			}
		}
	}
	return false
}

// SetLimit sets a user limit (max-connections or max-channels).
func (s *Store) SetLimit(name, limit string, value int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[name]
	if !ok {
		return ErrUserNotFound
	}
	c := u.clone()
	if c.Limits == nil {
		c.Limits = map[string]int64{}
	}
	c.Limits[limit] = value
	s.users[name] = &c
	return s.saveLocked()
}

// ClearLimit removes a user limit; removing one that is not set succeeds.
func (s *Store) ClearLimit(name, limit string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[name]
	if !ok {
		return ErrUserNotFound
	}
	if _, set := u.Limits[limit]; !set {
		return nil
	}
	c := u.clone()
	delete(c.Limits, limit)
	if len(c.Limits) == 0 {
		c.Limits = nil
	}
	s.users[name] = &c
	return s.saveLocked()
}

// Limit returns a user limit; ok is false when it is not set or negative.
func (s *Store) Limit(name, limit string) (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u := s.users[name]
	if u == nil {
		return 0, false
	}
	v, set := u.Limits[limit]
	return v, set && v >= 0
}

// List returns all users.
func (s *Store) List() []User {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]User, 0, len(s.users))
	for _, u := range s.users {
		out = append(out, u.clone())
	}
	return out
}

// Add creates or replaces a user and persists the change.
func (s *Store) Add(name, password string, tags []string, permissions []Permission) error {
	if name == "" {
		return errors.New("auth: empty user name")
	}
	u := &User{Name: name, Tags: tags, Permissions: permissions}
	if err := SetPassword(u, password); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.users[name] = u
	return s.saveLocked()
}

// Upsert stores a user as-is, including a pre-hashed password. It is used by
// definitions import.
func (s *Store) Upsert(u User) error {
	if u.Name == "" {
		return errors.New("auth: empty user name")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	copyU := u
	s.users[u.Name] = &copyU
	return s.saveLocked()
}

// Delete removes a user.
func (s *Store) Delete(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.users[name]; !ok {
		return fmt.Errorf("auth: user %q not found", name)
	}
	delete(s.users, name)
	return s.saveLocked()
}

// SetPassword updates a user's password.
func (s *Store) SetPassword(name, password string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[name]
	if !ok {
		return fmt.Errorf("auth: user %q not found", name)
	}
	c := u.clone()
	if err := SetPassword(&c, password); err != nil {
		return err
	}
	s.users[name] = &c
	return s.saveLocked()
}

// HashingModule is the algorithm used for new passwords, as RabbitMQ's
// password_hashing_module setting. Like RabbitMQ it defaults to salted
// SHA-256, so exported definitions can be imported by RabbitMQ.
var HashingModule = RabbitSHA256

// SetPassword hashes and stores a password on a user value.
func SetPassword(u *User, password string) error {
	return SetPasswordWith(u, HashingModule, password)
}

// SetPasswordWith hashes a password with a RabbitMQ hashing algorithm: a
// random 4-byte salt followed by hash(salt + password), base64-encoded.
func SetPasswordWith(u *User, algorithm, password string) error {
	sum, ok := hashers[algorithm]
	if !ok {
		return fmt.Errorf("auth: unsupported hashing algorithm %q", algorithm)
	}
	salt := make([]byte, 4)
	if _, err := rand.Read(salt); err != nil {
		return err
	}
	raw := append(salt, sum(append(append([]byte(nil), salt...), password...))...)
	u.Password = algorithm + "$" + base64.StdEncoding.EncodeToString(raw)
	return nil
}

var hashers = map[string]func([]byte) []byte{
	RabbitSHA256: func(b []byte) []byte { h := sha256.Sum256(b); return h[:] },
	RabbitSHA512: func(b []byte) []byte { h := sha512.Sum512(b); return h[:] },
	RabbitMD5:    func(b []byte) []byte { h := md5.Sum(b); return h[:] },
}

// RabbitMQ password hashing algorithms accepted in imported definitions.
const (
	RabbitSHA256 = "rabbit_password_hashing_sha256"
	RabbitSHA512 = "rabbit_password_hashing_sha512"
	RabbitMD5    = "rabbit_password_hashing_md5"
)

// SetPasswordHash stores a password hash exported by RabbitMQ: base64 of a
// 4-byte salt followed by hash(salt + password). An empty algorithm means
// SHA-256, RabbitMQ's default.
func SetPasswordHash(u *User, algorithm, hash string) error {
	if algorithm == "" {
		algorithm = RabbitSHA256
	}
	if strings.HasPrefix(hash, "pbkdf2_sha256$") {
		u.Password = hash
		return nil
	}
	switch algorithm {
	case RabbitSHA256, RabbitSHA512, RabbitMD5:
	default:
		return fmt.Errorf("auth: unsupported hashing algorithm %q", algorithm)
	}
	if hash == "" {
		u.Password = ""
		return nil
	}
	if _, err := base64.StdEncoding.DecodeString(hash); err != nil {
		return fmt.Errorf("auth: invalid password hash: %v", err)
	}
	u.Password = algorithm + "$" + hash
	return nil
}

// VerifyPassword compares a password with a stored hash. Users without a
// password hash cannot authenticate with a password.
func VerifyPassword(u *User, password string) bool {
	algorithm, rest, ok := strings.Cut(u.Password, "$")
	if !ok {
		return false
	}
	switch algorithm {
	case "pbkdf2_sha256":
		return verifyPBKDF2(rest, password)
	case RabbitSHA256, RabbitSHA512, RabbitMD5:
		return verifySalted(rest, password, hashers[algorithm])
	}
	return false
}

func verifySalted(encoded, password string, sum func([]byte) []byte) bool {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(raw) <= 4 {
		return false
	}
	salt, want := raw[:4], raw[4:]
	got := sum(append(append([]byte(nil), salt...), password...))
	return subtle.ConstantTimeCompare(got, want) == 1
}

func verifyPBKDF2(rest, password string) bool {
	parts := strings.Split(rest, "$")
	if len(parts) != 3 {
		return false
	}
	iter, err := strconv.Atoi(parts[0])
	if err != nil || iter <= 0 || iter > 10_000_000 {
		return false
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	want, err := base64.RawStdEncoding.DecodeString(parts[2])
	if err != nil {
		return false
	}
	got := pbkdf2SHA256([]byte(password), salt, iter, len(want))
	return subtle.ConstantTimeCompare(got, want) == 1
}

// pbkdf2SHA256 is a small, dependency-free PBKDF2-HMAC-SHA256 implementation.
func pbkdf2SHA256(password, salt []byte, iter, keyLen int) []byte {
	hLen := sha256.Size
	numBlocks := (keyLen + hLen - 1) / hLen
	out := make([]byte, 0, numBlocks*hLen)
	var block [4]byte
	for i := 1; i <= numBlocks; i++ {
		block[0] = byte(i >> 24)
		block[1] = byte(i >> 16)
		block[2] = byte(i >> 8)
		block[3] = byte(i)
		mac := hmac.New(sha256.New, password)
		mac.Write(salt)
		mac.Write(block[:])
		u := mac.Sum(nil)
		t := append([]byte(nil), u...)
		for n := 1; n < iter; n++ {
			mac = hmac.New(sha256.New, password)
			mac.Write(u)
			u = mac.Sum(nil)
			for j := range t {
				t[j] ^= u[j]
			}
		}
		out = append(out, t...)
	}
	return out[:keyLen]
}
