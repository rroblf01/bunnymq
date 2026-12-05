// Package auth implements users, password hashing and vhost permissions.
package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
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

const hashIterations = 120000

// Permission grants configure/write/read access to a virtual host using regular
// expressions, mirroring RabbitMQ's permission model.
type Permission struct {
	VHost     string `json:"vhost"`
	Configure string `json:"configure"`
	Write     string `json:"write"`
	Read      string `json:"read"`
}

// User is a broker account.
type User struct {
	Name        string       `json:"name"`
	Password    string       `json:"password_hash,omitempty"`
	Tags        []string     `json:"tags,omitempty"`
	Permissions []Permission `json:"permissions,omitempty"`
}

// SeedUser is used by configuration to create users on first start.
type SeedUser struct {
	Name     string
	Password string
	VHost    string
}

// Store keeps users in memory and persists them atomically to users.json.
type Store struct {
	mu       sync.RWMutex
	users    map[string]*User
	path     string
	loopback map[string]bool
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
				Permissions: []Permission{{
					VHost: vhost, Configure: ".*", Write: ".*", Read: ".*",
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
	}
	return s, nil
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
func (s *Store) Authenticate(username, password string, remote net.Addr) bool {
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

// Can checks an action (configure, write or read) on a resource in a vhost.
func (s *Store) Can(username, vhost, resource, action string) bool {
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
		re, err := regexp.Compile(pattern)
		if err != nil {
			continue
		}
		if re.MatchString(resource) {
			return true
		}
	}
	return false
}

// HasVHost reports whether a user has any permission in a virtual host.
func (s *Store) HasVHost(username, vhost string) bool {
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
	return *u, true
}

// List returns all users.
func (s *Store) List() []User {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]User, 0, len(s.users))
	for _, u := range s.users {
		out = append(out, *u)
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
	if err := SetPassword(u, password); err != nil {
		return err
	}
	return s.saveLocked()
}

// SetPassword hashes and stores a password on a user value.
func SetPassword(u *User, password string) error {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return err
	}
	sum := pbkdf2SHA256([]byte(password), salt, hashIterations, 32)
	u.Password = fmt.Sprintf("pbkdf2_sha256$%d$%s$%s", hashIterations,
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(sum))
	return nil
}

// VerifyPassword compares a password with a stored hash.
func VerifyPassword(u *User, password string) bool {
	parts := strings.Split(u.Password, "$")
	if len(parts) != 4 || parts[0] != "pbkdf2_sha256" {
		// Allow plaintext hashes imported from simple configuration.
		return subtle.ConstantTimeCompare([]byte(u.Password), []byte(password)) == 1
	}
	iter, err := strconv.Atoi(parts[1])
	if err != nil || iter <= 0 || iter > 10_000_000 {
		return false
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[2])
	if err != nil {
		return false
	}
	want, err := base64.RawStdEncoding.DecodeString(parts[3])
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
