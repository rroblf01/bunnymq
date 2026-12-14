package auth

import (
	"errors"
	"fmt"
	"regexp"
)

// Mutation is one change to the users, in the form a cluster replicates:
// the work that is not deterministic, hashing a password for instance, is
// done before, so every node applying it reaches the same state.
type Mutation struct {
	Op         string           `json:"op"`
	Name       string           `json:"name"`
	User       *User            `json:"user,omitempty"`
	Permission *Permission      `json:"permission,omitempty"`
	Topic      *TopicPermission `json:"topic,omitempty"`
	VHost      string           `json:"vhost,omitempty"`
	Exchange   string           `json:"exchange,omitempty"`
	Limit      string           `json:"limit,omitempty"`
	Value      int64            `json:"value,omitempty"`
	Password   string           `json:"password,omitempty"`
}

// Mutation operations.
const (
	mutPut              = "put"
	mutDelete           = "delete"
	mutPassword         = "password"
	mutPermission       = "permission"
	mutDeletePermission = "delete_permission"
	mutTopic            = "topic"
	mutDeleteTopic      = "delete_topic"
	mutLimit            = "limit"
	mutClearLimit       = "clear_limit"
)

// Outcome is the result of applying a Mutation.
type Outcome struct {
	Existed  bool   `json:"existed,omitempty"`
	Err      string `json:"err,omitempty"`
	NotFound bool   `json:"not_found,omitempty"`
}

func outcomeOf(existed bool, err error) Outcome {
	switch {
	case err == nil:
		return Outcome{Existed: existed}
	case errors.Is(err, ErrUserNotFound):
		return Outcome{NotFound: true}
	default:
		return Outcome{Existed: existed, Err: err.Error()}
	}
}

func (o Outcome) err() error {
	switch {
	case o.NotFound:
		return ErrUserNotFound
	case o.Err != "":
		return errors.New(o.Err)
	}
	return nil
}

// SetReplicator makes the store a cluster member's: from then on every
// change is a Mutation that fn replicates, and users.json is no longer
// written, as the replicated log keeps the users.
func (s *Store) SetReplicator(fn func(Mutation) (Outcome, error)) {
	s.replMu.Lock()
	s.repl = fn
	s.replMu.Unlock()
	s.mu.Lock()
	s.replicated = fn != nil
	s.mu.Unlock()
}

func (s *Store) commit(m Mutation) (bool, error) {
	s.replMu.RLock()
	fn := s.repl
	s.replMu.RUnlock()
	var o Outcome
	if fn == nil {
		o = s.Apply(m)
	} else {
		var err error
		if o, err = fn(m); err != nil {
			return false, err
		}
	}
	return o.Existed, o.err()
}

// Apply applies a mutation to this node's users.
func (s *Store) Apply(m Mutation) Outcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	existed, err := s.applyLocked(m)
	if err == nil {
		err = s.saveLocked()
	}
	return outcomeOf(existed, err)
}

func (s *Store) applyLocked(m Mutation) (bool, error) {
	if m.Op == mutPut {
		if m.User == nil || m.User.Name == "" {
			return false, errors.New("auth: empty user name")
		}
		_, existed := s.users[m.User.Name]
		u := m.User.clone()
		s.users[u.Name] = &u
		return existed, nil
	}
	u, ok := s.users[m.Name]
	if !ok {
		switch m.Op {
		case mutDelete, mutPassword, mutPermission, mutDeletePermission:
			return false, fmt.Errorf("auth: user %q not found", m.Name)
		}
		return false, ErrUserNotFound
	}
	c := u.clone()
	existed := false
	switch m.Op {
	case mutDelete:
		delete(s.users, m.Name)
		return true, nil
	case mutPassword:
		c.Password = m.Password
	case mutPermission:
		p := *m.Permission
		perms := make([]Permission, 0, len(c.Permissions)+1)
		for _, old := range c.Permissions {
			if old.VHost != p.VHost {
				perms = append(perms, old)
			}
		}
		c.Permissions = append(perms, p)
	case mutDeletePermission:
		perms := c.Permissions[:0]
		for _, old := range c.Permissions {
			if old.VHost == m.VHost {
				existed = true
				continue
			}
			perms = append(perms, old)
		}
		if !existed {
			return false, fmt.Errorf("auth: no permissions for user %q in vhost %q", m.Name, m.VHost)
		}
		c.Permissions = perms
	case mutTopic:
		p := *m.Topic
		for i, old := range c.TopicPermissions {
			if old.VHost == p.VHost && old.Exchange == p.Exchange {
				c.TopicPermissions[i] = p
				existed = true
			}
		}
		if !existed {
			c.TopicPermissions = append(c.TopicPermissions, p)
		}
	case mutDeleteTopic:
		kept := c.TopicPermissions[:0]
		for _, p := range c.TopicPermissions {
			if p.VHost == m.VHost && (m.Exchange == "" || p.Exchange == m.Exchange) {
				continue
			}
			kept = append(kept, p)
		}
		if len(kept) == len(u.TopicPermissions) {
			return false, nil
		}
		c.TopicPermissions = kept
		existed = true
	case mutLimit:
		if c.Limits == nil {
			c.Limits = map[string]int64{}
		}
		c.Limits[m.Limit] = m.Value
	case mutClearLimit:
		if _, set := c.Limits[m.Limit]; !set {
			return false, nil
		}
		delete(c.Limits, m.Limit)
		if len(c.Limits) == 0 {
			c.Limits = nil
		}
	default:
		return false, fmt.Errorf("auth: unknown mutation %q", m.Op)
	}
	s.users[m.Name] = &c
	return existed, nil
}

// Update modifies a user, creating it when absent, and persists the change.
func (s *Store) Update(name string, fn func(u *User) error) error {
	if name == "" {
		return errors.New("auth: empty user name")
	}
	u, ok := s.Get(name)
	if !ok {
		u = User{Name: name}
	}
	if err := fn(&u); err != nil {
		return err
	}
	u.Name = name
	_, err := s.commit(Mutation{Op: mutPut, User: &u})
	return err
}

// SetPermission grants or replaces a user's permissions in a virtual host.
func (s *Store) SetPermission(name string, p Permission) error {
	for _, re := range []string{p.Configure, p.Write, p.Read} {
		if _, err := regexp.Compile(re); err != nil {
			return fmt.Errorf("auth: invalid permission pattern %q: %v", re, err)
		}
	}
	_, err := s.commit(Mutation{Op: mutPermission, Name: name, Permission: &p})
	return err
}

// DeletePermission revokes a user's permissions in a virtual host.
func (s *Store) DeletePermission(name, vhost string) error {
	_, err := s.commit(Mutation{Op: mutDeletePermission, Name: name, VHost: vhost})
	return err
}

// SetTopicPermission grants or replaces a user's topic permission on an
// exchange of a virtual host. It reports whether one existed.
func (s *Store) SetTopicPermission(name string, p TopicPermission) (bool, error) {
	return s.commit(Mutation{Op: mutTopic, Name: name, Topic: &p})
}

// DeleteTopicPermissions revokes a user's topic permissions in a virtual
// host: on one exchange, or on every exchange when exchange is empty. It
// reports whether any was removed.
func (s *Store) DeleteTopicPermissions(name, vhost, exchange string) (bool, error) {
	return s.commit(Mutation{Op: mutDeleteTopic, Name: name, VHost: vhost, Exchange: exchange})
}

// SetLimit sets a user limit (max-connections or max-channels).
func (s *Store) SetLimit(name, limit string, value int64) error {
	_, err := s.commit(Mutation{Op: mutLimit, Name: name, Limit: limit, Value: value})
	return err
}

// ClearLimit removes a user limit; removing one that is not set succeeds.
func (s *Store) ClearLimit(name, limit string) error {
	_, err := s.commit(Mutation{Op: mutClearLimit, Name: name, Limit: limit})
	return err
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
	_, err := s.commit(Mutation{Op: mutPut, User: u})
	return err
}

// Upsert stores a user as-is, including a pre-hashed password. It is used by
// definitions import.
func (s *Store) Upsert(u User) error {
	if u.Name == "" {
		return errors.New("auth: empty user name")
	}
	_, err := s.commit(Mutation{Op: mutPut, User: &u})
	return err
}

// Delete removes a user.
func (s *Store) Delete(name string) error {
	_, err := s.commit(Mutation{Op: mutDelete, Name: name})
	return err
}

// SetPassword updates a user's password.
func (s *Store) SetPassword(name, password string) error {
	u, ok := s.Get(name)
	if !ok {
		return fmt.Errorf("auth: user %q not found", name)
	}
	if err := SetPassword(&u, password); err != nil {
		return err
	}
	_, err := s.commit(Mutation{Op: mutPassword, Name: name, Password: u.Password})
	return err
}

// Users returns a copy of every user, for a cluster snapshot.
func (s *Store) Users() []User { return s.List() }

// Restore replaces every user, as a cluster snapshot is installed.
func (s *Store) Restore(users []User) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.users = make(map[string]*User, len(users))
	for _, u := range users {
		c := u.clone()
		s.users[c.Name] = &c
	}
	return s.saveLocked()
}
