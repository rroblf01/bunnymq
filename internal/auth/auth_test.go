package auth

import (
	"crypto/sha256"
	"encoding/base64"
	"net"
	"testing"
)

func TestPasswordAndPermissions(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir, []SeedUser{{Name: "guest", Password: "guest", VHost: "/"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Authenticate("guest", "guest", &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1}) {
		t.Fatal("guest authentication failed")
	}
	if s.Authenticate("guest", "wrong", &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1}) {
		t.Fatal("wrong password accepted")
	}
	if !s.Can("guest", "/", "queue", "anything", "read") {
		t.Fatal("default permission missing")
	}
	if err := s.Add("app", "secret", []string{"monitoring"}, []Permission{{
		VHost: "/", Configure: "^app\\.", Write: "^app\\.", Read: "^app\\.",
	}}); err != nil {
		t.Fatal(err)
	}
	if !s.Can("app", "/", "queue", "app.orders", "write") {
		t.Fatal("expected write permission")
	}
	if s.Can("app", "/", "queue", "other", "write") {
		t.Fatal("unexpected write permission")
	}
	if !s.HasVHost("app", "/") || s.HasVHost("app", "/missing") {
		t.Fatal("vhost lookup failed")
	}
}

func TestLoopbackUsers(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir, []SeedUser{{Name: "guest", Password: "guest"}}, []string{"guest"})
	if err != nil {
		t.Fatal(err)
	}
	loopback := &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1}
	remote := &net.TCPAddr{IP: net.ParseIP("10.0.0.5"), Port: 1}
	if !s.Authenticate("guest", "guest", loopback) {
		t.Fatal("loopback login failed")
	}
	if s.Authenticate("guest", "guest", remote) {
		t.Fatal("remote login should be denied")
	}
}

func TestUserLifecycle(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir, []SeedUser{{Name: "guest", Password: "guest"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetPassword("guest", "new"); err != nil {
		t.Fatal(err)
	}
	if !s.Authenticate("guest", "new", &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1}) {
		t.Fatal("new password rejected")
	}
	if err := s.Delete("guest"); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Get("guest"); ok {
		t.Fatal("user still present")
	}
}

func TestRabbitMQPasswordHashes(t *testing.T) {
	salt := []byte{0xCA, 0xFE, 0xBA, 0xBE}
	sum := sha256.Sum256(append(append([]byte(nil), salt...), "s3cret"...))
	hash := base64.StdEncoding.EncodeToString(append(append([]byte(nil), salt...), sum[:]...))
	u := &User{Name: "imported"}
	if err := SetPasswordHash(u, RabbitSHA256, hash); err != nil {
		t.Fatal(err)
	}
	if !VerifyPassword(u, "s3cret") {
		t.Fatal("RabbitMQ SHA-256 hash rejected the right password")
	}
	if VerifyPassword(u, "wrong") || VerifyPassword(u, hash) {
		t.Fatal("RabbitMQ SHA-256 hash accepted a wrong password or the hash itself")
	}
}

func TestStoredHashIsNeverComparedAsPlaintext(t *testing.T) {
	u := &User{Name: "x", Password: "not-a-known-format"}
	if VerifyPassword(u, "not-a-known-format") {
		t.Fatal("an unknown hash format was compared as a plaintext password")
	}
	if VerifyPassword(&User{Name: "nopass"}, "") {
		t.Fatal("a user without a password hash authenticated")
	}
}

func TestDefaultUserGetsAdministratorOnUpgrade(t *testing.T) {
	dir := t.TempDir()
	if _, err := New(dir, []SeedUser{{Name: "guest", Password: "guest", VHost: "/"}}, nil); err != nil {
		t.Fatal(err)
	}
	s, err := New(dir, []SeedUser{{Name: "guest", Password: "guest", VHost: "/", Tags: []string{TagAdministrator}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !s.HasTag("guest", TagAdministrator) {
		t.Fatal("default user did not get the administrator tag on upgrade")
	}
}

func TestTopicPermissionsAndLimits(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir, []SeedUser{{Name: "guest", Password: "guest", VHost: "/"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !s.CanTopic("guest", "/", "amq.topic", "any.key", "write", nil) {
		t.Fatal("access refused without topic permissions")
	}
	if _, err := s.SetTopicPermission("guest", TopicPermission{VHost: "/", Exchange: "amq.topic",
		Write: "^{username}\\.{client_id}\\.", Read: ""}); err != nil {
		t.Fatal(err)
	}
	vars := map[string]string{"client_id": "c1"}
	for key, want := range map[string]bool{"guest.c1.x": true, "guest.c2.x": false, "x.guest.c1": false} {
		if got := s.CanTopic("guest", "/", "amq.topic", key, "write", vars); got != want {
			t.Errorf("write %q = %v, want %v", key, got, want)
		}
	}
	// An empty pattern only matches the empty routing key.
	if s.CanTopic("guest", "/", "amq.topic", "a", "read", vars) || !s.CanTopic("guest", "/", "amq.topic", "", "read", vars) {
		t.Fatal("empty read pattern")
	}
	// Other exchanges are not restricted.
	if !s.CanTopic("guest", "/", "other", "a", "read", nil) {
		t.Fatal("permission applied to another exchange")
	}
	if err := s.SetLimit("guest", LimitMaxChannels, 3); err != nil {
		t.Fatal(err)
	}
	if err := s.SetLimit("guest", LimitMaxConnections, -1); err != nil {
		t.Fatal(err)
	}

	// Everything persists.
	s2, err := New(dir, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := s2.Limit("guest", LimitMaxChannels); !ok || n != 3 {
		t.Fatalf("max-channels = %d, %v", n, ok)
	}
	if _, ok := s2.Limit("guest", LimitMaxConnections); ok {
		t.Fatal("a negative limit must mean no limit")
	}
	if s2.CanTopic("guest", "/", "amq.topic", "guest.c2.x", "write", vars) {
		t.Fatal("topic permission lost")
	}
	s2.DeleteVHostPermissions("/")
	if s2.HasTopicPermissions("guest", "/") {
		t.Fatal("topic permissions survive their vhost")
	}
}
