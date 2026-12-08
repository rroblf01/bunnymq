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
	if !s.Can("guest", "/", "anything", "read") {
		t.Fatal("default permission missing")
	}
	if err := s.Add("app", "secret", []string{"monitoring"}, []Permission{{
		VHost: "/", Configure: "^app\\.", Write: "^app\\.", Read: "^app\\.",
	}}); err != nil {
		t.Fatal(err)
	}
	if !s.Can("app", "/", "app.orders", "write") {
		t.Fatal("expected write permission")
	}
	if s.Can("app", "/", "other", "write") {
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
