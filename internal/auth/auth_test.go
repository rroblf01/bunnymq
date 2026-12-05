package auth

import (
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
