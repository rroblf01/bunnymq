package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDefaults(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AMQPListen != "0.0.0.0:5672" || cfg.DefaultUser != "guest" {
		t.Fatalf("unexpected defaults %#v", cfg)
	}
	if cfg.DataDir == "" || cfg.FrameMax < 4096 {
		t.Fatalf("invalid defaults %#v", cfg)
	}
}

func TestFileAndEnvironment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"default_user":"app","data_dir":"`+dir+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BUNNYMQ_DEFAULT_PASS", "secret")
	t.Setenv("BUNNYMQ_HEARTBEAT", "15")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DefaultUser != "app" || cfg.DefaultPass != "secret" {
		t.Fatalf("unexpected config %#v", cfg)
	}
	if cfg.Heartbeat != 15 {
		t.Fatalf("heartbeat=%d", cfg.Heartbeat)
	}
}

func TestEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err != nil {
		t.Fatal(err)
	}
}
