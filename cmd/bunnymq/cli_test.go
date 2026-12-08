package main

import (
	"bytes"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// cliEnv is a broker installation in a temporary directory, with the image's
// tool names linked to a freshly built binary.
type cliEnv struct {
	t   *testing.T
	bin string
	env []string
	dir string
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func newCLIEnv(t *testing.T) *cliEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("builds the binary")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	build := exec.Command("go", "build", "-o", filepath.Join(bin, "bunnymq"), ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	for name := range applets {
		if err := os.Symlink("bunnymq", filepath.Join(bin, name)); err != nil {
			t.Fatal(err)
		}
	}
	confd := filepath.Join(dir, "conf.d")
	if err := os.MkdirAll(confd, 0o755); err != nil {
		t.Fatal(err)
	}
	conf := "listeners.tcp.default = 127.0.0.1:" + strconv.Itoa(freePort(t)) + "\n" +
		"management.tcp.port = " + strconv.Itoa(freePort(t)) + "\n" +
		"management.tcp.ip = 127.0.0.1\n"
	if err := os.WriteFile(filepath.Join(dir, "rabbitmq.conf"), []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "enabled_plugins"), []byte("[rabbitmq_management].\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	env := []string{
		"PATH=" + bin + ":" + os.Getenv("PATH"),
		"HOME=" + dir,
		"RABBITMQ_CONFIG_FILE=" + filepath.Join(dir, "rabbitmq.conf"),
		"RABBITMQ_CONFIG_FILES=" + confd,
		"RABBITMQ_ENABLED_PLUGINS_FILE=" + filepath.Join(dir, "enabled_plugins"),
		"BUNNYMQ_DATA_DIR=" + filepath.Join(dir, "data"),
		"RABBITMQ_NODENAME=rabbit@test",
	}
	return &cliEnv{t: t, bin: bin, env: env, dir: dir}
}

// run executes one of the tools and returns its output and exit code.
func (e *cliEnv) run(name string, args ...string) (string, int) {
	e.t.Helper()
	cmd := exec.Command(filepath.Join(e.bin, name), args...)
	cmd.Env = e.env
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		e.t.Fatal(err)
	}
	return out.String(), code
}

func (e *cliEnv) mustRun(name string, args ...string) string {
	e.t.Helper()
	out, code := e.run(name, args...)
	if code != 0 {
		e.t.Fatalf("%s %s: exit %d\n%s", name, strings.Join(args, " "), code, out)
	}
	return out
}

func TestCommandLineTools(t *testing.T) {
	e := newCLIEnv(t)

	if out, code := e.run("rabbitmq-diagnostics", "-q", "ping"); code != exitUnavailable {
		t.Fatalf("ping without a broker: exit %d, want %d\n%s", code, exitUnavailable, out)
	}

	server := exec.Command(filepath.Join(e.bin, "rabbitmq-server"))
	server.Env = e.env
	var logs bytes.Buffer
	server.Stdout, server.Stderr = &logs, &logs
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Wait() }()
	defer func() {
		_ = server.Process.Kill()
		<-done
	}()

	e.mustRun("rabbitmqctl", "await_startup", "--timeout", "20")
	if out := e.mustRun("rabbitmq-diagnostics", "-q", "ping"); strings.TrimSpace(out) != "Ping succeeded" {
		t.Fatalf("ping = %q", out)
	}
	// The string form of a compose healthcheck runs through /bin/sh -c.
	e.mustRun("sh", "-c", "rabbitmq-diagnostics -q check_running && rabbitmq-diagnostics -q check_local_alarms")
	if _, code := e.run("sh", "-c", "rabbitmq-diagnostics -q check_port_listener 1 || exit 3"); code != 3 {
		t.Fatalf("failing check: exit %d, want 3", code)
	}
	e.mustRun("rabbitmq-diagnostics", "-q", "check_port_connectivity")
	if out := e.mustRun("rabbitmq-diagnostics", "-q", "status"); !strings.Contains(out, "Node name: rabbit@test") {
		t.Fatalf("status = %s", out)
	}

	e.mustRun("rabbitmqctl", "add_user", "app", "secret")
	e.mustRun("rabbitmqctl", "set_user_tags", "app", "monitoring")
	e.mustRun("rabbitmqctl", "add_vhost", "dev")
	e.mustRun("rabbitmqctl", "set_permissions", "-p", "dev", "app", ".*", ".*", ".*")
	e.mustRun("rabbitmqctl", "authenticate_user", "app", "secret")
	if _, code := e.run("rabbitmqctl", "authenticate_user", "app", "wrong"); code == 0 {
		t.Fatal("authenticate_user accepted a wrong password")
	}
	if _, code := e.run("rabbitmqctl", "set_permissions", "nobody", ".*", ".*", ".*"); code != exitDataErr {
		t.Fatalf("set_permissions for a missing user: exit %d", code)
	}
	if out := e.mustRun("rabbitmqctl", "-q", "list_users"); !strings.Contains(out, "user\ttags\n") || !strings.Contains(out, "app\t[monitoring]") {
		t.Fatalf("list_users = %q", out)
	}
	if out := e.mustRun("rabbitmqctl", "-s", "list_vhosts"); out != "/\ndev\n" {
		t.Fatalf("list_vhosts -s = %q", out)
	}
	e.mustRun("rabbitmqctl", "set_policy", "-p", "dev", "--apply-to", "queues", "ttl", "^t", `{"message-ttl":1000}`)
	var policies []map[string]any
	if err := json.Unmarshal([]byte(e.mustRun("rabbitmqctl", "-q", "list_policies", "-p", "dev", "--formatter", "json")), &policies); err != nil || len(policies) != 1 || policies[0]["name"] != "ttl" {
		t.Fatalf("list_policies = %v (%v)", policies, err)
	}
	var defs map[string]any
	if err := json.Unmarshal([]byte(e.mustRun("rabbitmqctl", "export_definitions", "-")), &defs); err != nil {
		t.Fatalf("export_definitions: %v", err)
	}
	if users, _ := defs["users"].([]any); len(users) != 2 {
		t.Fatalf("exported users = %v", defs["users"])
	}

	e.mustRun("rabbitmq-plugins", "enable", "rabbitmq_mqtt")
	data, _ := os.ReadFile(filepath.Join(e.dir, "enabled_plugins"))
	if string(data) != "[rabbitmq_management,rabbitmq_mqtt].\n" {
		t.Fatalf("enabled_plugins = %q", data)
	}
	if out := e.mustRun("rabbitmq-plugins", "list", "-E"); !strings.Contains(out, "[E*] rabbitmq_mqtt") {
		t.Fatalf("plugins list = %s", out)
	}

	e.mustRun("rabbitmqctl", "stop")
	select {
	case <-done:
		done <- nil
	case <-time.After(10 * time.Second):
		t.Fatalf("broker did not stop\n%s", logs.String())
	}
}

func TestShell(t *testing.T) {
	cases := []struct {
		script string
		out    string
		status int
	}{
		{`echo hello world`, "hello world\n", 0},
		{`echo 'single $HOME' "dq \"x\""`, "single $HOME dq \"x\"\n", 0},
		{`X=1; echo "$X" ${X} ${MISSING:-def}`, "1 1 def\n", 0},
		{`false && echo no || echo yes`, "yes\n", 0},
		{`true && echo a; false; echo $?`, "a\n1\n", 0},
		{`exit 3; echo never`, "", 3},
		{`[ "a" = "a" ] && test -n x && echo ok`, "ok\n", 0},
		{`echo \$HOME # comment`, "$HOME\n", 0},
		{`false`, "", 1},
	}
	for _, c := range cases {
		var out bytes.Buffer
		sh := newShell([]string{"sh"})
		sh.stdout, sh.stderr = &out, &out
		status := sh.run(c.script)
		if out.String() != c.out || status != c.status {
			t.Errorf("%s: out=%q status=%d, want %q %d", c.script, out.String(), status, c.out, c.status)
		}
	}
	var errOut bytes.Buffer
	sh := newShell([]string{"sh"})
	sh.stdout, sh.stderr = &errOut, &errOut
	if status := sh.run("echo a | cat"); status != 2 || !strings.Contains(errOut.String(), "pipes are not supported") {
		t.Errorf("pipe: status=%d out=%q", status, errOut.String())
	}
}
