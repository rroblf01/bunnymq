package main

import (
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
)

// applets are the programs this binary provides. The image links each name to
// the binary, which dispatches on the name it was started with (argv[0]),
// like busybox, so a RabbitMQ deployment finds the commands it expects.
var applets map[string]func(args []string)

func init() {
	applets = map[string]func([]string){
		"rabbitmq-server":      func(args []string) { runServeArgs(args) },
		"rabbitmqctl":          runRabbitmqctl,
		"rabbitmq-diagnostics": runDiagnostics,
		"rabbitmq-plugins":     runPlugins,
		"rabbitmq-queues":      runQueuesTool,
		"rabbitmq-upgrade":     runUpgradeTool,
		"docker-entrypoint.sh": runEntrypoint,
		"sh":                   runShell,
		"curl":                 runCurl,
	}
}

// appletFor returns the applet named by argv[0], if any.
func appletFor(argv0 string) (func([]string), bool) {
	fn, ok := applets[filepath.Base(argv0)]
	return fn, ok
}

// The official RabbitMQ image runs the broker as rabbitmq (uid/gid 999), so
// volumes written by it are owned by that user.
const (
	rabbitmqUID  = 999
	rabbitmqGID  = 999
	rabbitmqHome = "/var/lib/rabbitmq"
)

// runEntrypoint mirrors the official image's docker-entrypoint.sh: when
// started as root to run a rabbitmq* command, it hands the data directories
// over to the rabbitmq user and drops privileges before running it. Any
// other command is executed as given.
func runEntrypoint(args []string) {
	if len(args) == 0 {
		args = []string{"rabbitmq-server"}
	}
	switch {
	case strings.HasPrefix(args[0], "-"):
		args = append([]string{"rabbitmq-server"}, args...)
	case args[0] == "serve":
		// Images before the drop-in layout ran `bunnymq serve`.
		args = append([]string{"rabbitmq-server"}, args[1:]...)
	case args[0] == "healthcheck" || args[0] == "version" || args[0] == "user" || args[0] == "definitions":
		args = append([]string{"bunnymq"}, args...)
	}
	if os.Getuid() == 0 && strings.HasPrefix(args[0], "rabbitmq") {
		if args[0] == "rabbitmq-server" {
			for _, dir := range []string{rabbitmqHome, legacyDataDir, os.Getenv("BUNNYMQ_DATA_DIR")} {
				chownTree(dir, rabbitmqUID, rabbitmqGID)
			}
		}
		if err := dropPrivileges(rabbitmqUID, rabbitmqGID); err != nil {
			fmt.Fprintln(os.Stderr, "docker-entrypoint.sh: cannot switch to the rabbitmq user:", err)
			os.Exit(1)
		}
	}
	if fn, ok := appletFor(args[0]); ok {
		os.Args = args
		fn(args[1:])
		return
	}
	path, err := exec.LookPath(args[0])
	if err != nil {
		fmt.Fprintf(os.Stderr, "docker-entrypoint.sh: %s: not found\n", args[0])
		os.Exit(127)
	}
	if err := syscall.Exec(path, args, os.Environ()); err != nil {
		fmt.Fprintf(os.Stderr, "docker-entrypoint.sh: exec %s: %v\n", args[0], err)
		os.Exit(126)
	}
}

// chownTree gives every file under dir not owned by uid to uid:gid, like
// `find dir \! -user rabbitmq -exec chown rabbitmq {} +`.
func chownTree(dir string, uid, gid int) {
	if dir == "" {
		return
	}
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if st, ok := info.Sys().(*syscall.Stat_t); ok && int(st.Uid) != uid {
			_ = os.Lchown(path, uid, gid)
		}
		return nil
	})
}

func dropPrivileges(uid, gid int) error {
	if err := syscall.Setgroups([]int{gid}); err != nil {
		return err
	}
	if err := syscall.Setgid(gid); err != nil {
		return err
	}
	return syscall.Setuid(uid)
}
