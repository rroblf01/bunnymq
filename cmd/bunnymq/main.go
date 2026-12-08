package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/mgmt"
)

var version = "dev"

func main() {
	// Started through one of the image's links (rabbitmqctl, sh, ...).
	if fn, ok := appletFor(os.Args[0]); ok {
		fn(os.Args[1:])
		return
	}
	if len(os.Args) < 2 {
		runServe("")
		return
	}
	// `bunnymq rabbitmqctl status` and friends.
	if fn, ok := applets[os.Args[1]]; ok {
		fn(os.Args[2:])
		return
	}
	switch os.Args[1] {
	case "serve":
		runServeArgs(os.Args[2:])
	case "healthcheck":
		runHealthcheck(os.Args[2:])
	case "version":
		fmt.Println("BunnyMQ", version)
	case "user":
		runUser(os.Args[2:])
	case "definitions":
		runDefinitions(os.Args[2:])
	default:
		if strings.HasPrefix(os.Args[1], "-") {
			runServeArgs(os.Args[1:])
			return
		}
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		os.Exit(2)
	}
}

func runHealthcheck(args []string) {
	fs := flag.NewFlagSet("healthcheck", flag.ExitOnError)
	cfgPath := fs.String("config", "", "path to configuration file")
	addr := fs.String("addr", "", "override AMQP address")
	_ = fs.Parse(args)
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if *addr == "" {
		*addr = cfg.AMQPListen
	}
	if host, port, err := net.SplitHostPort(*addr); err == nil && (host == "" || host == "0.0.0.0" || host == "::") {
		*addr = net.JoinHostPort("127.0.0.1", port)
	}
	conn, err := net.DialTimeout("tcp", *addr, 3*time.Second)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := conn.Write([]byte(amqp.ProtocolHeader)); err != nil {
		os.Exit(1)
	}
	br := bufio.NewReader(conn)
	hdr := make([]byte, 7)
	if _, err := io.ReadFull(br, hdr); err != nil {
		os.Exit(1)
	}
	if hdr[0] != amqp.FrameMethod {
		os.Exit(1)
	}
}

func loadAuth(cfg *config.Config) (*auth.Store, error) {
	return auth.New(cfg.DataDir, seedUsers(cfg), cfg.LoopbackUsers)
}

func runUser(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: bunnymq user add|delete|passwd|list ...")
		os.Exit(2)
	}
	cfg := loadConfig("")
	au, err := loadAuth(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	switch args[0] {
	case "list":
		for _, u := range au.List() {
			fmt.Println(u.Name)
		}
	case "add":
		if len(args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: bunnymq user add <name> <password> [vhost]")
			os.Exit(2)
		}
		vhost := cfg.DefaultVHost
		if len(args) > 3 {
			vhost = args[3]
		}
		perms := []auth.Permission{{VHost: vhost, Configure: ".*", Write: ".*", Read: ".*"}}
		if err := au.Add(args[1], args[2], nil, perms); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "delete":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "usage: bunnymq user delete <name>")
			os.Exit(2)
		}
		if err := au.Delete(args[1]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "passwd":
		if len(args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: bunnymq user passwd <name> <password>")
			os.Exit(2)
		}
		if err := au.SetPassword(args[1], args[2]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown user command")
		os.Exit(2)
	}
}

func runDefinitions(args []string) {
	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: bunnymq definitions export|import <file>")
		os.Exit(2)
	}
	cfg := loadConfig("")
	b, err := openBroker(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer b.Close()
	switch args[0] {
	case "export":
		data, err := json.MarshalIndent(mgmt.ExportDefinitions(b, version, ""), "", "  ")
		if err == nil {
			err = os.WriteFile(args[1], append(data, '\n'), 0o600)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "import":
		warnings, err := mgmt.LoadDefinitionsPath(b, args[1])
		for _, w := range warnings {
			fmt.Fprintln(os.Stderr, "warning:", w)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown definitions command")
		os.Exit(2)
	}
}
