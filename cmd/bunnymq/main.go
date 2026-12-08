package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/amqp10"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/mgmt"
	"github.com/rroblf01/bunnymq/internal/mqtt"
	"github.com/rroblf01/bunnymq/internal/stomp"
	"github.com/rroblf01/bunnymq/internal/store"
	"github.com/rroblf01/bunnymq/internal/transport"
	"github.com/rroblf01/bunnymq/internal/websocket"
)

var version = "dev"

func main() {
	if len(os.Args) < 2 {
		runServe("")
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

func runServeArgs(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	cfgPath := fs.String("config", "", "path to configuration file")
	_ = fs.Parse(args)
	runServe(*cfgPath)
}

func runServe(cfgPath string) {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(1)
	}
	logger := newLogger(cfg.LogLevel)
	logger.Info("starting bunnymq", "version", version, "data_dir", cfg.DataDir)

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		logger.Error("cannot create data directory", "error", err)
		os.Exit(1)
	}
	seeds := []auth.SeedUser{{Name: cfg.DefaultUser, Password: cfg.DefaultPass, VHost: cfg.DefaultVHost, Tags: []string{auth.TagAdministrator}}}
	for _, u := range cfg.Users {
		seeds = append(seeds, auth.SeedUser{Name: u.Name, Password: u.Password, VHost: u.VHost})
	}
	au, err := auth.New(cfg.DataDir, seeds, cfg.LoopbackUsers)
	if err != nil {
		logger.Error("cannot initialize auth", "error", err)
		os.Exit(1)
	}
	st, err := store.New(cfg.DataDir)
	if err != nil {
		logger.Error("cannot initialize store", "error", err)
		os.Exit(1)
	}
	b, err := broker.New(broker.Config{
		DefaultVHost: cfg.DefaultVHost,
		SyncWrites:   cfg.SyncWrites,
		NodeName:     cfg.NodeName,
	}, st, au)
	if err != nil {
		logger.Error("cannot initialize broker", "error", err)
		os.Exit(1)
	}
	for _, v := range cfg.VHosts {
		if v != "" {
			_ = b.DeclareVHost(v)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	amqpSrv := &amqp.Server{
		Broker: b,
		Config: amqp.ServerConfig{
			FrameMax: cfg.FrameMax, ChannelMax: cfg.ChannelMax,
			Heartbeat: cfg.Heartbeat, MaxMessageSize: cfg.MaxMessageSize,
			Version: version, NodeName: cfg.NodeName,
		},
	}

	amqp10Srv := &amqp10.Server{Broker: b, VHost: cfg.DefaultVHost, Version: version, Log: logger, MaxFrame: cfg.FrameMax}
	mqttSrv := &mqtt.Server{Broker: b, VHost: cfg.DefaultVHost, Version: version, Log: logger}
	stompSrv := &stomp.Server{Broker: b, VHost: cfg.DefaultVHost, Version: version, Log: logger}

	var wg sync.WaitGroup
	start := func(name, addr string, tlsCfg *tls.Config, h transport.Handler) {
		if addr == "" {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := transport.Listen(ctx, addr, tlsCfg, logger, h); err != nil {
				logger.Error("listener failed", "name", name, "error", err)
			}
		}()
	}
	start("amqp", cfg.AMQPListen, nil, transport.ServeAMQP(amqpSrv, amqp10Srv.Serve, logger))
	start("mqtt", cfg.MQTTListen, nil, transport.ServePlain(mqttSrv.Serve))
	start("stomp", cfg.STOMPListen, nil, transport.ServePlain(stompSrv.Serve))

	var tlsCfg *tls.Config
	if cfg.TLSCert != "" && cfg.TLSKey != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
		if err != nil {
			logger.Error("cannot load TLS certificate", "error", err)
		} else {
			tlsCfg = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
			start("amqp-tls", cfg.AMQPTLSListen, tlsCfg, transport.ServeAMQP(amqpSrv, amqp10Srv.Serve, logger))
			start("mqtt-tls", cfg.MQTTTLSListen, tlsCfg, transport.ServePlain(mqttSrv.Serve))
			start("stomp-tls", cfg.STOMPTLSListen, tlsCfg, transport.ServePlain(stompSrv.Serve))
		}
	}

	startWS := func(name, addr string, protocols []string, serve func(*websocket.Conn)) {
		if addr == "" {
			return
		}
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ws, err := websocket.Upgrade(w, r, protocols)
			if err != nil {
				return
			}
			serve(ws)
		})
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			logger.Error("websocket listener failed", "name", name, "error", err)
			return
		}
		if tlsCfg != nil {
			ln = tls.NewListener(ln, tlsCfg)
		}
		srv := &http.Server{Handler: handler}
		go func() {
			logger.Info("websocket listening", "name", name, "addr", addr)
			if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
				logger.Error("websocket server failed", "name", name, "error", err)
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-ctx.Done()
			_ = srv.Close()
		}()
	}
	startWS("web-stomp", cfg.WebSTOMPListen, []string{"v12.stomp", "v11.stomp", "v10.stomp"}, func(ws *websocket.Conn) {
		stompSrv.Serve(ws, bufio.NewReader(ws))
	})
	startWS("web-mqtt", cfg.WebMQTTListen, []string{"mqtt", "mqttv3.1", "mqttv3.1.1"}, func(ws *websocket.Conn) {
		mqttSrv.Serve(ws, bufio.NewReader(ws))
	})

	m := &mgmt.Server{Broker: b, Config: cfg, Log: logger, Version: version}
	httpSrv := &http.Server{Addr: cfg.MGMTListen, Handler: m.Handler()}
	if cfg.MGMTListen != "" {
		go func() {
			logger.Info("management listening", "addr", cfg.MGMTListen)
			if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				logger.Error("management server failed", "error", err)
			}
		}()
	}

	<-ctx.Done()
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	b.Close()
	wg.Wait()
	logger.Info("stopped")
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	switch strings.ToLower(level) {
	case "debug":
		l = slog.LevelDebug
	case "warn":
		l = slog.LevelWarn
	case "error":
		l = slog.LevelError
	default:
		l = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: l}))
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
	if host, port, err := net.SplitHostPort(*addr); err == nil && (host == "0.0.0.0" || host == "::") {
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
	seeds := []auth.SeedUser{{Name: cfg.DefaultUser, Password: cfg.DefaultPass, VHost: cfg.DefaultVHost, Tags: []string{auth.TagAdministrator}}}
	for _, u := range cfg.Users {
		seeds = append(seeds, auth.SeedUser{Name: u.Name, Password: u.Password, VHost: u.VHost})
	}
	return auth.New(cfg.DataDir, seeds, cfg.LoopbackUsers)
}

func runUser(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: bunnymq user add|delete|passwd|list ...")
		os.Exit(2)
	}
	cfg, err := config.Load("")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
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
	cfg, err := config.Load("")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	au, err := loadAuth(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	st, err := store.New(cfg.DataDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	b, err := broker.New(broker.Config{DefaultVHost: cfg.DefaultVHost, SyncWrites: cfg.SyncWrites, NodeName: cfg.NodeName}, st, au)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer b.Close()
	switch args[0] {
	case "export":
		f, err := os.Create(args[1])
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		enc := json.NewEncoder(f)
		enc.SetIndent("", "  ")
		if err := enc.Encode(b.Snapshot()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		_ = f.Close()
	case "import":
		f, err := os.Open(args[1])
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		var snap broker.Snapshot
		if err := json.NewDecoder(f).Decode(&snap); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		_ = f.Close()
		if err := b.Import(snap); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown definitions command")
		os.Exit(2)
	}
}
