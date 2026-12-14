package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/amqp10"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/federation"
	"github.com/rroblf01/bunnymq/internal/mgmt"
	"github.com/rroblf01/bunnymq/internal/mqtt"
	"github.com/rroblf01/bunnymq/internal/shovel"
	"github.com/rroblf01/bunnymq/internal/stomp"
	"github.com/rroblf01/bunnymq/internal/store"
	"github.com/rroblf01/bunnymq/internal/stream"
	"github.com/rroblf01/bunnymq/internal/sysinfo"
	"github.com/rroblf01/bunnymq/internal/transport"
	"github.com/rroblf01/bunnymq/internal/websocket"
)

// legacyDataDir is where BunnyMQ v1.0 images kept their data.
const legacyDataDir = "/var/lib/bunnymq"

func runServeArgs(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	cfgPath := fs.String("config", "", "path to a BunnyMQ JSON configuration file")
	_ = fs.Parse(args)
	runServe(*cfgPath)
}

func loadConfig(path string) *config.Config {
	cfg, err := config.Load(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(1)
	}
	if cfg.PasswordHashing != "" {
		auth.HashingModule = cfg.PasswordHashing
	}
	return cfg
}

func seedUsers(cfg *config.Config) []auth.SeedUser {
	var seeds []auth.SeedUser
	// Like RabbitMQ, the default user is not created when boot definitions
	// declare users.
	if cfg.LoadDefinitions == "" || !mgmt.DefinitionsHaveUsers(cfg.LoadDefinitions) {
		seeds = append(seeds, auth.SeedUser{
			Name: cfg.DefaultUser, Password: cfg.DefaultPass, VHost: cfg.DefaultVHost,
			Tags:      cfg.DefaultUserTags,
			Configure: cfg.DefaultPermissions.Configure,
			Write:     cfg.DefaultPermissions.Write,
			Read:      cfg.DefaultPermissions.Read,
		})
	}
	for _, u := range cfg.Users {
		seeds = append(seeds, auth.SeedUser{Name: u.Name, Password: u.Password, VHost: u.VHost})
	}
	return seeds
}

// authChain builds the auth_backends chain; nil means the internal backend
// alone.
func authChain(cfg *config.Config, au *auth.Store) ([]auth.ChainEntry, error) {
	if len(cfg.AuthBackends) == 0 {
		return nil, nil
	}
	var setupErr error
	var httpBackend, oauthBackend, ldapBackend auth.Backend
	backend := func(name string) auth.Backend {
		switch name {
		case "http":
			if httpBackend == nil {
				h := cfg.AuthHTTP
				httpBackend = auth.NewHTTPBackend(h.Method == "post", h.UserPath, h.VHostPath, h.ResourcePath, h.TopicPath,
					time.Duration(h.RequestTimeout)*time.Millisecond, time.Duration(h.ConnectionTimeout)*time.Millisecond)
			}
			return httpBackend
		case "internal":
			return au.Internal()
		case "ldap":
			if ldapBackend == nil {
				b, err := ldapAuthBackend(&cfg.AuthLDAP)
				if err != nil {
					setupErr = fmt.Errorf("auth_ldap: %w", err)
					return nil
				}
				ldapBackend = b
			}
			return ldapBackend
		case "oauth2":
			if oauthBackend == nil {
				b, err := oauth2Backend(&cfg.AuthOAuth2)
				if err != nil {
					setupErr = fmt.Errorf("auth_oauth2: %w", err)
					return nil
				}
				oauthBackend = b
			}
			return oauthBackend
		}
		return nil
	}
	var cache auth.Backend
	resolve := func(name string) auth.Backend {
		if name != "cache" {
			return backend(name)
		}
		if cache == nil {
			cb := cfg.AuthCache
			authn, authz := backend(cb.Backend.Authn), backend(cb.Backend.Authz)
			if authn == nil {
				authn = authz
			}
			if authz == nil {
				authz = authn
			}
			ttl := 15 * time.Second
			if cb.TTL > 0 {
				ttl = time.Duration(cb.TTL) * time.Millisecond
			}
			cache = auth.NewCacheBackend(authn, authz, ttl, cb.CacheRefusals)
		}
		return cache
	}
	var chain []auth.ChainEntry
	for _, b := range cfg.AuthBackends {
		authn, authz := resolve(b.Authn), resolve(b.Authz)
		if authz == nil || (b.Authn != "" && authn == nil) {
			slog.Warn("authentication backend not supported; ignored", "authn", b.Authn, "authz", b.Authz)
			continue
		}
		if authn == nil {
			// An authorization-only entry authenticates with the internal
			// backend, as rabbit_access_control does.
			authn = au.Internal()
		}
		chain = append(chain, auth.ChainEntry{Authn: authn, Authz: []auth.Backend{authz}})
	}
	if setupErr != nil {
		return nil, setupErr
	}
	return chain, nil
}

// ldapAuthBackend builds the LDAP backend from auth_ldap.*.
func ldapAuthBackend(c *config.AuthLDAP) (*auth.LDAPBackend, error) {
	l := auth.NewLDAPBackend()
	l.Servers, l.UseSSL, l.UseStartTLS = c.Servers, c.UseSSL, c.UseStartTLS
	if c.Port > 0 {
		l.Port = c.Port
	}
	l.Timeout = time.Duration(c.Timeout) * time.Millisecond
	if c.IdleTimeout != nil {
		l.IdleTimeout = time.Duration(*c.IdleTimeout) * time.Millisecond
	}
	l.UserBindPattern, l.DNLookupAttribute, l.DNLookupBase, l.GroupLookupBase =
		c.UserBindPattern, c.DNLookupAttribute, c.DNLookupBase, c.GroupLookupBase
	if c.UserDNPattern != "" {
		l.UserDNPattern = c.UserDNPattern
	}
	bind := func(m map[string]string) auth.LDAPBind {
		if m[""] == "anon" {
			return auth.LDAPBind{Anon: true}
		}
		if m["user_dn"] != "" && m["password"] != "" && m[""] == "" {
			return auth.LDAPBind{DN: m["user_dn"], Password: m["password"]}
		}
		return auth.LDAPBind{AsUser: true}
	}
	l.DNLookupBind, l.OtherBind = bind(c.DNLookupBind), bind(c.OtherBind)
	for name, q := range c.Queries {
		if name == "tags" {
			tq, err := auth.ParseLDAPTagQueries(q)
			if err != nil {
				return nil, fmt.Errorf("auth_ldap.queries.tags: %w", err)
			}
			l.TagQueries = tq
			continue
		}
		t, err := auth.ParseLDAPQuery(q)
		if err != nil {
			return nil, fmt.Errorf("auth_ldap.queries.%s: %w", name, err)
		}
		switch name {
		case "vhost_access":
			l.VHostQuery = t
		case "resource_access":
			l.ResourceQuery = t
		case "topic_access":
			l.TopicQuery = t
		}
	}
	if c.UseSSL || c.UseStartTLS {
		tc := &tls.Config{ServerName: c.SSL["sni"]}
		if ca := c.SSL["cacertfile"]; ca != "" {
			pem, err := os.ReadFile(ca)
			if err != nil {
				return nil, fmt.Errorf("auth_ldap.ssl_options.cacertfile: %w", err)
			}
			tc.RootCAs = x509.NewCertPool()
			tc.RootCAs.AppendCertsFromPEM(pem)
		}
		if c.SSL["certfile"] != "" {
			cert, err := tls.LoadX509KeyPair(c.SSL["certfile"], c.SSL["keyfile"])
			if err != nil {
				return nil, fmt.Errorf("auth_ldap.ssl_options: %w", err)
			}
			tc.Certificates = []tls.Certificate{cert}
		}
		tc.InsecureSkipVerify = c.SSL["verify"] == "verify_none"
		l.TLS = tc
	}
	return l, nil
}

// oauth2Backend builds the OAuth 2 backend from auth_oauth2.*.
func oauth2Backend(c *config.AuthOAuth2) (*auth.OAuth2Backend, error) {
	keys := map[string]any{}
	for kid, path := range c.SigningKeys {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("signing key %s: %w", kid, err)
		}
		k, err := auth.ParsePEMKey(data)
		if err != nil {
			return nil, fmt.Errorf("signing key %s: %w", kid, err)
		}
		keys[kid] = k
	}
	o := auth.NewOAuth2Backend(keys)
	o.DefaultKey, o.Algorithms, o.JWKSURI = c.DefaultKey, c.Algorithms, c.JWKSURI
	if c.Issuer != "" && c.JWKSURI == "" {
		u, err := url.Parse(c.Issuer)
		if err != nil {
			return nil, fmt.Errorf("issuer: %w", err)
		}
		p := c.DiscoveryPath
		if p == "" {
			p = "/.well-known/openid-configuration"
		}
		if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
		u.Path = strings.TrimSuffix(u.Path, "/") + p
		if len(c.DiscoveryParams) > 0 {
			q := url.Values{}
			for _, kv := range c.DiscoveryParams {
				q.Add(kv[0], kv[1])
			}
			u.RawQuery = q.Encode()
		}
		o.DiscoveryURL = u.String()
	}
	if c.HTTPSCACertFile != "" || c.HTTPSVerifyNone {
		tc := &tls.Config{InsecureSkipVerify: c.HTTPSVerifyNone}
		if c.HTTPSCACertFile != "" {
			pem, err := os.ReadFile(c.HTTPSCACertFile)
			if err != nil {
				return nil, fmt.Errorf("https.cacertfile: %w", err)
			}
			tc.RootCAs = x509.NewCertPool()
			tc.RootCAs.AppendCertsFromPEM(pem)
		}
		o.Client = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: tc}}
	}
	root := &c.OAuth2ResourceServer
	bval := func(p *bool, def bool) bool {
		if p == nil {
			return def
		}
		return *p
	}
	claims := func(r *config.OAuth2ResourceServer, def []string) []string {
		if cl := r.UsernameClaims(); cl != nil {
			return cl
		}
		return def
	}
	o.Root = auth.ResourceServer{
		ID: root.ID, VerifyAud: bval(root.VerifyAud, true), RequireExp: bval(root.RequireExp, true),
		PreferredUsernameClaims: claims(root, []string{"sub", "client_id"}), ScopeAliases: root.ScopeAliases,
	}
	if root.AdditionalScopesKey != nil {
		o.Root.AdditionalScopesKey = *root.AdditionalScopesKey
	}
	switch {
	case root.ScopePrefix != nil:
		o.Root.ScopePrefix = root.ScopePrefix
	case root.ID != "":
		p := root.ID + "."
		o.Root.ScopePrefix = &p
	}
	for name, r := range c.ResourceServers {
		id := r.ID
		if id == "" {
			id = name
		}
		rs := auth.ResourceServer{
			ID: id, VerifyAud: bval(r.VerifyAud, o.Root.VerifyAud), RequireExp: bval(r.RequireExp, o.Root.RequireExp),
			PreferredUsernameClaims: claims(r, o.Root.PreferredUsernameClaims), ScopeAliases: r.ScopeAliases,
			AdditionalScopesKey: o.Root.AdditionalScopesKey,
		}
		if rs.ScopeAliases == nil {
			rs.ScopeAliases = o.Root.ScopeAliases
		}
		if r.AdditionalScopesKey != nil {
			rs.AdditionalScopesKey = *r.AdditionalScopesKey
		}
		switch {
		case r.ScopePrefix != nil:
			rs.ScopePrefix = r.ScopePrefix
		case root.ScopePrefix != nil:
			rs.ScopePrefix = root.ScopePrefix
		default:
			p := id + "."
			rs.ScopePrefix = &p
		}
		o.Servers[id] = rs
	}
	return o, nil
}

// openBroker opens the data directory, users and broker core.
func openBroker(cfg *config.Config) (*broker.Broker, error) {
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("cannot create data directory: %w", err)
	}
	au, err := auth.New(cfg.DataDir, seedUsers(cfg), cfg.LoopbackUsers)
	if err != nil {
		return nil, fmt.Errorf("cannot initialize users: %w", err)
	}
	chain, err := authChain(cfg, au)
	if err != nil {
		return nil, err
	}
	au.SetChain(chain)
	st, err := store.New(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("cannot initialize store: %w", err)
	}
	// consumer_timeout = 0 times deliveries out at once, as in RabbitMQ.
	timeout := max(time.Duration(cfg.ConsumerTimeout)*time.Millisecond, time.Nanosecond)
	return broker.New(broker.Config{
		DefaultVHost: cfg.DefaultVHost, SyncWrites: cfg.SyncWrites, NodeName: cfg.NodeName,
		ConsumerTimeout: timeout, ConsumerTimeoutClose: cfg.ConsumerTimeoutResponse == "close_channel",
		ConsistentHashExchange: slices.Contains(cfg.EnabledPlugins, config.PluginConsistentHash),
		EventExchange:          slices.Contains(cfg.EnabledPlugins, config.PluginEventExchange),
		Federation:             slices.Contains(cfg.EnabledPlugins, config.PluginFederation) || slices.Contains(cfg.EnabledPlugins, config.PluginFederationManagement),
	}, st, au)
}

// resolveDataDir keeps data written by BunnyMQ v1.0 images in use, and warns
// when a volume holds RabbitMQ's own data, which BunnyMQ cannot read.
func resolveDataDir(cfg *config.Config, logger *slog.Logger) {
	if !exists(filepath.Join(cfg.DataDir, "meta.json")) && cfg.DataDir != legacyDataDir &&
		exists(filepath.Join(legacyDataDir, "meta.json")) {
		logger.Warn("using data written by an earlier BunnyMQ release; move it to the new data directory",
			"data_dir", legacyDataDir, "new_data_dir", cfg.DataDir)
		cfg.DataDir = legacyDataDir
	}
	for _, dir := range []string{filepath.Join(cfg.DataDir, "mnesia"), filepath.Join(filepath.Dir(cfg.DataDir), "mnesia")} {
		if exists(dir) {
			logger.Warn("found a RabbitMQ data directory; BunnyMQ cannot read RabbitMQ's database. "+
				"Export definitions from RabbitMQ (rabbitmqctl export_definitions) and load them with load_definitions",
				"path", dir)
		}
	}
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func buildTLS(cfg *config.Config) (*tls.Config, error) {
	if cfg.TLSCert == "" || cfg.TLSKey == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
	if err != nil {
		return nil, err
	}
	tc := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if cfg.TLSClientCA != "" {
		pem, err := os.ReadFile(cfg.TLSClientCA)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("no certificates found in " + cfg.TLSClientCA)
		}
		tc.ClientCAs = pool
		// ssl_options.verify / fail_if_no_peer_cert, as in RabbitMQ.
		switch {
		case cfg.TLSVerifyPeer && cfg.TLSFailIfNoPeerCert:
			tc.ClientAuth = tls.RequireAndVerifyClientCert
		case cfg.TLSVerifyPeer:
			tc.ClientAuth = tls.VerifyClientCertIfGiven
		}
	}
	return tc, nil
}

func vhostOr(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}

func runServe(cfgPath string) {
	cfg := loadConfig(cfgPath)
	logger := newLogger(cfg.LogLevel)
	// Packages without a logger of their own (the broker core) use the default.
	slog.SetDefault(logger)
	// The memory alarm threshold, as RabbitMQ computes it. When the available
	// memory is unknown and no absolute watermark is set, there is no alarm.
	total := sysinfo.TotalMemory()
	memLimit := cfg.MemoryLimit(total)
	if total == 0 && cfg.MemoryHighWatermarkAbsolute == 0 {
		memLimit = math.MaxUint64
	}
	// Give the garbage collector the same threshold, so the heap is collected
	// harder before it reaches it instead of growing to twice the live data.
	// GOMEMLIMIT still wins when set.
	if os.Getenv("GOMEMLIMIT") == "" && memLimit > 0 && memLimit < math.MaxInt64 {
		debug.SetMemoryLimit(int64(memLimit))
	}
	logger.Info("starting BunnyMQ", "version", version, "node", cfg.NodeName)
	for _, w := range cfg.Warnings {
		logger.Warn("configuration", "warning", w)
	}
	resolveDataDir(cfg, logger)
	logger.Info("data directory", "path", cfg.DataDir)

	b, err := openBroker(cfg)
	if err != nil {
		logger.Error("cannot start", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var view mgmt.ClusterView
	control := &clusterControl{ctx: ctx, cfg: cfg, b: b, logger: logger}
	defer control.stop()
	if clustered(cfg) {
		node, tr, err := startCluster(ctx, cfg, b, logger, false)
		if err != nil {
			logger.Error("cannot join the cluster", "error", err)
			os.Exit(1)
		}
		control.node, control.tr = node, tr
		view = clusterView{node, tr}
	}
	b.StartAlarms(memLimit, cfg.DiskFreeLimitBytes(total), cfg.DataDir)
	if cfg.ClusterName != "" {
		_ = b.SetClusterName(cfg.ClusterName)
	}
	for _, v := range cfg.VHosts {
		if v != "" {
			_ = b.DeclareVHost(v)
		}
	}
	amqpSrv := &amqp.Server{
		Broker: b,
		Config: amqp.ServerConfig{
			FrameMax: cfg.FrameMax, ChannelMax: cfg.ChannelMax,
			Heartbeat: cfg.Heartbeat, MaxMessageSize: cfg.MaxMessageSize,
			Version: version, NodeName: cfg.NodeName, ClusterName: b.ClusterName(),
		},
	}
	// Dynamic shovels are a runtime parameter component: register it before
	// the definitions are loaded, so their shovel parameters are imported.
	var shovels *shovel.Manager
	// rabbitmq_shovel_management depends on rabbitmq_shovel, as in RabbitMQ.
	if slices.Contains(cfg.EnabledPlugins, config.PluginShovel) || slices.Contains(cfg.EnabledPlugins, config.PluginShovelManagement) {
		shovels = &shovel.Manager{Broker: b, AMQP: amqpSrv, Log: logger}
		shovels.Register()
	}
	// rabbitmq_federation_management depends on rabbitmq_federation.
	var fed *federation.Manager
	if slices.Contains(cfg.EnabledPlugins, config.PluginFederation) || slices.Contains(cfg.EnabledPlugins, config.PluginFederationManagement) {
		fed = &federation.Manager{Broker: b, AMQP: amqpSrv, Log: logger}
		fed.Register()
	}
	if cfg.LoadDefinitions != "" {
		warnings, err := mgmt.LoadDefinitionsPath(b, cfg.LoadDefinitions)
		for _, w := range warnings {
			logger.Warn("definitions", "warning", w)
		}
		if err != nil {
			logger.Error("cannot load definitions", "path", cfg.LoadDefinitions, "error", err)
			os.Exit(1)
		}
		logger.Info("definitions loaded", "path", cfg.LoadDefinitions)
	}

	go trimMemory(ctx, 10*time.Second, 32<<20)

	tlsCfg, err := buildTLS(cfg)
	if err != nil {
		logger.Error("cannot load TLS configuration", "error", err)
		os.Exit(1)
	}

	amqp10Srv := &amqp10.Server{
		Broker: b, VHost: cfg.DefaultVHost, Version: version, Log: logger, MaxFrame: cfg.FrameMax,
		PermitV1Addresses: cfg.PermitAMQPAddressV1, Heartbeat: cfg.Heartbeat,
		AnonymousUser: cfg.AnonymousLoginUser, AnonymousPass: cfg.AnonymousLoginPass,
	}
	mqttSrv := &mqtt.Server{Broker: b, VHost: vhostOr(cfg.MQTTVHost, cfg.DefaultVHost), Version: version, Log: logger,
		IgnoreColonsInUsername: cfg.MQTTIgnoreColons, MailboxSoftLimit: cfg.MQTTMailboxSoftLimit,
		MaxInflight: cfg.MQTTPrefetch, MaxSessionExpiry: cfg.MQTTMaxSessionExpiry}
	stompSrv := &stomp.Server{Broker: b, VHost: vhostOr(cfg.STOMPVHost, cfg.DefaultVHost), Version: version, Log: logger}
	streamSrv := &stream.Server{
		Broker: b, Log: logger, RabbitMQVersion: amqp10.RabbitMQVersion,
		AdvertisedHost: cfg.StreamAdvertisedHost, AdvertisedPort: cfg.StreamAdvertisedPort, Port: listenPort(cfg.StreamListen),
		FrameMax: cfg.StreamFrameMax, Heartbeat: cfg.StreamHeartbeat,
		AnonymousUser: cfg.AnonymousLoginUser, AnonymousPass: cfg.AnonymousLoginPass,
	}

	var wg sync.WaitGroup
	var startErr error
	var startMu sync.Mutex
	listen := func(name, addr string, tc *tls.Config, h transport.Handler) {
		if addr == "" {
			return
		}
		ln, err := transport.Bind(addr, tc)
		if err != nil {
			startMu.Lock()
			startErr = fmt.Errorf("%s listener %s: %w", name, addr, err)
			startMu.Unlock()
			return
		}
		logger.Info("started listener", "protocol", name, "addr", addr, "tls", tc != nil)
		wg.Add(1)
		go func() {
			defer wg.Done()
			transport.Serve(ctx, ln, logger, h)
		}()
	}
	listen("amqp", cfg.AMQPListen, nil, transport.ServeAMQP(amqpSrv, amqp10Srv.Serve, logger))
	listen("mqtt", cfg.MQTTListen, nil, transport.ServePlain(mqttSrv.Serve))
	listen("stomp", cfg.STOMPListen, nil, transport.ServePlain(stompSrv.Serve))
	listen("stream", cfg.StreamListen, nil, transport.ServePlain(streamSrv.Serve))
	if tlsCfg != nil {
		listen("amqp/ssl", cfg.AMQPTLSListen, tlsCfg, transport.ServeAMQP(amqpSrv, amqp10Srv.Serve, logger))
		listen("mqtt/ssl", cfg.MQTTTLSListen, tlsCfg, transport.ServePlain(mqttSrv.Serve))
		listen("stomp/ssl", cfg.STOMPTLSListen, tlsCfg, transport.ServePlain(stompSrv.Serve))
		listen("stream/ssl", cfg.StreamTLSListen, tlsCfg, transport.ServePlain(streamSrv.Serve))
	}

	var httpServers []*http.Server
	serveHTTP := func(name, addr string, tc *tls.Config, h http.Handler) {
		if addr == "" {
			return
		}
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			startMu.Lock()
			startErr = fmt.Errorf("%s listener %s: %w", name, addr, err)
			startMu.Unlock()
			return
		}
		if tc != nil {
			ln = tls.NewListener(ln, tc)
		}
		srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
		httpServers = append(httpServers, srv)
		logger.Info("started listener", "protocol", name, "addr", addr, "tls", tc != nil)
		go func() {
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("http server failed", "protocol", name, "error", err)
			}
		}()
	}
	wsHandler := func(protocols []string, serve func(*websocket.Conn)) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ws, err := websocket.Upgrade(w, r, protocols)
			if err != nil {
				return
			}
			serve(ws)
		})
	}
	serveHTTP("http/web-stomp", cfg.WebSTOMPListen, tlsCfg, wsHandler([]string{"v12.stomp", "v11.stomp", "v10.stomp"}, func(ws *websocket.Conn) {
		stompSrv.Serve(ws, bufio.NewReader(ws))
	}))
	serveHTTP("http/web-mqtt", cfg.WebMQTTListen, tlsCfg, wsHandler([]string{"mqtt", "mqttv3.1", "mqttv3.1.1"}, func(ws *websocket.Conn) {
		mqttSrv.Serve(ws, bufio.NewReader(ws))
	}))
	m := &mgmt.Server{Broker: b, Config: cfg, Log: logger, Version: version, Shovels: shovels, Federation: fed, Cluster: view, Control: control}
	m.ServePeers()
	serveHTTP("http", cfg.MGMTListen, nil, m.Handler())
	serveHTTP("http/prometheus", cfg.PrometheusListen, nil, m.PrometheusHandler())

	if startErr == nil {
		ln, path, err := listenControl(cfg.DataDir)
		if err != nil {
			startErr = fmt.Errorf("control socket %s: %w", path, err)
		} else {
			srv := &http.Server{Handler: m.TrustedHandler(), ReadHeaderTimeout: 10 * time.Second}
			httpServers = append(httpServers, srv)
			defer os.Remove(path)
			go func() { _ = srv.Serve(ln) }()
		}
	}
	if startErr != nil {
		logger.Error("cannot start", "error", startErr)
		b.Close()
		os.Exit(1)
	}
	// Start the components of the parameters restored from the data directory.
	b.StartParameters()
	if fed != nil {
		fed.Start()
	}
	// Tools such as Testcontainers wait for this line, as printed by RabbitMQ.
	logger.Info(fmt.Sprintf("Server startup complete; %d plugins started.", len(cfg.EnabledPlugins)),
		"plugins", strings.Join(cfg.EnabledPlugins, ","))

	<-ctx.Done()
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, srv := range httpServers {
		_ = srv.Shutdown(shutdownCtx)
	}
	b.Close()
	wg.Wait()
	b.Store().Close()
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

// listenPort returns the port of a listen address, or 0.
func listenPort(addr string) int {
	_, p, err := net.SplitHostPort(addr)
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(p)
	return n
}
