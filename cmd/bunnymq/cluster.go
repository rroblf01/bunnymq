package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/cluster"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/mgmt"
	"github.com/rroblf01/bunnymq/internal/raft"
)

// clustered reports whether the node is a cluster member: peer discovery is
// configured, or the node already has cluster state.
func clustered(cfg *config.Config) bool {
	if cfg.PeerDiscovery != "" {
		return true
	}
	return exists(filepath.Join(cfg.DataDir, "raft"))
}

// erlangCookie returns the cluster's shared secret: RABBITMQ_ERLANG_COOKIE,
// else the .erlang.cookie file of the home directory, created with a random
// cookie, as the Erlang runtime does, when there is none.
func erlangCookie(cfg *config.Config) (string, error) {
	if cfg.ErlangCookie != "" {
		return cfg.ErlangCookie, nil
	}
	home := os.Getenv("HOME")
	if home == "" {
		home = filepath.Dir(cfg.DataDir)
	}
	path := filepath.Join(home, ".erlang.cookie")
	if b, err := os.ReadFile(path); err == nil {
		if c := strings.TrimSpace(string(b)); c != "" {
			return c, nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	const letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	buf := make([]byte, 20)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	for i := range buf {
		buf[i] = letters[int(buf[i])%len(letters)]
	}
	if err := os.WriteFile(path, buf, 0o400); err != nil {
		return "", fmt.Errorf("cannot write %s: %w", path, err)
	}
	return string(buf), nil
}

// discoverPeers returns the nodes peer discovery names.
func discoverPeers(cfg *config.Config, logger *slog.Logger) func() []string {
	return func() []string {
		switch cfg.PeerDiscovery {
		case "classic_config":
			return cfg.ClusterNodes
		case "dns":
			return dnsPeers(cfg.ClusterDNSHost, logger)
		}
		return nil
	}
}

// dnsPeers resolves the dns backend's host name to its addresses and names
// each by its reverse lookup, as rabbit_peer_discovery_dns does with short
// node names.
func dnsPeers(host string, logger *slog.Logger) []string {
	ips, err := net.LookupHost(host)
	if err != nil {
		logger.Warn("peer discovery: cannot resolve", "hostname", host, "error", err)
		return nil
	}
	var nodes []string
	for _, ip := range ips {
		names, err := net.LookupAddr(ip)
		if err != nil || len(names) == 0 {
			continue
		}
		name := strings.TrimSuffix(names[0], ".")
		if i := strings.IndexByte(name, '.'); i > 0 {
			name = name[:i]
		}
		if n := "rabbit@" + name; !slices.Contains(nodes, n) {
			nodes = append(nodes, n)
		}
	}
	return nodes
}

// startCluster links the broker to the other nodes and joins or forms the
// cluster; it returns once the node is a member.
func startCluster(ctx context.Context, cfg *config.Config, b *broker.Broker, logger *slog.Logger, joinOnly bool) (*cluster.Node, *cluster.Transport, error) {
	cookie, err := erlangCookie(cfg)
	if err != nil {
		return nil, nil, err
	}
	tlsConfig, err := buildClusterTLS(cfg)
	if err != nil {
		return nil, nil, err
	}
	tr := cluster.New(cluster.Config{Node: cfg.NodeName, Cookie: cookie, Listen: cfg.DistListen, TLS: tlsConfig, Logger: logger})
	if err := tr.Start(); err != nil {
		return nil, nil, fmt.Errorf("cannot listen for other nodes on %s: %w", cfg.DistListen, err)
	}
	st, err := raft.OpenStorage(filepath.Join(cfg.DataDir, "raft"), true)
	if err != nil {
		tr.Close()
		return nil, nil, err
	}
	node := cluster.NewNode(cluster.NodeConfig{Transport: tr, Storage: st, Metadata: b.StateMachine(),
		Discover: discoverPeers(cfg, logger), JoinOnly: joinOnly, Logger: logger})
	// The broker replicates its metadata and reaches the other nodes'
	// queues from now on, before the log is applied.
	b.SetReplicator(node)
	b.SetPeers(tr)
	logger.Info("joining the cluster", "node", cfg.NodeName, "listen", tr.Addr().String())
	if err := node.Start(ctx); err != nil {
		node.Stop()
		tr.Close()
		st.Close()
		b.SetReplicator(nil)
		b.SetPeers(nil)
		if joinOnly {
			// Leave no state that would make the node a member on restart.
			_ = os.RemoveAll(filepath.Join(cfg.DataDir, "raft"))
		}
		return nil, nil, err
	}
	for _, m := range node.Members() {
		if m != cfg.NodeName {
			tr.Connect(m)
		}
	}
	// The exclusive and transient queues this node held before it stopped
	// died with it.
	b.DropQueuesOf(cfg.NodeName, true)
	logger.Info("cluster member", "members", node.Members(), "leader", node.Leader())
	return node, tr, nil
}

// clusterView is the management API's view of the cluster.
type clusterView struct {
	n *cluster.Node
	t *cluster.Transport
}

func (c clusterView) Self() string      { return c.n.Self() }
func (c clusterView) Members() []string { return c.n.Members() }
func (c clusterView) Running() []string { return c.n.Running() }

func (c clusterView) Call(ctx context.Context, node, method string, req []byte) ([]byte, error) {
	return c.t.Call(ctx, node, method, req)
}

func (c clusterView) HandleCall(method string, fn func(string, []byte) ([]byte, error)) {
	c.t.HandleCall(method, fn)
}

// clusterControl joins and changes the cluster for rabbitmqctl.
type clusterControl struct {
	ctx    context.Context
	cfg    *config.Config
	b      *broker.Broker
	logger *slog.Logger

	mu   sync.Mutex
	node *cluster.Node
	tr   *cluster.Transport
}

// Join makes this standalone node a member of node's cluster, taking the
// cluster's state in place of its own, as join_cluster does.
func (c *clusterControl) Join(node string) (mgmt.ClusterView, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node != nil {
		return nil, errors.New("the node is already clustered")
	}
	cfg := *c.cfg
	cfg.PeerDiscovery, cfg.ClusterNodes = "classic_config", []string{node}
	ctx, cancel := context.WithTimeout(c.ctx, time.Minute)
	defer cancel()
	n, tr, err := startCluster(ctx, &cfg, c.b, c.logger, true)
	if err != nil {
		return nil, fmt.Errorf("cannot join %s: %w", node, err)
	}
	c.node, c.tr = n, tr
	return clusterView{n, tr}, nil
}

// Forget removes a member from the cluster.
func (c *clusterControl) Forget(node string) error {
	c.mu.Lock()
	n := c.node
	c.mu.Unlock()
	if n == nil {
		return errors.New("the node is not clustered")
	}
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	if err := n.Forget(ctx, node); err != nil {
		return err
	}
	c.b.DropQueuesOf(node, true)
	return nil
}

// stop leaves the cluster machinery on shutdown.
func (c *clusterControl) stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node != nil {
		c.node.Stop()
		c.tr.Close()
	}
}

// buildClusterTLS returns the TLS configuration of the links between nodes,
// or nil when cluster_tls is off. The links use mutual TLS: a node accepts
// only peers whose certificate the CA signed, and connects only to a node
// whose certificate the CA signed for its host name.
func buildClusterTLS(cfg *config.Config) (*tls.Config, error) {
	if !cfg.ClusterTLS {
		return nil, nil
	}
	certFile, keyFile := cfg.ClusterTLSCert, cfg.ClusterTLSKey
	if certFile == "" {
		certFile = cfg.TLSCert
	}
	if keyFile == "" {
		keyFile = cfg.TLSKey
	}
	if certFile == "" || keyFile == "" {
		return nil, errors.New("cluster_tls needs cluster_tls_cert and cluster_tls_key (or tls_cert and tls_key)")
	}
	if cfg.ClusterTLSCA == "" {
		return nil, errors.New("cluster_tls needs cluster_tls_ca, the CA that signed the nodes' certificates")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("cluster_tls certificate: %w", err)
	}
	pem, err := os.ReadFile(cfg.ClusterTLSCA)
	if err != nil {
		return nil, fmt.Errorf("cluster_tls_ca: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("no certificates found in " + cfg.ClusterTLSCA)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}, nil
}
