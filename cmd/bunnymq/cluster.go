package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/cluster"
	"github.com/rroblf01/bunnymq/internal/config"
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
func startCluster(ctx context.Context, cfg *config.Config, b *broker.Broker, logger *slog.Logger) (*cluster.Node, *cluster.Transport, error) {
	cookie, err := erlangCookie(cfg)
	if err != nil {
		return nil, nil, err
	}
	tr := cluster.New(cluster.Config{Node: cfg.NodeName, Cookie: cookie, Listen: cfg.DistListen, Logger: logger})
	if err := tr.Start(); err != nil {
		return nil, nil, fmt.Errorf("cannot listen for other nodes on %s: %w", cfg.DistListen, err)
	}
	st, err := raft.OpenStorage(filepath.Join(cfg.DataDir, "raft"), true)
	if err != nil {
		tr.Close()
		return nil, nil, err
	}
	node := cluster.NewNode(cluster.NodeConfig{Transport: tr, Storage: st, Metadata: b.StateMachine(),
		Discover: discoverPeers(cfg, logger), Logger: logger})
	// The broker replicates its metadata and reaches the other nodes'
	// queues from now on, before the log is applied.
	b.SetReplicator(node)
	b.SetPeers(tr)
	logger.Info("joining the cluster", "node", cfg.NodeName, "listen", tr.Addr().String())
	if err := node.Start(ctx); err != nil {
		node.Stop()
		tr.Close()
		return nil, nil, err
	}
	for _, m := range node.Members() {
		if m != cfg.NodeName {
			tr.Connect(m)
		}
	}
	// The exclusive and transient queues this node held before it stopped
	// died with it.
	b.DropQueuesOf(cfg.NodeName)
	logger.Info("cluster member", "members", node.Members(), "leader", node.Leader())
	return node, tr, nil
}
