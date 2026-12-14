// Package amqpclient is a small AMQP 0-9-1 client, enough for the broker to
// talk to other brokers (and to itself) as RabbitMQ's shovel and federation
// plugins do through the Erlang client.
package amqpclient

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// URI is a parsed AMQP URI, as RabbitMQ's amqp_uri reads it.
type URI struct {
	Raw      string
	Scheme   string // amqp or amqps
	Direct   bool   // no host: a connection to the local broker
	Host     string
	Port     int
	User     string
	Password string
	VHost    string

	Heartbeat   int // seconds; -1 when not set
	ConnTimeout time.Duration
	TLS         *tls.Config
}

// ParseURI parses an amqp:// or amqps:// URI. The error text is the reason
// RabbitMQ gives, such as "unexpected_uri_scheme".
func ParseURI(raw string) (URI, error) { return ParseURIIn(raw, "/") }

// ParseURIIn parses a URI whose vhost defaults to defaultVHost when it has
// no path, as amqp_uri:parse/2 does for federation upstreams.
func ParseURIIn(raw, defaultVHost string) (URI, error) {
	u := URI{Raw: raw, Heartbeat: -1}
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok {
		return u, errors.New("unexpected_uri_scheme")
	}
	switch scheme {
	case "amqp", "amqps":
	default:
		return u, errors.New("unexpected_uri_scheme")
	}
	u.Scheme = scheme
	pu, err := url.Parse(raw)
	if err != nil {
		return u, errors.New("malformed_uri")
	}
	_ = rest
	u.Host = pu.Hostname()
	u.Direct = u.Host == ""
	u.Port = 5672
	if scheme == "amqps" {
		u.Port = 5671
	}
	if p := pu.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n <= 0 || n > 65535 {
			return u, errors.New("malformed_uri")
		}
		u.Port = n
	}
	u.User, u.Password = "guest", "guest"
	if pu.User != nil {
		u.User = pu.User.Username()
		if p, ok := pu.User.Password(); ok {
			u.Password = p
		}
	}
	switch path := pu.EscapedPath(); {
	case path == "":
		u.VHost = defaultVHost
	case strings.Count(path, "/") > 1:
		return u, errors.New("malformed_uri")
	default:
		vh, err := url.PathUnescape(strings.TrimPrefix(path, "/"))
		if err != nil {
			return u, errors.New("malformed_uri")
		}
		u.VHost = vh
	}
	q := pu.Query()
	if v := q.Get("heartbeat"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return u, fmt.Errorf("{invalid_param,heartbeat}")
		}
		u.Heartbeat = n
	}
	if v := q.Get("connection_timeout"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return u, fmt.Errorf("{invalid_param,connection_timeout}")
		}
		u.ConnTimeout = time.Duration(n) * time.Millisecond
	}
	if scheme == "amqps" {
		cfg, err := tlsConfig(u.Host, q)
		if err != nil {
			return u, err
		}
		u.TLS = cfg
	}
	return u, nil
}

func tlsConfig(host string, q url.Values) (*tls.Config, error) {
	cfg := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	switch q.Get("verify") {
	case "verify_none":
		cfg.InsecureSkipVerify = true
	case "", "verify_peer":
	default:
		return nil, errors.New("{invalid_param,verify}")
	}
	switch sni := q.Get("server_name_indication"); sni {
	case "":
	case "disable":
		cfg.ServerName = ""
		cfg.InsecureSkipVerify = true
	default:
		cfg.ServerName = sni
	}
	if ca := q.Get("cacertfile"); ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("cannot read cacertfile: %v", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("cacertfile has no certificates")
		}
		cfg.RootCAs = pool
	}
	if cert, key := q.Get("certfile"), q.Get("keyfile"); cert != "" || key != "" {
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, fmt.Errorf("cannot load certfile/keyfile: %v", err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

// Redacted is the URI without its credentials, as RabbitMQ's
// amqp_uri:remove_credentials shows it.
func Redacted(raw string) string {
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok {
		return raw
	}
	end := strings.IndexAny(rest, "/?#")
	if end < 0 {
		end = len(rest)
	}
	if at := strings.LastIndex(rest[:end], "@"); at >= 0 {
		rest = rest[at+1:]
	}
	return scheme + "://" + rest
}

// Addr is the host:port to dial.
func (u URI) Addr() string { return net.JoinHostPort(u.Host, strconv.Itoa(u.Port)) }
