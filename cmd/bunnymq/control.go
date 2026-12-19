package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/rroblf01/bunnymq/internal/config"
)

// The control socket lets the command line tools (rabbitmqctl,
// rabbitmq-diagnostics, ...) manage the running broker, the way RabbitMQ's
// tools talk to the node over Erlang distribution. It lives in the data
// directory and serves the management API as a trusted administrator, so
// access to it is governed by file permissions, like the Erlang cookie.
const controlSocketName = "bunnymq.sock"

// controlSocketPath returns the socket path: BUNNYMQ_CONTROL_SOCKET when set,
// otherwise the socket in the data directory.
func controlSocketPath(dataDir string) string {
	if p := os.Getenv("BUNNYMQ_CONTROL_SOCKET"); p != "" {
		return p
	}
	return filepath.Join(dataDir, controlSocketName)
}

// listenControl creates the control socket, replacing a stale one.
func listenControl(dataDir string) (net.Listener, string, error) {
	path := controlSocketPath(dataDir)
	if conn, err := net.DialTimeout("unix", path, time.Second); err == nil {
		conn.Close()
		return nil, path, fmt.Errorf("another broker is already running on %s", path)
	}
	_ = os.Remove(path)
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, path, err
	}
	if err := os.Chmod(path, 0o660); err != nil {
		ln.Close()
		return nil, path, err
	}
	return ln, path, nil
}

// ctlClient calls the management API over the control socket.
type ctlClient struct {
	http *http.Client
	path string
}

// errNodeDown means no broker answered on the control socket.
var errNodeDown = errors.New("node is not running")

// newCtlClient finds the control socket from the same configuration the
// broker uses (rabbitmq.conf, environment), also trying the data directory of
// earlier BunnyMQ images.
func newCtlClient(cfg *config.Config, timeout time.Duration) *ctlClient {
	path := controlSocketPath(cfg.DataDir)
	if _, err := os.Stat(path); err != nil {
		if legacy := controlSocketPath(legacyDataDir); legacy != path {
			if _, err := os.Stat(legacy); err == nil {
				path = legacy
			}
		}
	}
	return &ctlClient{
		path: path,
		http: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					var d net.Dialer
					return d.DialContext(ctx, "unix", path)
				},
			},
		},
	}
}

// apiError is a non-2xx answer from the management API.
type apiError struct {
	status int
	reason string
	body   []byte
}

func (e *apiError) Error() string { return e.reason }

// call performs an API request. body (if not nil) is sent as JSON and a JSON
// answer is decoded into out (if not nil).
func (c *ctlClient) call(method, path string, body, out any) error {
	var rd io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, "http://localhost"+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return errNodeDown
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	if res.StatusCode/100 != 2 {
		var e struct {
			Error  string `json:"error"`
			Reason string `json:"reason"`
		}
		_ = json.Unmarshal(data, &e)
		if e.Reason == "" {
			e.Reason = res.Status
		}
		return &apiError{status: res.StatusCode, reason: e.Reason, body: data}
	}
	if out != nil && len(data) > 0 {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		return dec.Decode(out)
	}
	return nil
}

// esc escapes a path segment the way the management API expects.
func esc(s string) string { return url.PathEscape(s) }
