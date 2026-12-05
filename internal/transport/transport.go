// Package transport owns the network listeners and protocol detection.
package transport

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
)

// Handler serves one accepted connection.
type Handler func(net.Conn, *bufio.Reader)

// Servers groups the protocol handlers.
type Servers struct {
	AMQP  *amqp.Server
	AMQP1 Handler
	MQTT  Handler
	STOMP Handler
}

// Listen starts a listener and dispatches connections. It returns when ctx is
// cancelled or the listener fails.
func Listen(ctx context.Context, addr string, tlsConfig *tls.Config, log *slog.Logger, handler Handler) error {
	if addr == "" {
		return nil
	}
	var ln net.Listener
	var err error
	if tlsConfig != nil {
		ln, err = tls.Listen("tcp", addr, tlsConfig)
	} else {
		ln, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return err
	}
	log.Info("listening", "addr", addr, "tls", tlsConfig != nil)
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			log.Warn("accept failed", "addr", addr, "error", err)
			continue
		}
		go handler(conn, nil)
	}
}

// ServeAMQP dispatches an accepted connection by inspecting the AMQP protocol
// header. AMQP 1.0 connections are handed to the configured handler.
func ServeAMQP(srv *amqp.Server, one Handler, log *slog.Logger) Handler {
	return func(conn net.Conn, _ *bufio.Reader) {
		_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		br := bufio.NewReaderSize(conn, 32<<10)
		header, err := br.Peek(8)
		if err != nil {
			_ = conn.Close()
			return
		}
		_ = conn.SetReadDeadline(time.Time{})
		switch string(header) {
		case amqp.ProtocolHeader:
			srv.Serve(conn, br)
		case "AMQP\x00\x01\x00\x00", "AMQP\x03\x01\x00\x00":
			if one != nil {
				one(conn, br)
			} else {
				_ = conn.Close()
			}
		default:
			log.Debug("unknown protocol", "remote", conn.RemoteAddr().String(), "header", strings.TrimSpace(string(header)))
			_ = conn.Close()
		}
	}
}

// ServeLine:
func ServePlain(handler Handler) Handler {
	return func(conn net.Conn, _ *bufio.Reader) {
		handler(conn, bufio.NewReaderSize(conn, 16<<10))
	}
}

// CloseAll closes a list of listeners; kept for symmetry with future listeners.
func CloseAll(lns ...net.Listener) {
	var wg sync.WaitGroup
	for _, ln := range lns {
		if ln == nil {
			continue
		}
		wg.Add(1)
		go func(l net.Listener) {
			defer wg.Done()
			_ = l.Close()
		}(ln)
	}
	wg.Wait()
}
