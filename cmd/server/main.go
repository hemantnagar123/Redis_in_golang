// Starts the server and shuts it down cleanly on Ctrl+C or SIGTERM.
package main

import (
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/resp"
	"redis-from-scratch-go/internal/server"
)

func main() {
	cfg, err := config.Parse(os.Args[1:], os.Getenv)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "config error:", err)
		os.Exit(2)
	}
	if cfg.Healthcheck {
		os.Exit(healthcheck(cfg))
	}
	logger := newLogger(cfg)
	srv, err := server.New(cfg, logger)
	if err != nil {
		logger.Error("startup failed", "err", err)
		os.Exit(1)
	}
	if err := srv.Start(); err != nil {
		logger.Error("startup failed", "err", err)
		os.Exit(1)
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	s := <-sig
	logger.Info("shutting down", "signal", s.String())
	if err := srv.Close(); err != nil {
		logger.Error("shutdown error", "err", err)
		os.Exit(1)
	}
}

func newLogger(cfg config.Config) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		lvl = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: lvl}
	if cfg.LogFormat == "json" {
		return slog.New(slog.NewJSONHandler(os.Stderr, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stderr, opts))
}

// Sends PING to the local server. Docker uses this to check that the container is healthy.
func healthcheck(cfg config.Config) int {
	host := cfg.Bind
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	addr := net.JoinHostPort(host, fmt.Sprint(cfg.Port))
	d := net.Dialer{Timeout: 2 * time.Second}
	var conn net.Conn
	var err error
	if cfg.TLSEnabled() && cfg.TLSPort == 0 {
		// The certificate is not checked because this only connects to the local machine.
		conn, err = tls.DialWithDialer(&d, "tcp", addr, &tls.Config{InsecureSkipVerify: true})
	} else {
		conn, err = d.Dial("tcp", addr)
	}
	if err != nil {
		return 1
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	rd := resp.NewReader(conn)
	if cfg.RequirePass != "" {
		if _, err := conn.Write(resp.EncodeCommand("AUTH", cfg.RequirePass)); err != nil {
			return 1
		}
		if v, err := rd.ReadValue(); err != nil || v.Kind != '+' {
			return 1
		}
	}
	if _, err := conn.Write(resp.EncodeCommand("PING")); err != nil {
		return 1
	}
	if v, err := rd.ReadValue(); err != nil || !strings.EqualFold(v.Str, "PONG") {
		return 1
	}
	return 0
}
