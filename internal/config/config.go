// Package config: Command line flags, environment variables and config checks.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Bind          string
	Port          int
	ProtectedMode bool
	MaxClients    int
	MaxMemory     int64

	Dir               string
	AppendOnly        bool
	AppendFilename    string
	AppendFsync       string
	AOFRewriteMinSize int64
	AOFRewritePercent int
	// How much old log data is kept for rewind, in bytes.
	HistorySize int64

	RequirePass string
	// Each entry is "name:password:rw" or "name:password:ro".
	Users []string
	// Wrong passwords per minute before an address has to wait. 0 means no limit.
	MaxLoginFailures int

	// Address of the master, "host port" or "host:port".
	ReplicaOf       string
	MasterAuth      string
	ReplBacklogSize int64

	TLSCertFile string
	TLSKeyFile  string
	// If set, TLS runs on this extra port and the main port stays plain text.
	TLSPort int

	MetricsAddr string
	UIAddr      string
	LogLevel    string
	LogFormat   string

	Healthcheck bool
}

func Default() Config {
	return Config{
		Bind:              "127.0.0.1",
		Port:              6379,
		ProtectedMode:     true,
		MaxClients:        10000,
		MaxLoginFailures:  10,
		Dir:               ".",
		AppendOnly:        true,
		AppendFilename:    "appendonly.aof",
		AppendFsync:       "everysec",
		AOFRewriteMinSize: 64 << 20,
		AOFRewritePercent: 100,
		HistorySize:       256 << 20,
		ReplBacklogSize:   1 << 20,
		LogLevel:          "info",
		LogFormat:         "text",
	}
}

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

// Reads sizes like "1024", "64kb" or "256mb".
func ParseSize(s string) (int64, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" {
		return 0, nil
	}
	mult := int64(1)
	for suffix, m := range map[string]int64{"kb": 1 << 10, "mb": 1 << 20, "gb": 1 << 30, "k": 1 << 10, "m": 1 << 20, "g": 1 << 30} {
		if strings.HasSuffix(s, suffix) {
			mult, s = m, strings.TrimSuffix(s, suffix)
			break
		}
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/mult {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	return n * mult, nil
}

// Passwords can come from environment variables so they do not show up in the process list.
func Parse(args []string, getenv func(string) string) (Config, error) {
	c := Default()
	fs := flag.NewFlagSet("redis-go", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var users multiFlag
	var maxmem, minRewrite, backlog, history string
	fs.StringVar(&c.Bind, "bind", c.Bind, "address to listen on")
	fs.IntVar(&c.Port, "port", c.Port, "TCP port")
	fs.BoolVar(&c.ProtectedMode, "protected-mode", c.ProtectedMode, "refuse to listen on a non-loopback address without a password")
	fs.IntVar(&c.MaxClients, "maxclients", c.MaxClients, "maximum simultaneous connections")
	fs.StringVar(&maxmem, "maxmemory", "", "memory limit, e.g. 256mb (0 = unlimited); evicts LRU keys")
	fs.StringVar(&c.Dir, "dir", c.Dir, "directory for the AOF")
	fs.BoolVar(&c.AppendOnly, "appendonly", c.AppendOnly, "enable the append-only file")
	fs.StringVar(&c.AppendFilename, "appendfilename", c.AppendFilename, "AOF file name")
	fs.StringVar(&c.AppendFsync, "appendfsync", c.AppendFsync, "always | everysec | no")
	fs.StringVar(&minRewrite, "aof-rewrite-min-size", "", "auto-rewrite the AOF once it is at least this big")
	fs.IntVar(&c.AOFRewritePercent, "aof-rewrite-percentage", c.AOFRewritePercent, "...and has grown by this percent since the last rewrite (0 = never)")
	fs.StringVar(&history, "history-size", "", "how much old log data to keep for rewind (default 256mb, 0 = delete it at every rewrite)")
	fs.StringVar(&c.RequirePass, "requirepass", "", "password for the default user (or env REDIS_PASSWORD)")
	fs.Var(&users, "user", "extra user as name:password:rw|ro (repeatable)")
	fs.IntVar(&c.MaxLoginFailures, "max-login-failures", c.MaxLoginFailures, "wrong passwords per minute before an address has to wait one minute (0 = no limit)")
	fs.StringVar(&c.ReplicaOf, "replicaof", "", `replicate from "host port"`)
	fs.StringVar(&c.MasterAuth, "masterauth", "", "password to authenticate to the master (or env REDIS_MASTERAUTH)")
	fs.StringVar(&backlog, "repl-backlog-size", "", "replication backlog size (default 1mb)")
	fs.StringVar(&c.TLSCertFile, "tls-cert-file", "", "TLS certificate (enables TLS, also for the web page)")
	fs.StringVar(&c.TLSKeyFile, "tls-key-file", "", "TLS private key")
	fs.IntVar(&c.TLSPort, "tls-port", 0, "serve TLS on this port; --port then stays plaintext (keep it private). 0 = TLS on --port")
	fs.StringVar(&c.MetricsAddr, "metrics-addr", "", "serve Prometheus /metrics and /healthz here, e.g. :9121")
	fs.StringVar(&c.UIAddr, "ui-addr", "", "serve the web page here, e.g. 127.0.0.1:8080")
	fs.StringVar(&c.LogLevel, "log-level", c.LogLevel, "debug | info | warn | error")
	fs.StringVar(&c.LogFormat, "log-format", c.LogFormat, "text | json")
	fs.BoolVar(&c.Healthcheck, "healthcheck", false, "PING the local server and exit 0/1 (for container HEALTHCHECK)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(os.Stdout)
			fs.PrintDefaults()
		}
		return c, err
	}
	c.Users = users
	var err error
	if c.MaxMemory, err = ParseSize(maxmem); err != nil {
		return c, fmt.Errorf("--maxmemory: %w", err)
	}
	if minRewrite != "" {
		if c.AOFRewriteMinSize, err = ParseSize(minRewrite); err != nil {
			return c, fmt.Errorf("--aof-rewrite-min-size: %w", err)
		}
	}
	if history != "" {
		if c.HistorySize, err = ParseSize(history); err != nil {
			return c, fmt.Errorf("--history-size: %w", err)
		}
	}
	if backlog != "" {
		if c.ReplBacklogSize, err = ParseSize(backlog); err != nil {
			return c, fmt.Errorf("--repl-backlog-size: %w", err)
		}
	}
	if c.RequirePass == "" && getenv != nil {
		c.RequirePass = getenv("REDIS_PASSWORD")
	}
	if c.MasterAuth == "" && getenv != nil {
		c.MasterAuth = getenv("REDIS_MASTERAUTH")
	}
	return c, nil
}

func (c Config) Addr() string { return net.JoinHostPort(c.Bind, strconv.Itoa(c.Port)) }

func (c Config) MasterHostPort() (host, port string, ok bool) {
	if c.ReplicaOf == "" {
		return "", "", false
	}
	if f := strings.Fields(c.ReplicaOf); len(f) == 2 {
		return f[0], f[1], true
	}
	if h, p, err := net.SplitHostPort(c.ReplicaOf); err == nil {
		return h, p, true
	}
	return "", "", false
}

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (c Config) TLSEnabled() bool { return c.TLSCertFile != "" }

// Returns an error for settings that are wrong or unsafe.
func (c Config) Validate() error {
	if c.Port < 0 || c.Port > 65535 {
		return fmt.Errorf("invalid --port %d", c.Port)
	}
	switch c.AppendFsync {
	case "always", "everysec", "no":
	default:
		return fmt.Errorf("--appendfsync must be always, everysec or no")
	}
	if (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		return fmt.Errorf("--tls-cert-file and --tls-key-file must be set together")
	}
	if c.ReplicaOf != "" {
		if _, _, ok := c.MasterHostPort(); !ok {
			return fmt.Errorf(`--replicaof must look like "host port"`)
		}
	}
	if c.TLSPort != 0 && (c.TLSCertFile == "" || c.TLSPort < 0 || c.TLSPort > 65535 || (c.TLSPort == c.Port && c.Port != 0)) {
		return fmt.Errorf("--tls-port needs --tls-cert-file/--tls-key-file and must differ from --port")
	}
	if c.AOFRewritePercent < 0 {
		return fmt.Errorf("--aof-rewrite-percentage must be >= 0")
	}
	if c.MaxClients < 1 {
		return fmt.Errorf("--maxclients must be >= 1")
	}
	if c.MaxLoginFailures < 0 {
		return fmt.Errorf("--max-login-failures must be >= 0")
	}
	// Without its own password the default user can do everything, so the other users protect nothing.
	if c.ProtectedMode && len(c.Users) > 0 && c.RequirePass == "" {
		return fmt.Errorf("--user is set, but the default user has no password, so anybody could still connect without a login: " +
			"set --requirepass (or env REDIS_PASSWORD), or pass --protected-mode=false if you really mean it")
	}
	// Do not listen on a public address without a password.
	if c.ProtectedMode && !isLoopback(c.Bind) && c.RequirePass == "" {
		return fmt.Errorf("refusing to listen on %q without authentication: set --requirepass (or env REDIS_PASSWORD), "+
			"bind to 127.0.0.1, or pass --protected-mode=false if you really mean it", c.Bind)
	}
	if c.UIAddr != "" {
		host, _, err := net.SplitHostPort(c.UIAddr)
		if err != nil {
			return fmt.Errorf("--ui-addr must look like 127.0.0.1:8080")
		}
		if c.ProtectedMode && !isLoopback(host) && c.RequirePass == "" {
			return fmt.Errorf("refusing to serve the web page on %q without a password: set --requirepass or use 127.0.0.1", c.UIAddr)
		}
	}
	return nil
}
