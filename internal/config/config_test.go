package config

import (
	"strings"
	"testing"
)

func TestParseSize(t *testing.T) {
	for in, want := range map[string]int64{"": 0, "0": 0, "100": 100, "1kb": 1024, "256mb": 256 << 20, "2gb": 2 << 30, "5M": 5 << 20} {
		if got, err := ParseSize(in); err != nil || got != want {
			t.Errorf("%q -> %d %v", in, got, err)
		}
	}
	for _, bad := range []string{"abc", "-5mb", "12xb"} {
		if _, err := ParseSize(bad); err == nil {
			t.Errorf("%q should fail", bad)
		}
	}
}

func TestProtectedMode(t *testing.T) {
	c := Default()
	if err := c.Validate(); err != nil {
		t.Fatalf("default config (loopback) must be valid: %v", err)
	}
	c.Bind = "0.0.0.0"
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "refusing") {
		t.Fatal("public bind without a password must be refused")
	}
	c.Users = []string{"viewer:pw:ro"}
	if c.Validate() == nil {
		t.Fatal("extra users must not satisfy protected mode")
	}
	c.RequirePass = "x"
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.RequirePass, c.ProtectedMode = "", false
	if err := c.Validate(); err != nil {
		t.Fatal("explicit opt-out must be honoured")
	}
}

func TestEnvFallbackAndFlags(t *testing.T) {
	env := map[string]string{"REDIS_PASSWORD": "fromenv", "REDIS_MASTERAUTH": "m"}
	c, err := Parse([]string{"--port", "7000", "--maxmemory", "64mb", "--user", "a:b:ro", "--user", "c:d:rw", "--appendonly=false", "--history-size", "0", "--max-login-failures", "5"}, func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if c.Port != 7000 || c.MaxMemory != 64<<20 || c.RequirePass != "fromenv" || c.MasterAuth != "m" || len(c.Users) != 2 || c.AppendOnly || c.HistorySize != 0 || c.MaxLoginFailures != 5 {
		t.Fatalf("%+v", c)
	}
	c, _ = Parse([]string{"--requirepass", "flag"}, func(string) string { return "env" })
	if c.RequirePass != "flag" {
		t.Fatal("flag must win over env")
	}
	if c.HistorySize != 256<<20 {
		t.Fatalf("history size: %d", c.HistorySize)
	}
}

func TestValidateRejectsBadValues(t *testing.T) {
	for name, mut := range map[string]func(*Config){
		"fsync":                 func(c *Config) { c.AppendFsync = "sometimes" },
		"tls half":              func(c *Config) { c.TLSCertFile = "x" },
		"replica":               func(c *Config) { c.ReplicaOf = "justhost" },
		"users but no password": func(c *Config) { c.Users = []string{"a:b:ro"} },
		"login limit":           func(c *Config) { c.MaxLoginFailures = -1 },
		"port":                  func(c *Config) { c.Port = 70000 },
		"tls-port without cert": func(c *Config) { c.TLSPort = 6380 },
		"tls-port == port":      func(c *Config) { c.TLSCertFile, c.TLSKeyFile, c.TLSPort = "c", "k", 6379 },
	} {
		c := Default()
		mut(&c)
		if c.Validate() == nil {
			t.Errorf("%s should be rejected", name)
		}
	}
	c := Default()
	c.ReplicaOf = "10.0.0.5 6379"
	if h, p, ok := c.MasterHostPort(); !ok || h != "10.0.0.5" || p != "6379" {
		t.Fatal("replicaof parsing")
	}
}

func TestParseSizeRejectsOverflow(t *testing.T) {
	if n, err := ParseSize("9999999999999gb"); err == nil {
		t.Fatalf("got %d", n)
	}
}
