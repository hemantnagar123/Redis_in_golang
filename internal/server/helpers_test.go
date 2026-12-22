package server

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/resp"
)

// A command that always panics, used to test that the server survives.
func init() {
	register("PANIC__TEST", 1, 0, func(x *ctx) { panic("boom") })
}

func startServer(t *testing.T, mut ...func(*config.Config)) *Server {
	t.Helper()
	cfg := config.Default()
	cfg.Port = 0
	cfg.Bind = "127.0.0.1"
	cfg.Dir = t.TempDir()
	cfg.AppendOnly = false
	for _, m := range mut {
		m(&cfg)
	}
	return startWith(t, cfg)
}

func startWith(t *testing.T, cfg config.Config) *Server {
	t.Helper()
	s, err := New(cfg, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// Small test client that talks to the server over a real TCP connection.
type tc struct {
	t    *testing.T
	conn net.Conn
	rd   *resp.Reader
}

func dial(t *testing.T, s *Server) *tc { t.Helper(); return dialAddr(t, s.Addr()) }

func dialAddr(t *testing.T, addr string) *tc {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	c := &tc{t: t, conn: conn, rd: resp.NewReader(conn)}
	t.Cleanup(func() { conn.Close() })
	return c
}

func (c *tc) send(args ...string) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.conn.Write(resp.EncodeCommand(args...)); err != nil {
		c.t.Fatalf("write %v: %v", args, err)
	}
}

func (c *tc) read() resp.Value {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(8 * time.Second))
	v, err := c.rd.ReadValue()
	if err != nil {
		c.t.Fatalf("read: %v", err)
	}
	return v
}

func (c *tc) do(args ...string) resp.Value { c.t.Helper(); c.send(args...); return c.read() }

func (c *tc) str(args ...string) string { c.t.Helper(); return c.do(args...).Str }

func (c *tc) mustOK(args ...string) {
	c.t.Helper()
	if v := c.do(args...); v.Kind != '+' || v.Str != "OK" {
		c.t.Fatalf("%v: want +OK, got %+v", args, v)
	}
}

func (c *tc) strs(args ...string) []string {
	c.t.Helper()
	v := c.do(args...)
	if v.Kind != '*' {
		c.t.Fatalf("%v: want array, got %+v", args, v)
	}
	out := make([]string, len(v.Arr))
	for i, e := range v.Arr {
		out[i] = e.Str
	}
	return out
}

// Waits until cond is true or fails after d.
func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func infoField(info, field string) string {
	for _, l := range strings.Split(info, "\r\n") {
		if strings.HasPrefix(l, field+":") {
			return strings.TrimPrefix(l, field+":")
		}
	}
	return ""
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func aofPath(dir string) string { return filepath.Join(dir, "appendonly.aof") }
