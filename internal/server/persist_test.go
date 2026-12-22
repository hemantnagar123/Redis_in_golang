package server

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"redis-from-scratch-go/internal/config"
)

func aofCfg(dir string) func(*config.Config) {
	return func(c *config.Config) { c.Dir = dir; c.AppendOnly = true; c.AppendFsync = "always" }
}

func restart(t *testing.T, s *Server, dir string, mut ...func(*config.Config)) *Server {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return startServer(t, append([]func(*config.Config){aofCfg(dir)}, mut...)...)
}

func TestAOFSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	c.mustOK("SET", "str", "value")
	c.do("RPUSH", "list", "a", "b", "c")
	c.do("ZADD", "z", "1.5", "m")
	c.do("GEOADD", "geo", "13.361389", "38.115556", "Palermo")
	c.do("XADD", "stream", "1-1", "f", "v")
	posBefore := c.do("GEOPOS", "geo", "Palermo")

	s = restart(t, s, dir)
	c = dial(t, s)
	if got := c.str("GET", "str"); got != "value" {
		t.Fatalf("string lost: %q", got)
	}
	if got := strings.Join(c.strs("LRANGE", "list", "0", "-1"), ","); got != "a,b,c" {
		t.Fatalf("list: %s", got)
	}
	if c.str("ZSCORE", "z", "m") != "1.5" || c.do("XLEN", "stream").Int != 1 {
		t.Fatal("zset/stream lost")
	}
	if posAfter := c.do("GEOPOS", "geo", "Palermo"); posAfter.Arr[0].Arr[0].Str != posBefore.Arr[0].Arr[0].Str {
		t.Fatal("geo position changed across restart")
	}
}

func TestPoppedItemsStayPoppedAfterRestart(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	c.do("RPUSH", "q", "job1", "job2", "job3")
	c.do("BLPOP", "q", "1")
	c.do("LPOP", "q")
	s = restart(t, s, dir)
	c = dial(t, s)
	if got := strings.Join(c.strs("LRANGE", "q", "0", "-1"), ","); got != "job3" {
		t.Fatalf("popped items resurrected: %q", got)
	}
}

// The expiry must keep counting while the server is down.
func TestTTLIsAbsoluteAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	c.do("SET", "short", "v", "PX", "300")
	c.do("SET", "long", "v", "PX", "5000")
	c.do("RPUSH", "l", "x")
	c.do("PEXPIRE", "l", "300")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(450 * time.Millisecond)
	s = startServer(t, aofCfg(dir))
	c = dial(t, s)
	if v := c.do("GET", "short"); !v.Null {
		t.Fatal("key outlived its TTL because the deadline was re-based on restart")
	}
	if v := c.do("EXISTS", "l"); v.Int != 0 {
		t.Fatal("list outlived its TTL")
	}
	if ms := c.do("PTTL", "long").Int; ms <= 0 || ms > 4700 {
		t.Fatalf("long TTL should have kept counting down during downtime, PTTL=%d", ms)
	}
}

func TestStreamIDsAreDeterministicOnReplay(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	id := c.str("XADD", "s", "*", "k", "v")
	s = restart(t, s, dir)
	c = dial(t, s)
	got := c.do("XRANGE", "s", "-", "+")
	if len(got.Arr) != 1 || got.Arr[0].Arr[0].Str != id {
		t.Fatalf("stream ID changed on replay: before=%s after=%+v", id, got)
	}
}

// A transaction must be in the log between MULTI and EXEC.
func TestTransactionsArePersistedAtomically(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	c.mustOK("MULTI")
	c.do("SET", "x", "1")
	c.do("SET", "y", "2")
	c.do("EXEC")
	raw := string(readFile(t, aofPath(dir)))
	if !strings.Contains(raw, "MULTI") || !strings.Contains(raw, "EXEC") {
		t.Fatalf("transaction not wrapped in MULTI/EXEC in the log:\n%q", raw)
	}
	s = restart(t, s, dir)
	c = dial(t, s)
	if c.str("GET", "x") != "1" || c.str("GET", "y") != "2" {
		t.Fatal("transaction lost on restart")
	}
}

func TestIncompleteTransactionAtTailIsDiscarded(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	dial(t, s).mustOK("SET", "base", "1")
	s.Close()
	f, _ := os.OpenFile(aofPath(dir), os.O_APPEND|os.O_WRONLY, 0o640)
	f.WriteString("*1\r\n$5\r\nMULTI\r\n*3\r\n$3\r\nSET\r\n$1\r\nz\r\n$1\r\n9\r\n")
	f.Close()
	s = startServer(t, aofCfg(dir))
	c := dial(t, s)
	if v := c.do("GET", "z"); !v.Null {
		t.Fatal("half-written transaction must not be applied")
	}
	if c.str("GET", "base") != "1" {
		t.Fatal("earlier data lost")
	}
}

func TestTornAOFTailIsTruncated(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	c.mustOK("SET", "a", "1")
	c.mustOK("SET", "b", "2")
	s.Close()
	good := len(readFile(t, aofPath(dir)))
	f, _ := os.OpenFile(aofPath(dir), os.O_APPEND|os.O_WRONLY, 0o640)
	f.WriteString("*3\r\n$3\r\nSET\r\n$1\r\nc\r\n$10\r\nabc")
	f.Close()

	s = startServer(t, aofCfg(dir))
	c = dial(t, s)
	if c.str("GET", "a") != "1" || c.str("GET", "b") != "2" {
		t.Fatal("complete commands before the torn tail must be restored")
	}
	if v := c.do("GET", "c"); !v.Null {
		t.Fatal("torn command must not be applied")
	}
	if n := len(readFile(t, aofPath(dir))); n != good {
		t.Fatalf("AOF should be truncated to %d bytes, is %d", good, n)
	}
	c.mustOK("SET", "d", "4")
	s = restart(t, s, dir)
	if got := dial(t, s).str("GET", "d"); got != "4" {
		t.Fatalf("write after recovery lost: %q", got)
	}
}

func TestAOFRewriteCompactsAndPreservesData(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	for i := 0; i < 500; i++ {
		c.do("SET", "hot", fmt.Sprint(i))
		c.do("RPUSH", "tmp", fmt.Sprint(i))
	}
	c.do("DEL", "tmp")
	c.do("RPUSH", "keep", "1", "2")
	c.do("SET", "ttl", "v", "PX", "60000")
	before := len(readFile(t, aofPath(dir)))
	if v := c.do("BGREWRITEAOF"); v.Kind != '+' {
		t.Fatalf("%+v", v)
	}
	after := len(readFile(t, aofPath(dir)))
	if after >= before/10 {
		t.Fatalf("rewrite did not compact: %d -> %d bytes", before, after)
	}
	c.do("SET", "post", "rewrite")
	s = restart(t, s, dir)
	c = dial(t, s)
	if c.str("GET", "hot") != "499" || c.str("GET", "post") != "rewrite" || c.do("EXISTS", "tmp").Int != 0 {
		t.Fatal("data wrong after rewrite+restart")
	}
	if got := strings.Join(c.strs("LRANGE", "keep", "0", "-1"), ","); got != "1,2" {
		t.Fatal(got)
	}
	if ms := c.do("PTTL", "ttl").Int; ms <= 0 || ms > 60000 {
		t.Fatalf("TTL lost in rewrite: %d", ms)
	}
}

func TestAutoRewriteTriggers(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir), func(c *config.Config) { c.AOFRewriteMinSize = 2000; c.AOFRewritePercent = 50 })
	c := dial(t, s)
	for i := 0; i < 300; i++ {
		c.do("SET", "k", strings.Repeat("v", 50))
	}
	eventually(t, 5*time.Second, "automatic AOF rewrite", func() bool { return s.stats.aofRewrites.Load() > 0 })
}

func TestMemoryAccountingTracksEveryType(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	used := func() int64 {
		var n int64
		fmt.Sscanf(infoField(c.str("INFO", "memory"), "used_memory"), "%d", &n)
		return n
	}
	base := used()
	for i := 0; i < 200; i++ {
		c.do("XADD", "x", fmt.Sprintf("%d-1", i+1), "field", "valuevaluevalue")
		c.do("ZADD", "z", "1", fmt.Sprint("member", i))
		c.do("GEOADD", "g", "10", "10", fmt.Sprint("p", i))
	}
	grown := used() - base
	var sum int64
	for _, k := range []string{"x", "z", "g"} {
		sum += c.do("MEMORY", "USAGE", k).Int
	}
	if grown != sum {
		t.Fatalf("used_memory grew by %d but the three keys account for %d: accounting drifted", grown, sum)
	}
	c.do("DEL", "x", "z", "g")
	if used() != base {
		t.Fatalf("used_memory should return to %d after deleting everything, is %d", base, used())
	}
}

func TestLRUEviction(t *testing.T) {
	s := startServer(t, func(c *config.Config) { c.MaxMemory = 12 << 10 })
	c := dial(t, s)
	val := strings.Repeat("v", 2000)
	for i := 0; i < 5; i++ {
		c.do("SET", fmt.Sprint("k", i), val)
	}
	c.do("GET", "k0")
	for i := 5; i < 9; i++ {
		c.do("SET", fmt.Sprint("k", i), val)
	}
	if c.do("EXISTS", "k0").Int != 1 {
		t.Fatal("recently used key was evicted")
	}
	if c.do("EXISTS", "k1").Int != 0 {
		t.Fatal("least recently used key should have been evicted")
	}
	if c.do("EXISTS", "k8").Int != 1 {
		t.Fatal("the key just written must never be the victim")
	}
	var n int64
	fmt.Sscanf(infoField(c.str("INFO", "memory"), "used_memory"), "%d", &n)
	if n > 12<<10 {
		t.Fatalf("used_memory %d exceeds maxmemory", n)
	}
	if ev := infoField(c.str("INFO", "stats"), "evicted_keys"); ev == "0" || ev == "" {
		t.Fatalf("evicted_keys=%q", ev)
	}
}

func TestOversizedWriteIsNotDropped(t *testing.T) {
	s := startServer(t, func(c *config.Config) { c.MaxMemory = 1 << 10 })
	c := dial(t, s)
	c.mustOK("SET", "big", strings.Repeat("x", 5000))
	if got := c.str("GET", "big"); len(got) != 5000 {
		t.Fatal("acknowledged write was thrown away by eviction")
	}
}

// The restart has no memory limit, so only the logged DEL commands can keep the evicted keys away.
func TestEvictionIsLoggedSoReplayDoesNotResurrect(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir), func(c *config.Config) { c.MaxMemory = 6 << 10 })
	c := dial(t, s)
	val := strings.Repeat("v", 2000)
	for i := 0; i < 6; i++ {
		c.do("SET", fmt.Sprint("k", i), val)
	}
	live := c.do("DBSIZE").Int
	s = restart(t, s, dir)
	if got := dial(t, s).do("DBSIZE").Int; got != live {
		t.Fatalf("keyspace changed across restart: %d -> %d", live, got)
	}
}

// Only useful with the race detector on.
func TestAutoRewriteLoopDoesNotRaceWithManualRewrite(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	c.mustOK("SET", "k", "v")
	if v := c.do("BGREWRITEAOF"); v.Kind != '+' {
		t.Fatalf("%+v", v)
	}
	time.Sleep(1300 * time.Millisecond)
	c.do("BGREWRITEAOF")
	time.Sleep(1300 * time.Millisecond)
	if got := c.str("GET", "k"); got != "v" {
		t.Fatalf("data lost: %q", got)
	}
}
