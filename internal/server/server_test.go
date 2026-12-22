package server

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/resp"
)

func TestBasicsAndBinarySafety(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	if v := c.do("PING"); v.Str != "PONG" {
		t.Fatalf("PING: %+v", v)
	}
	c.mustOK("SET", "k", "v")
	if got := c.str("GET", "k"); got != "v" {
		t.Fatalf("GET: %q", got)
	}
	weird := "line1\r\nline2\x00\xff$5\r\n*3"
	c.mustOK("SET", "bin", weird)
	if got := c.str("GET", "bin"); got != weird {
		t.Fatalf("binary value corrupted: %q", got)
	}
	if v := c.do("GET", "missing"); !v.Null {
		t.Fatalf("missing key should be null: %+v", v)
	}
}

func TestPipelining(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	var batch []byte
	for i := 0; i < 2000; i++ {
		batch = resp.AppendCommand(batch, []string{"SET", fmt.Sprint("k", i), fmt.Sprint(i)})
	}
	batch = resp.AppendCommand(batch, []string{"DBSIZE"})
	if _, err := c.conn.Write(batch); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2000; i++ {
		if v := c.read(); v.Str != "OK" {
			t.Fatalf("reply %d: %+v", i, v)
		}
	}
	if v := c.read(); v.Int != 2000 {
		t.Fatalf("DBSIZE: %+v", v)
	}
}

func TestHostileInputDoesNotKillServer(t *testing.T) {
	s := startServer(t)
	hostile := []string{
		"*1\r\n$-5\r\n",
		"*1\r\n$999999999999\r\n",
		"*99999999999\r\n",
		"*2\r\n$3\r\nGET\r\nfoo\r\n",
		"*1\r\n$3\r\nabcXY",
		"*1\r\n+PING\r\n",
	}
	for _, payload := range hostile {
		c := dial(t, s)
		_, _ = c.conn.Write([]byte(payload))
		_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		v, err := c.rd.ReadValue()
		if err == nil && v.Kind != '-' {
			t.Fatalf("payload %q: expected error reply or close, got %+v", payload, v)
		}
	}
	c := dial(t, s)
	for _, cmd := range [][]string{{"XREAD"}, {"XREAD", "BLOCK"}, {"XREAD", "STREAMS", "a"}, {"XREAD", "STREAMS", "a", "bad"}} {
		if v := c.do(cmd...); v.Kind != '-' {
			t.Fatalf("%v should be an error, got %+v", cmd, v)
		}
	}
	if v := c.do("PING"); v.Str != "PONG" {
		t.Fatal("server unhealthy after hostile input")
	}
}

func TestInlineCommands(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	_, _ = c.conn.Write([]byte("PING\r\n"))
	if v := c.read(); v.Str != "PONG" {
		t.Fatalf("inline PING: %+v", v)
	}
}

func TestErrorCodes(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	c.mustOK("SET", "s", "x")
	if v := c.do("LPUSH", "s", "a"); !strings.HasPrefix(v.Str, "WRONGTYPE ") {
		t.Fatalf("want WRONGTYPE prefix, got %q", v.Str)
	}
	if v := c.do("NOSUCH"); !strings.HasPrefix(v.Str, "ERR unknown command") {
		t.Fatalf("got %q", v.Str)
	}
	if v := c.do("GET"); !strings.HasPrefix(v.Str, "ERR wrong number") {
		t.Fatalf("got %q", v.Str)
	}
	if v := c.do("INCR", "s"); !strings.HasPrefix(v.Str, "ERR value is not an integer") {
		t.Fatalf("got %q", v.Str)
	}
}

func TestSetOptionsAndTTL(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	if v := c.do("SET", "k", "1", "NX"); v.Str != "OK" {
		t.Fatal(v)
	}
	if v := c.do("SET", "k", "2", "NX"); !v.Null {
		t.Fatalf("NX on existing key must be nil: %+v", v)
	}
	if v := c.do("SET", "nokey", "2", "XX"); !v.Null {
		t.Fatalf("XX on missing key must be nil: %+v", v)
	}
	if v := c.do("SET", "k", "v", "EX", "0"); v.Kind != '-' {
		t.Fatalf("EX 0 must be rejected: %+v", v)
	}
	c.mustOK("SET", "t", "v")
	c.do("EXPIRE", "t", "60")
	if v := c.do("TTL", "t"); v.Int != 60 {
		t.Fatalf("TTL right after EXPIRE 60 should be 60, got %d", v.Int)
	}
	c.mustOK("SET", "t", "v2", "KEEPTTL")
	if v := c.do("PTTL", "t"); v.Int <= 0 {
		t.Fatalf("KEEPTTL lost the TTL: %d", v.Int)
	}
	if v := c.do("PERSIST", "t"); v.Int != 1 {
		t.Fatal(v)
	}
	if v := c.do("TTL", "t"); v.Int != -1 {
		t.Fatalf("TTL after PERSIST: %d", v.Int)
	}
}

func TestExpiryAppliesToEveryType(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	c.do("RPUSH", "l", "a", "b")
	c.do("ZADD", "z", "1", "m")
	c.do("XADD", "x", "1-1", "f", "v")
	c.mustOK("SET", "cnt", "5")
	for _, k := range []string{"l", "z", "x", "cnt"} {
		c.do("PEXPIRE", k, "60")
	}
	time.Sleep(120 * time.Millisecond)
	if got := c.strs("LRANGE", "l", "0", "-1"); len(got) != 0 {
		t.Fatalf("LRANGE on expired list returned %v", got)
	}
	if v := c.do("TYPE", "l"); v.Str != "none" {
		t.Fatalf("TYPE of expired key: %q", v.Str)
	}
	if v := c.do("ZCARD", "z"); v.Int != 0 {
		t.Fatal("expired zset visible")
	}
	if v := c.do("XLEN", "x"); v.Int != 0 {
		t.Fatal("expired stream visible")
	}
	if v := c.do("INCR", "cnt"); v.Int != 1 {
		t.Fatalf("INCR on an expired counter must start from 0, got %d", v.Int)
	}
}

func TestActiveExpirySweepsUnreadKeys(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	for i := 0; i < 200; i++ {
		c.do("SET", fmt.Sprint("k", i), "v", "PX", "50")
	}
	eventually(t, 3*time.Second, "sweeper to remove expired keys", func() bool { return c.do("DBSIZE").Int == 0 })
}

func TestListsAndEmptyKeyCleanup(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	c.do("RPUSH", "l", "a", "b", "c")
	c.do("LPUSH", "l", "x", "y")
	if got := strings.Join(c.strs("LRANGE", "l", "0", "-1"), ","); got != "y,x,a,b,c" {
		t.Fatalf("LPUSH order: %s", got)
	}
	if got := strings.Join(c.strs("LPOP", "l", "2"), ","); got != "y,x" {
		t.Fatalf("LPOP count: %s", got)
	}
	if v := c.do("RPOP", "l"); v.Str != "c" {
		t.Fatal(v)
	}
	c.do("LPOP", "l", "5")
	if v := c.do("TYPE", "l"); v.Str != "none" {
		t.Fatalf("emptied list must delete its key, TYPE=%q", v.Str)
	}
	if v := c.do("DBSIZE"); v.Int != 0 {
		t.Fatalf("DBSIZE=%d", v.Int)
	}
}

func TestBlockingPopWakesAndTimesOut(t *testing.T) {
	s := startServer(t)
	a, b := dial(t, s), dial(t, s)

	a.send("BLPOP", "q", "0")
	time.Sleep(150 * time.Millisecond)
	b.do("RPUSH", "q", "job")
	v := a.read()
	if v.Kind != '*' || len(v.Arr) != 2 || v.Arr[0].Str != "q" || v.Arr[1].Str != "job" {
		t.Fatalf("blocked BLPOP got %+v", v)
	}

	start := time.Now()
	if v := a.do("BLPOP", "q", "0.2"); !v.Null {
		t.Fatalf("expected nil on timeout, got %+v", v)
	}
	if d := time.Since(start); d < 150*time.Millisecond || d > 2*time.Second {
		t.Fatalf("timeout took %v", d)
	}
}

// Pushes and blocking pops run at the same time. Every item must arrive exactly once.
func TestBlockingPopNeverLosesWakeups(t *testing.T) {
	s := startServer(t)
	consumer, producer := dial(t, s), dial(t, s)
	const n = 3000
	pushed := make(chan time.Time)
	type rec struct {
		val string
		lat time.Duration
	}
	got := make(chan rec)
	go func() {
		for i := 0; i < n; i++ {
			consumer.send("BLPOP", "q", "2")
			v := consumer.read()
			t0 := <-pushed
			if v.Kind != '*' {
				got <- rec{"nil", time.Since(t0)}
				return
			}
			got <- rec{v.Arr[1].Str, time.Since(t0)}
		}
	}()
	var worst time.Duration
	for i := 0; i < n; i++ {
		t0 := time.Now()
		producer.send("RPUSH", "q", fmt.Sprint(i))
		producer.read()
		pushed <- t0
		r := <-got
		if r.val != fmt.Sprint(i) {
			t.Fatalf("item %d = %q (lost, reordered or duplicated)", i, r.val)
		}
		worst = max(worst, r.lat)
	}
	if worst > 750*time.Millisecond {
		t.Fatalf("a consumer slept %v with data available: lost wakeup", worst)
	}
}

func TestBlockedClientDisconnectLosesNothing(t *testing.T) {
	s := startServer(t)
	a, b := dial(t, s), dial(t, s)
	a.send("BLPOP", "q", "0")
	time.Sleep(100 * time.Millisecond)
	a.conn.Close()
	eventually(t, 3*time.Second, "server to notice the disconnect", func() bool {
		return infoField(b.str("INFO", "clients"), "blocked_clients") == "0"
	})
	b.do("RPUSH", "q", "precious")
	if v := b.do("LLEN", "q"); v.Int != 1 {
		t.Fatalf("element was consumed by a dead client: LLEN=%d", v.Int)
	}
}

func TestPipelinedRepliesFlushBeforeBlocking(t *testing.T) {
	s := startServer(t)
	a, b := dial(t, s), dial(t, s)
	var batch []byte
	batch = resp.AppendCommand(batch, []string{"SET", "k", "v"})
	batch = resp.AppendCommand(batch, []string{"BLPOP", "q", "0"})
	_, _ = a.conn.Write(batch)
	if v := a.read(); v.Str != "OK" {
		t.Fatalf("got %+v", v)
	}
	b.do("RPUSH", "q", "x")
	if v := a.read(); len(v.Arr) != 2 {
		t.Fatalf("got %+v", v)
	}
}

func TestStreams(t *testing.T) {
	s := startServer(t)
	a, b := dial(t, s), dial(t, s)
	a.do("XADD", "s", "1-1", "z", "1", "a", "2", "m", "3")
	got := a.do("XRANGE", "s", "-", "+")
	fields := got.Arr[0].Arr[1].Arr
	if fields[0].Str != "z" || fields[2].Str != "a" || fields[4].Str != "m" {
		t.Fatalf("field order lost: %+v", fields)
	}
	if v := a.do("XADD", "s", "1-1", "f", "v"); v.Kind != '-' {
		t.Fatal("non-increasing ID must fail")
	}
	id1 := a.str("XADD", "s", "*", "f", "v")
	id2 := a.str("XADD", "s", "*", "f", "v")
	if id1 == id2 {
		t.Fatal("auto IDs must be unique")
	}
	if v := a.do("XREAD", "STREAMS", "s", "$"); !v.Null {
		t.Fatalf("XREAD $ must not return history: %+v", v)
	}
	a.send("XREAD", "BLOCK", "0", "STREAMS", "s", "$")
	time.Sleep(100 * time.Millisecond)
	b.do("XADD", "s", "*", "k", "new")
	v := a.read()
	if v.Kind != '*' || v.Arr[0].Arr[0].Str != "s" || v.Arr[0].Arr[1].Arr[0].Arr[1].Arr[1].Str != "new" {
		t.Fatalf("blocked XREAD got %+v", v)
	}
	if v := a.do("XREAD", "BLOCK", "100", "STREAMS", "s", "$"); !v.Null {
		t.Fatalf("expected nil after block timeout: %+v", v)
	}
}

func TestSortedSetsAndGeo(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	c.do("ZADD", "z", "2", "b", "1", "a", "2", "aa", "3", "c")
	if got := strings.Join(c.strs("ZRANGE", "z", "0", "-1"), ","); got != "a,aa,b,c" {
		t.Fatalf("order by (score,member): %s", got)
	}
	c.do("ZADD", "z", "10", "a")
	if got := strings.Join(c.strs("ZRANGE", "z", "0", "-1"), ","); got != "aa,b,c,a" {
		t.Fatalf("after update: %s", got)
	}
	if v := c.do("ZRANK", "z", "c"); v.Int != 2 {
		t.Fatalf("ZRANK: %d", v.Int)
	}
	if v := c.do("ZREM", "z", "aa", "nope"); v.Int != 1 {
		t.Fatal(v)
	}

	c.do("GEOADD", "Sicily", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania")
	if got := c.str("GEODIST", "Sicily", "Palermo", "Catania"); got != "166274.1516" {
		t.Fatalf("GEODIST = %s, want 166274.1516 (Redis docs)", got)
	}
	if v := c.do("TYPE", "Sicily"); v.Str != "zset" {
		t.Fatalf("a geo key is a zset in Redis, TYPE=%q", v.Str)
	}
	hits := c.do("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC", "WITHDIST")
	if len(hits.Arr) != 2 || hits.Arr[0].Arr[0].Str != "Catania" || hits.Arr[0].Arr[1].Str != "56.4413" {
		t.Fatalf("GEOSEARCH: %+v", hits)
	}
	if v := c.do("GEOADD", "g", "200", "10", "bad"); v.Kind != '-' {
		t.Fatal("out-of-range longitude must fail")
	}
}

func TestTransactions(t *testing.T) {
	s := startServer(t)
	c, other := dial(t, s), dial(t, s)

	c.mustOK("MULTI")
	if v := c.do("SET", "a", "1"); v.Str != "QUEUED" {
		t.Fatal(v)
	}
	c.do("INCR", "a")
	r := c.do("EXEC")
	if len(r.Arr) != 2 || r.Arr[1].Int != 2 {
		t.Fatalf("EXEC: %+v", r)
	}

	c.mustOK("MULTI")
	c.do("SET", "b", "1")
	if v := c.do("NOSUCHCMD"); v.Kind != '-' {
		t.Fatal(v)
	}
	if v := c.do("EXEC"); !strings.HasPrefix(v.Str, "EXECABORT") {
		t.Fatalf("want EXECABORT, got %+v", v)
	}
	if v := c.do("GET", "b"); !v.Null {
		t.Fatal("aborted transaction must not apply anything")
	}

	c.mustOK("WATCH", "a")
	other.do("SET", "a", "changed")
	c.mustOK("MULTI")
	c.do("SET", "a", "mine")
	if v := c.do("EXEC"); !v.Null {
		t.Fatalf("EXEC after a WATCHed key changed must be nil, got %+v", v)
	}
	if got := c.str("GET", "a"); got != "changed" {
		t.Fatalf("a=%q", got)
	}
	c.mustOK("WATCH", "a")
	c.mustOK("MULTI")
	c.do("SET", "a", "mine")
	if v := c.do("EXEC"); v.Kind != '*' {
		t.Fatalf("EXEC without interference: %+v", v)
	}
}

func TestExecIsAtomic(t *testing.T) {
	s := startServer(t)
	var wg sync.WaitGroup
	errs := make(chan string, 16)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := dial(t, s)
			for i := 0; i < 300; i++ {
				c.send("MULTI")
				c.read()
				c.send("INCR", "a")
				c.read()
				c.send("INCR", "b")
				c.read()
				c.send("EXEC")
				c.read()
			}
		}()
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := dial(t, s)
			for i := 0; i < 300; i++ {
				c.do("MULTI")
				c.do("GET", "a")
				c.do("GET", "b")
				v := c.do("EXEC")
				if len(v.Arr) == 2 && v.Arr[0].Str != v.Arr[1].Str {
					select {
					case errs <- fmt.Sprintf("torn read inside EXEC: a=%s b=%s", v.Arr[0].Str, v.Arr[1].Str):
					default:
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	c := dial(t, s)
	if c.str("GET", "a") != "1200" || c.str("GET", "b") != "1200" {
		t.Fatal("lost updates")
	}
}

func TestPubSub(t *testing.T) {
	s := startServer(t)
	sub, pub := dial(t, s), dial(t, s)
	if v := sub.do("SUBSCRIBE", "news"); v.Arr[0].Str != "subscribe" || v.Arr[2].Int != 1 {
		t.Fatalf("%+v", v)
	}
	if v := sub.do("GET", "x"); v.Kind != '-' {
		t.Fatal("commands other than (UN)SUBSCRIBE/PING are rejected while subscribed")
	}
	if v := pub.do("PUBLISH", "news", "hello"); v.Int != 1 {
		t.Fatalf("PUBLISH reached %d subscribers", v.Int)
	}
	if m := sub.read(); m.Arr[0].Str != "message" || m.Arr[2].Str != "hello" {
		t.Fatalf("%+v", m)
	}
}

// The subscriber never reads its messages.
func TestSlowSubscriberCannotStallPublisher(t *testing.T) {
	s := startServer(t)
	slow, pub, other := dial(t, s), dial(t, s), dial(t, s)
	slow.do("SUBSCRIBE", "ch")
	big := strings.Repeat("x", 8<<10)
	start := time.Now()
	for i := 0; i < 5000; i++ {
		pub.do("PUBLISH", "ch", big)
	}
	if d := time.Since(start); d > 20*time.Second {
		t.Fatalf("publisher was throttled by a stalled subscriber: %v", d)
	}
	if v := other.do("PING"); v.Str != "PONG" {
		t.Fatal("server unhealthy")
	}
}

func TestPanicIsIsolated(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	if v := c.do("PANIC__TEST"); !strings.HasPrefix(v.Str, "ERR internal error") {
		t.Fatalf("got %+v", v)
	}
	if v := c.do("PING"); v.Str != "PONG" {
		t.Fatal("server wedged after panic")
	}
	if s.stats.panics.Load() != 1 {
		t.Fatal("panic not counted")
	}
}

func TestMaxClients(t *testing.T) {
	s := startServer(t, func(c *config.Config) { c.MaxClients = 2 })
	a, b := dial(t, s), dial(t, s)
	a.do("PING")
	b.do("PING")
	c := dialAddr(t, s.Addr())
	v := c.read()
	if v.Kind != '-' || !strings.Contains(v.Str, "max number of clients") {
		t.Fatalf("third client should be rejected, got %+v", v)
	}
}

func TestInfoAndMetrics(t *testing.T) {
	s := startServer(t, func(c *config.Config) { c.MetricsAddr = "127.0.0.1:0" })
	c := dial(t, s)
	c.do("SET", "k", "v")
	info := c.str("INFO")
	for _, want := range []string{"role:master", "connected_clients:", "used_memory:", "db0:keys=1"} {
		if !strings.Contains(info, want) {
			t.Fatalf("INFO missing %q:\n%s", want, info)
		}
	}
	resp, err := http.Get("http://" + s.MetricsAddr() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "redisgo_commands_total") || !strings.Contains(string(body), "redisgo_keys 1") {
		t.Fatalf("metrics body:\n%s", body)
	}
}
