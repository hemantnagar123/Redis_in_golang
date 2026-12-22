package server

import (
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/resp"
)

// INCR or RPUSH after EXPIRE used to create the key again without an expiry.
func TestExpiredKeyDoesNotComeBackAfterDowntime(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	c.mustOK("SET", "n", "5", "PX", "300")
	c.do("INCR", "n")
	c.do("RPUSH", "l", "a")
	c.do("PEXPIRE", "l", "300")
	c.do("RPUSH", "l", "b")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	s = startServer(t, aofCfg(dir))
	c = dial(t, s)
	if n := c.do("EXISTS", "n", "l").Int; n != 0 {
		t.Fatalf("%d expired keys came back, n=%q ttl=%d", n, c.str("GET", "n"), c.do("PTTL", "n").Int)
	}
}

// An open MULTI left in the file used to swallow every later write.
func TestWritesAfterCutTransactionSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	dial(t, s).mustOK("SET", "base", "1")
	s.Close()
	f, _ := os.OpenFile(aofPath(dir), os.O_APPEND|os.O_WRONLY, 0o640)
	f.WriteString("*1\r\n$5\r\nMULTI\r\n*3\r\n$3\r\nSET\r\n$1\r\nz\r\n$1\r\n9\r\n")
	f.Close()
	s = startServer(t, aofCfg(dir))
	dial(t, s).mustOK("SET", "later", "2")
	s = restart(t, s, dir)
	c := dial(t, s)
	if got := c.str("GET", "later"); got != "2" {
		t.Fatalf("write made after recovery was lost: %q", got)
	}
	if !c.do("GET", "z").Null {
		t.Fatal("cut transaction was applied")
	}
}

// The delay after a wrong password used to run with the server lock held.
func TestFailedAuthDoesNotBlockOtherClients(t *testing.T) {
	s := startServer(t, func(c *config.Config) { c.RequirePass = "pw" })
	good := dial(t, s)
	good.mustOK("AUTH", "pw")
	stop := make(chan struct{})
	defer close(stop)
	for i := 0; i < 5; i++ {
		conn, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		go func() {
			rd := resp.NewReader(conn)
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := conn.Write(resp.EncodeCommand("AUTH", "bad")); err != nil {
					return
				}
				if _, err := rd.ReadValue(); err != nil {
					return
				}
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	for i := 0; i < 20; i++ {
		good.do("PING")
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("20 PINGs took %v while other clients failed AUTH", d)
	}
}

// WAIT with no timeout used to run forever after the client left.
func TestWaitStopsWhenClientDisconnects(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	c.send("WAIT", "1", "0")
	time.Sleep(50 * time.Millisecond)
	c.conn.Close()
	eventually(t, 2*time.Second, "closed WAIT client to be removed", func() bool { return s.clientCount() == 0 })
}

func TestBlockedClientsCountsClientsNotKeys(t *testing.T) {
	s := startServer(t)
	c, admin := dial(t, s), dial(t, s)
	c.send("BLPOP", "a", "b", "c", "0")
	eventually(t, 2*time.Second, "client to block", func() bool {
		return infoField(admin.str("INFO", "clients"), "blocked_clients") != "0"
	})
	if got := infoField(admin.str("INFO", "clients"), "blocked_clients"); got != "1" {
		t.Fatalf("blocked_clients = %s, want 1", got)
	}
}

// Closing the file acts as a broken disk.
func TestFailedLogWriteIsNotAcknowledged(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir))
	c := dial(t, s)
	c.mustOK("SET", "a", "1")
	s.aof.Close()
	c.send("SET", "b", "2")
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if v, err := c.rd.ReadValue(); err == nil && v.Kind == '+' {
		t.Fatal("got OK for a write that never reached the log")
	}
	c2 := dial(t, s)
	if got := c2.str("GET", "a"); got != "1" {
		t.Fatalf("reads should still work: %q", got)
	}
	if v := c2.do("SET", "x", "y"); !strings.HasPrefix(v.Str, "MISCONF") {
		t.Fatalf("want MISCONF, got %+v", v)
	}
}

func TestRewritePercentageZeroDisablesAutoRewrite(t *testing.T) {
	dir := t.TempDir()
	s := startServer(t, aofCfg(dir), func(c *config.Config) { c.AOFRewriteMinSize = 1; c.AOFRewritePercent = 0 })
	dial(t, s).mustOK("SET", "a", "1")
	time.Sleep(1200 * time.Millisecond)
	if n := s.stats.aofRewrites.Load(); n != 0 {
		t.Fatalf("log was rewritten %d times with percentage 0", n)
	}
}

// The first connection breaks between MULTI and EXEC. The replica must ask for the whole
// transaction again.
func TestLinkDropInsideTransactionLosesNothing(t *testing.T) {
	multi := string(resp.EncodeCommand("MULTI"))
	setA := string(resp.EncodeCommand("SET", "a", "1"))
	setB := string(resp.EncodeCommand("SET", "b", "2"))
	exec := string(resp.EncodeCommand("EXEC"))
	stream := multi + setA + setB + exec
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for i := 0; i < 2; i++ {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			rd := resp.NewReader(conn)
			var off int
			for {
				args, _, err := rd.ReadCommand()
				if err != nil {
					return
				}
				if args[0] == "PSYNC" {
					fmt.Sscan(args[2], &off)
					break
				}
				conn.Write([]byte("+OK\r\n"))
			}
			if i == 0 {
				conn.Write([]byte("+FULLRESYNC id1 0\r\n$0\r\n" + multi + setA))
				time.Sleep(200 * time.Millisecond)
				conn.Close()
				continue
			}
			conn.Write([]byte("+CONTINUE id1\r\n" + stream[off:]))
			time.Sleep(3 * time.Second)
		}
	}()
	host, port, _ := net.SplitHostPort(ln.Addr().String())
	r := startServer(t, func(c *config.Config) { c.ReplicaOf = host + " " + port })
	c := dial(t, r)
	eventually(t, 4*time.Second, "second half of the transaction", func() bool { return c.str("GET", "b") == "2" })
	if got := c.str("GET", "a"); got != "1" {
		t.Fatalf("first half of the transaction was lost on the replica: a=%q", got)
	}
}

// The replica does not read, so the snapshot stays unsent while 20000 writes arrive.
func TestReplicaSurvivesWriteBurstDuringSnapshot(t *testing.T) {
	m := startServer(t)
	conn, err := net.Dial("tcp", m.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	mc := dial(t, m)
	big := strings.Repeat("x", 8<<20)
	mc.mustOK("SET", "big", big)
	conn.Write(resp.EncodeCommand("PSYNC", "?", "-1"))
	eventually(t, 3*time.Second, "replica registered", func() bool {
		return infoField(mc.str("INFO", "replication"), "connected_slaves") == "1"
	})
	var pipe []byte
	for i := 0; i < 20000; i++ {
		pipe = resp.AppendCommand(pipe, []string{"SET", "k", "v"})
	}
	go mc.conn.Write(pipe)
	for i := 0; i < 20000; i++ {
		mc.read()
	}
	if got := infoField(mc.str("INFO", "replication"), "connected_slaves"); got != "1" {
		t.Fatal("replica was dropped while still receiving its first snapshot")
	}
}

func TestSubscribeReplyComesBeforeMessages(t *testing.T) {
	s := startServer(t)
	stop := make(chan struct{})
	done := make(chan struct{})
	pub := dial(t, s)
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				pub.do("PUBLISH", "ch", "m")
			}
		}
	}()
	defer func() { close(stop); <-done }()
	for i := 0; i < 300; i++ {
		c := dial(t, s)
		if v := c.do("SUBSCRIBE", "ch"); v.Arr[0].Str != "subscribe" {
			t.Fatalf("round %d: first reply was %q", i, v.Arr[0].Str)
		}
		c.conn.Close()
	}
}

func TestBigCommandBeforeLoginIsRejected(t *testing.T) {
	s := startServer(t, func(c *config.Config) { c.RequirePass = "pw" })
	c := dial(t, s)
	c.conn.Write([]byte("*2\r\n$4\r\nAUTH\r\n$500000000\r\n"))
	if v := c.read(); v.Kind != '-' {
		t.Fatalf("want an error, got %+v", v)
	}
	c = dial(t, s)
	c.mustOK("AUTH", "pw")
	c.mustOK("SET", "big", strings.Repeat("x", 1<<20))
}
