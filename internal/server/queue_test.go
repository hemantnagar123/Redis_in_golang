package server

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/resp"
)

// show writes a reply on one line, for example [[q [[1-1 [f v]]]]].
func show(v resp.Value) string {
	switch {
	case v.Null:
		return "nil"
	case v.Kind == '*':
		out := make([]string, len(v.Arr))
		for i, a := range v.Arr {
			out[i] = show(a)
		}
		return "[" + strings.Join(out, " ") + "]"
	case v.Kind == ':':
		return fmt.Sprint(v.Int)
	}
	return v.Str
}

func (c *tc) want(want string, args ...string) {
	c.t.Helper()
	if got := show(c.do(args...)); got != want {
		c.t.Fatalf("%v:\n got %s\nwant %s", args, got, want)
	}
}

func (c *tc) wantErr(prefix string, args ...string) {
	c.t.Helper()
	if v := c.do(args...); v.Kind != '-' || !strings.HasPrefix(v.Str, prefix) {
		c.t.Fatalf("%v: got %s, want error %s", args, show(v), prefix)
	}
}

func TestQueueBasics(t *testing.T) {
	c := dial(t, startServer(t))
	c.wantErr("ERR The XGROUP subcommand requires the key", "XGROUP", "CREATE", "q", "g", "$")
	c.want("OK", "XGROUP", "CREATE", "q", "g", "$", "MKSTREAM")
	c.wantErr("BUSYGROUP", "XGROUP", "CREATE", "q", "g", "0")
	c.want("nil", "XREADGROUP", "GROUP", "g", "a", "STREAMS", "q", ">")
	for i := 1; i <= 4; i++ {
		c.do("XADD", "q", fmt.Sprintf("%d-1", i), "job", fmt.Sprint(i))
	}
	c.want("[[q [[1-1 [job 1]] [2-1 [job 2]]]]]", "XREADGROUP", "GROUP", "g", "a", "COUNT", "2", "STREAMS", "q", ">")
	c.want("[[q [[3-1 [job 3]]]]]", "XREADGROUP", "GROUP", "g", "b", "COUNT", "1", "STREAMS", "q", ">")
	c.want("[3 1-1 3-1 [[a 2] [b 1]]]", "XPENDING", "q", "g")
	c.want("1", "XACK", "q", "g", "1-1", "9-9")
	c.want("0", "XACK", "q", "g", "1-1")
	c.want("0", "XACK", "q", "nope", "1-1")
	// A worker that starts again asks for its own open jobs.
	c.want("[[q [[2-1 [job 2]]]]]", "XREADGROUP", "GROUP", "g", "a", "STREAMS", "q", "0")
	c.want("[[q []]]", "XREADGROUP", "GROUP", "g", "a", "STREAMS", "q", "2-1")
	if v := c.do("XPENDING", "q", "g", "-", "+", "10", "a"); len(v.Arr) != 1 || v.Arr[0].Arr[3].Int != 2 {
		t.Fatalf("reading an open job again must count as a try: %s", show(v))
	}
	c.want("[]", "XPENDING", "q", "g", "(2-1", "+", "10", "a")
	c.want("[]", "XPENDING", "q", "g", "IDLE", "60000", "-", "+", "10")
	c.want("[[name g consumers 2 pending 2 last-delivered-id 3-1 lag 1]]", "XINFO", "GROUPS", "q")
	c.want("[length 4 last-generated-id 4-1 groups 1 first-entry [1-1 [job 1]] last-entry [4-1 [job 4]]]",
		"XINFO", "STREAM", "q")
	if v := c.do("XINFO", "CONSUMERS", "q", "g"); len(v.Arr) != 2 || v.Arr[0].Arr[1].Str != "a" || v.Arr[0].Arr[3].Int != 1 {
		t.Fatal(show(v))
	}
	// With NOACK the job is done at once.
	c.want("[[q [[4-1 [job 4]]]]]", "XREADGROUP", "GROUP", "g", "a", "NOACK", "STREAMS", "q", ">")
	c.want("[2 2-1 3-1 [[a 1] [b 1]]]", "XPENDING", "q", "g")
	c.want("1", "XGROUP", "DELCONSUMER", "q", "g", "b")
	c.want("OK", "XGROUP", "SETID", "q", "g", "0")
	c.want("[[q [[1-1 [job 1]]]]]", "XREADGROUP", "GROUP", "g", "c", "COUNT", "1", "STREAMS", "q", ">")
	c.want("1", "XGROUP", "DESTROY", "q", "g")
	c.want("0", "XGROUP", "DESTROY", "q", "g")
	c.wantErr("NOGROUP", "XREADGROUP", "GROUP", "g", "a", "STREAMS", "q", ">")
	c.wantErr("NOGROUP", "XPENDING", "q", "g")
	c.wantErr("NOGROUP", "XAUTOCLAIM", "q", "g", "a", "0", "0")
	c.wantErr("ERR no such key", "XINFO", "GROUPS", "missing")
	c.mustOK("SET", "text", "x")
	c.wantErr("WRONGTYPE", "XREADGROUP", "GROUP", "g", "a", "STREAMS", "text", ">")
	c.wantErr("WRONGTYPE", "XACK", "text", "g", "1-1")
	for _, bad := range []string{"XREADGROUP GROUP g a STREAMS q", "XREADGROUP GROUP g a COUNT x STREAMS q >",
		"XREADGROUP NOGROUP g a STREAMS q >", "XREADGROUP GROUP g a BLOCK 0 COUNT 1 q", "XCLAIM q g a 0 bad",
		"XCLAIM q g a 0 1-1 TIME", "XAUTOCLAIM q g a 0 0 COUNT 0", "XPENDING q g - +", "XGROUP CREATE q g",
		"XREAD NOACK STREAMS q 0", "XADD q MAXLEN", "XADD q MAXLEN 5 *", "XADD q MAXLEN -1 * f v", "XTRIM q MAXLEN 1 2"} {
		if v := c.do(strings.Fields(bad)...); v.Kind != '-' {
			t.Fatalf("%s: got %s, want an error", bad, show(v))
		}
	}
}

// The reason why groups exist: the job of a crashed worker is not lost.
func TestJobOfCrashedWorkerGoesToAnother(t *testing.T) {
	s := startServer(t)
	c, w1 := dial(t, s), dial(t, s)
	c.mustOK("XGROUP", "CREATE", "q", "g", "0", "MKSTREAM")
	c.do("XADD", "q", "1-1", "job", "mail")
	c.do("XADD", "q", "2-1", "job", "deleted")
	w1.want("[[q [[1-1 [job mail]] [2-1 [job deleted]]]]]", "XREADGROUP", "GROUP", "g", "w1", "STREAMS", "q", ">")
	w1.conn.Close()
	c.want("nil", "XREADGROUP", "GROUP", "g", "w2", "STREAMS", "q", ">")
	// Too early: w1 could still be working.
	c.want("[0-0 [] []]", "XAUTOCLAIM", "q", "g", "w2", "60000", "0")
	c.want("[]", "XCLAIM", "q", "g", "w2", "60000", "1-1")
	c.want("1", "XDEL", "q", "2-1")
	time.Sleep(30 * time.Millisecond)
	c.want("[0-0 [[1-1 [job mail]]] [2-1]]", "XAUTOCLAIM", "q", "g", "w2", "20", "0")
	// The time starts again, so a third worker does not take it too.
	c.want("[0-0 [] []]", "XAUTOCLAIM", "q", "g", "w3", "60000", "0")
	if v := c.do("XPENDING", "q", "g", "-", "+", "10"); len(v.Arr) != 1 || v.Arr[0].Arr[1].Str != "w2" || v.Arr[0].Arr[3].Int != 2 {
		t.Fatal(show(v))
	}
	c.want("1", "XACK", "q", "g", "1-1")
	c.want("[0 nil nil nil]", "XPENDING", "q", "g")
}

func TestAutoClaimPagesThroughAllJobs(t *testing.T) {
	c := dial(t, startServer(t))
	c.mustOK("XGROUP", "CREATE", "q", "g", "0", "MKSTREAM")
	for i := 1; i <= 25; i++ {
		c.do("XADD", "q", fmt.Sprintf("%d-0", i), "n", "x")
	}
	c.do("XREADGROUP", "GROUP", "g", "old", "STREAMS", "q", ">")
	next, total, calls := "0", 0, 0
	for ; calls == 0 || next != "0-0"; calls++ {
		v := c.do("XAUTOCLAIM", "q", "g", "new", "0", next, "COUNT", "10", "JUSTID")
		next = v.Arr[0].Str
		total += len(v.Arr[1].Arr)
	}
	if total != 25 || calls != 3 {
		t.Fatalf("%d jobs in %d calls", total, calls)
	}
}

// Many workers, some of them crash. Every job must be confirmed exactly once.
func TestQueueWithCrashingWorkersLosesNothing(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	c.mustOK("XGROUP", "CREATE", "q", "g", "0", "MKSTREAM")
	const jobs, workers = 400, 8
	var mu sync.Mutex
	done := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			name := fmt.Sprint("w", w)
			conn := dial(t, s)
			for i := 0; ; i++ {
				mu.Lock()
				n := len(done)
				mu.Unlock()
				if n == jobs {
					return
				}
				var list []resp.Value
				if v := conn.do("XREADGROUP", "GROUP", "g", name, "COUNT", "3", "BLOCK", "20", "STREAMS", "q", ">"); len(v.Arr) > 0 {
					list = v.Arr[0].Arr[1].Arr
				} else {
					list = conn.do("XAUTOCLAIM", "q", "g", name, "50", "0").Arr[1].Arr
				}
				// Crash without confirming.
				if i%7 == w%7 && len(list) > 0 {
					conn.conn.Close()
					conn = dial(t, s)
					continue
				}
				for _, j := range list {
					if conn.do("XACK", "q", "g", j.Arr[0].Str).Int == 1 {
						mu.Lock()
						done[j.Arr[1].Arr[1].Str]++
						mu.Unlock()
					}
				}
			}
		}(w)
	}
	for i := 0; i < jobs; i++ {
		c.do("XADD", "q", "*", "job", fmt.Sprint(i))
	}
	wg.Wait()
	for job, n := range done {
		if n != 1 {
			t.Fatalf("job %s was confirmed %d times", job, n)
		}
	}
	c.want("[0 nil nil nil]", "XPENDING", "q", "g")
}

func TestBlockedWorkerWakesUp(t *testing.T) {
	s := startServer(t)
	c, w := dial(t, s), dial(t, s)
	waiting := func() {
		t.Helper()
		eventually(t, 2*time.Second, "worker waits", func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.numBlocked == 1
		})
	}
	read := []string{"XREADGROUP", "GROUP", "g", "w", "BLOCK", "0", "STREAMS", "q", ">"}
	c.mustOK("XGROUP", "CREATE", "q", "g", "$", "MKSTREAM")
	w.send(read...)
	waiting()
	c.do("XADD", "q", "1-1", "f", "v")
	if got := show(w.read()); got != "[[q [[1-1 [f v]]]]]" {
		t.Fatal(got)
	}
	// If the queue disappears, the worker must not wait forever.
	for _, remove := range [][]string{{"XGROUP", "DESTROY", "q", "g"}, {"DEL", "q"}} {
		w.send(read...)
		waiting()
		c.want("1", remove...)
		if v := w.read(); !strings.HasPrefix(v.Str, "NOGROUP") {
			t.Fatalf("%v: %s", remove, show(v))
		}
		c.mustOK("XGROUP", "CREATE", "q", "g", "$", "MKSTREAM")
	}
	w.want("nil", "XREADGROUP", "GROUP", "g", "w", "BLOCK", "20", "STREAMS", "q", ">")
}

func TestDeleteAndTrimEntries(t *testing.T) {
	c := dial(t, startServer(t))
	for i := 1; i <= 6; i++ {
		c.do("XADD", "q", fmt.Sprintf("%d-0", i), "f", "v")
	}
	c.want("2", "XDEL", "q", "2-0", "5-0", "9-0")
	c.want("[[1-0 [f v]] [3-0 [f v]] [4-0 [f v]] [6-0 [f v]]]", "XRANGE", "q", "-", "+")
	c.want("[[4-0 [f v]]]", "XRANGE", "q", "(3-0", "(6-0")
	c.want("1", "XTRIM", "q", "MAXLEN", "~", "3")
	c.want("1", "XTRIM", "q", "MINID", "4")
	c.want("7-0", "XADD", "q", "MAXLEN", "=", "2", "7-0", "f", "v")
	c.want("[[6-0 [f v]] [7-0 [f v]]]", "XRANGE", "q", "-", "+")
	c.want("nil", "XADD", "none", "NOMKSTREAM", "*", "f", "v")
	c.want("0", "EXISTS", "none")
	c.want("2", "XTRIM", "q", "MAXLEN", "0")
	// The stream still knows its last ID.
	c.wantErr("ERR The ID specified in XADD", "XADD", "q", "7-0", "f", "v")
	c.want("OK", "XSETID", "q", "20-0")
	c.want("20-1", "XADD", "q", "20-*", "f", "v")
	c.wantErr("ERR The ID specified in XSETID", "XSETID", "q", "1-0")
}

func TestQueueRights(t *testing.T) {
	m := startServer(t, func(c *config.Config) { c.Users = []string{"bob:pw:ro"}; c.ProtectedMode = false })
	c := dial(t, m)
	c.mustOK("XGROUP", "CREATE", "q", "g", "0", "MKSTREAM")
	r := startReplica(t, m)
	waitLinked(t, r)
	rc := dial(t, r)
	eventually(t, 2*time.Second, "group on the replica", func() bool { return rc.do("XPENDING", "q", "g").Kind == '*' })
	rc.wantErr("READONLY", "XREADGROUP", "GROUP", "g", "a", "STREAMS", "q", ">")
	c.mustOK("AUTH", "bob", "pw")
	c.wantErr("NOPERM", "XREADGROUP", "GROUP", "g", "a", "STREAMS", "q", ">")
	c.want("[0 nil nil nil]", "XPENDING", "q", "g")
}

// queueState returns everything about the stream, its groups and its memory, but not when a consumer
// was last seen, because that is not saved.
func queueState(s *Server) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, _ := s.st.Inspect("q", 1<<30, 1<<30)
	last, _ := s.st.XLastID("q")
	for i := range d.Groups {
		for j := range d.Groups[i].Consumers {
			d.Groups[i].Consumers[j].Seen = 0
		}
	}
	b, _ := json.Marshal(d)
	pos := ""
	groups, _ := s.st.XGroups("q")
	for _, g := range groups {
		pos += " " + g.Name + "=" + g.Last.String()
	}
	return fmt.Sprintf("last=%s%s %s", last, pos, b)
}

// Runs random queue commands. The disk log, the rewritten log and the replicas must all give exactly
// the same queue as the master.
func TestQueueIsTheSameEverywhere(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			dir := t.TempDir()
			m := startServer(t, aofCfg(dir))
			live := startReplica(t, m)
			waitLinked(t, live)
			c := dial(t, m)
			c.mustOK("XGROUP", "CREATE", "q", "g1", "0", "MKSTREAM")
			n := 0
			id := func() string { return fmt.Sprintf("%d-0", 1+rnd.Intn(n+1)) }
			pick := func(list ...string) string { return list[rnd.Intn(len(list))] }
			group := func() string { return pick("g1", "g1", "g2") }
			worker := func() string { return pick("a", "b", "c") }
			inTx := false
			for i := 0; i < 500; i++ {
				var cmd []string
				switch k := rnd.Intn(100); {
				case k < 30:
					n++
					cmd = []string{"XADD", "q", fmt.Sprintf("%d-0", n), "f", strings.Repeat("x", rnd.Intn(20))}
					if k < 3 {
						cmd = append([]string{"XADD", "q", "MAXLEN", "~", "30"}, cmd[2:]...)
					}
				case k < 50:
					cmd = []string{"XREADGROUP", "GROUP", group(), worker(), "COUNT", fmt.Sprint(1 + rnd.Intn(4)), "STREAMS", "q", pick(">", ">", ">", "0")}
				case k < 53:
					cmd = []string{"XREADGROUP", "GROUP", group(), worker(), "COUNT", "2", "NOACK", "STREAMS", "q", ">"}
				case k < 65:
					cmd = []string{"XACK", "q", group(), id(), id(), id()}
				case k < 73:
					cmd = []string{"XCLAIM", "q", group(), worker(), "0", id(), id()}
					if k < 67 {
						cmd = append(cmd, "FORCE", "IDLE", "500", "RETRYCOUNT", "7")
					}
				case k < 80:
					cmd = []string{"XAUTOCLAIM", "q", group(), worker(), pick("0", "5"), "0", "COUNT", "3"}
				case k < 87:
					cmd = []string{"XDEL", "q", id(), fmt.Sprintf("%d-0", n)}
				case k < 89:
					cmd = []string{"XGROUP", "SETID", "q", group(), pick("$", id())}
				case k < 91:
					cmd = []string{"XGROUP", "DELCONSUMER", "q", group(), worker()}
				case k < 93:
					cmd = []string{"XGROUP", pick("CREATE", "DESTROY"), "q", "g2"}
					if cmd[1] == "CREATE" {
						cmd = append(cmd, pick("$", "0"))
					}
				case k < 95:
					cmd = []string{"XTRIM", "q", "MINID", id()}
				default:
					cmd = []string{"MULTI"}
					if inTx {
						cmd[0] = "EXEC"
					}
					inTx = !inTx
				}
				c.do(cmd...)
			}
			if inTx {
				c.do("EXEC")
			}
			want := queueState(m)
			same := func(name string, s *Server) {
				t.Helper()
				if got := queueState(s); got != want {
					t.Fatalf("%s differs:\n got %s\nwant %s", name, got, want)
				}
			}
			if c.do("WAIT", "1", "5000").Int != 1 {
				t.Fatal("the replica did not catch up")
			}
			same("live replica", live)
			fresh := startReplica(t, m)
			waitLinked(t, fresh)
			same("replica with a full copy", fresh)
			m = restart(t, m, dir)
			same("replayed log", m)
			if v := dial(t, m).do("BGREWRITEAOF"); v.Kind == '-' {
				t.Fatal(v.Str)
			}
			same("after the rewrite", m)
			same("rewritten log", restart(t, m, dir))
		})
	}
}
