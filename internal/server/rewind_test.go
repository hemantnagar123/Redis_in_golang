package server

import (
	"context"
	"fmt"
	"math/rand"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/persistence"
	"redis-from-scratch-go/internal/store"
)

// dump writes all data as text, to compare two stores.
func dump(st *store.Store) string {
	var out []string
	st.Snapshot(func(args []string) { out = append(out, args[1]+" "+joinArgs(args)) })
	sort.Strings(out)
	return strings.Join(out, "\n")
}

// Records the data after every command. Later, going back to each moment must give exactly the same
// data, also after rewrites and a restart, on the master and on a replica.
func TestRewindGivesEveryEarlierState(t *testing.T) {
	type moment struct {
		pos  persistence.Pos
		data string
		cmd  string
	}
	for seed := int64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			dir := t.TempDir()
			m := startServer(t, aofCfg(dir))
			c := dial(t, m)
			c.do("SET", "before", "the replica")
			rep := startReplica(t, m, aofCfg(t.TempDir()))
			waitLinked(t, rep)
			record := func(s *Server, tl *persistence.Timeline, cmd string) moment {
				s.mu.Lock()
				defer s.mu.Unlock()
				v, err := tl.Update()
				if err != nil {
					t.Fatal(err)
				}
				// A key whose time is over counts as present until its DEL is in the log.
				s.st.SetClock(func() int64 { return 0 })
				defer s.st.SetClock(func() int64 { return time.Now().UnixMilli() })
				return moment{v.End(), dump(s.st), cmd}
			}
			check := func(s *Server, list []moment) {
				t.Helper()
				rw := newRewind(s)
				v, err := rw.tl.Update()
				if err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 150; i++ {
					x := list[rnd.Intn(len(list))]
					if i < 20 {
						x = list[i*len(list)/20]
					}
					if err := rw.seek(context.Background(), v, x.pos.Seq, x.pos.Off); err != nil {
						t.Fatal(err)
					}
					if got := dump(rw.past.st); got != x.data {
						t.Fatalf("after %s:\n got %s\nwant %s", x.cmd, got, x.data)
					}
				}
			}
			tl, rtl := persistence.NewTimeline(m.aof), persistence.NewTimeline(rep.aof)
			var master, replica []moment
			k := func() string { return fmt.Sprint("k", rnd.Intn(6)) }
			pick := func(list ...string) string { return list[rnd.Intn(len(list))] }
			inTx := false
			for i := 0; i < 400; i++ {
				cmd := strings.Fields(pick("SET "+k()+" x"+fmt.Sprint(i), "SET "+k()+" t PX 5", "INCR n", "DEL "+k()+" "+k(),
					"RPUSH l a b c", "LPUSH l z", "LPOP l 2", "ZADD z "+fmt.Sprint(i%7)+" m"+fmt.Sprint(i%5), "ZREM z m1",
					"XADD s MAXLEN 9 * f "+fmt.Sprint(i), "XGROUP CREATE s g 0", "XREADGROUP GROUP g w COUNT 2 STREAMS s >",
					"XAUTOCLAIM s g v 0 0 COUNT 2", "XTRIM s MAXLEN 3", "EXPIRE n 100", "PERSIST n", "MULTI", "EXEC", "DEL s"))
				switch cmd[0] {
				case "MULTI":
					if inTx {
						continue
					}
					inTx = true
				case "EXEC":
					if !inTx {
						continue
					}
					inTx = false
				}
				if !inTx && i%130 == 100 {
					// A rewrite leaves out keys whose time is over. Delete them first, so that the states
					// before and after it are the same.
					time.Sleep(10 * time.Millisecond)
					for j := 0; j < 6; j++ {
						c.do("GET", fmt.Sprint("k", j))
					}
					cmd = []string{"BGREWRITEAOF"}
				}
				c.do(cmd...)
				if inTx {
					continue
				}
				if c.do("WAIT", "1", "5000").Int != 1 {
					t.Fatal("the replica did not catch up")
				}
				master = append(master, record(m, tl, strings.Join(cmd, " ")))
				replica = append(replica, record(rep, rtl, strings.Join(cmd, " ")))
			}
			if inTx {
				c.do("EXEC")
			}
			check(m, master)
			check(rep, replica)
			// The copy from the master is the start of the replica's history, not a list of changes.
			v, err := rtl.Update()
			if err != nil {
				t.Fatal(err)
			}
			first, _, err := v.Older(v.End(), 1, 1<<30, func(args []string) bool { return args[1] == "before" })
			if err != nil || len(first) != 0 {
				t.Fatalf("the full copy is in the history: %v %v", first, err)
			}
			rep.Close()
			m = restart(t, m, dir)
			check(m, master)
		})
	}
}

func TestRewindOnThePage(t *testing.T) {
	s := startServer(t, aofCfg(t.TempDir()), withUI, func(c *config.Config) { c.Users = []string{"bob:pw:ro"}; c.ProtectedMode = false })
	w, c := &web{t: t, s: s}, dial(t, s)
	w.login("", "")
	get := func(path string) map[string]any {
		t.Helper()
		code, out := w.call(path, nil)
		if code != 200 {
			t.Fatalf("%s: %d %v", path, code, out)
		}
		return out
	}
	c.mustOK("SET", "cart", "3 items")
	c.do("RPUSH", "list", "a", "b", "c")
	c.do("LPOP", "list")
	c.do("DEL", "cart", "other")
	time.Sleep(5 * time.Millisecond)
	between := time.Now().UnixMilli()
	time.Sleep(5 * time.Millisecond)
	c.mustOK("SET", "cart", "new", "PX", "20")

	rows := get("/api/log?older=10&key=cart")["rows"].([]any)
	if len(rows) != 3 || rows[1].(map[string]any)["name"] != "DEL" {
		t.Fatalf("%v", rows)
	}
	pos := rows[1].(map[string]any)["pos"].(string)
	out := get("/api/change?pos=" + pos)
	if out["key"] != "cart" || out["after"] != nil || out["before"].(map[string]any)["text"] != "3 items" {
		t.Fatalf("%v", out)
	}
	if out := get(fmt.Sprint("/api/log?older=1&newer=5&at=", between)); out["pos"] != pos || len(out["rows"].([]any)) != 2 {
		t.Fatalf("%v", out)
	}
	if out := get("/api/then?pos=" + pos); fmt.Sprint(out["total"]) != "1" {
		t.Fatalf("%v", out)
	}
	pop := get("/api/log?older=1&key=list")["rows"].([]any)[0].(map[string]any)["pos"].(string)
	if d := get("/api/change?pos=" + pop)["rows"].(map[string]any); fmt.Sprint(d["removed"], d["added"], d["same"]) != "[[a ]] [] 2" {
		t.Fatalf("%v", d)
	}
	if out := get("/api/log?older=5&at=5"); out["pos"] != "start" || len(out["rows"].([]any)) != 0 {
		t.Fatalf("%v", out)
	}
	if out := get("/api/then?pos=start"); fmt.Sprint(out["total"]) != "0" {
		t.Fatalf("%v", out)
	}
	if out := get("/api/history?span=60000"); fmt.Sprint(out["count"]) != "5" || len(out["steps"].([]any)) != rewindSteps {
		t.Fatalf("%v", out)
	}

	// The key expired in the meantime. It can still be seen and restored.
	eventually(t, 2*time.Second, "expiry is logged", func() bool {
		return len(get("/api/log?older=10&key=cart")["rows"].([]any)) == 4
	})
	gone := get("/api/log?older=1&key=cart")["rows"].([]any)[0].(map[string]any)["pos"].(string)
	if out := get("/api/change?pos=" + gone); out["before"] == nil || out["before"].(map[string]any)["text"] != "new" {
		t.Fatalf("%v", out)
	}
	restore := func(pos, key string, before bool) (int, map[string]any) {
		return w.call("/api/restore", map[string]any{"pos": pos, "key": key, "before": before})
	}
	if code, out := restore(gone, "cart", true); code != 200 || !strings.Contains(out["note"].(string), "without its time limit") {
		t.Fatalf("%d %v", code, out)
	}
	c.want("new", "GET", "cart")
	c.want("-1", "TTL", "cart")
	if code, _ := restore(pos, "cart", true); code != 200 {
		t.Fatal("restore failed")
	}
	c.want("3 items", "GET", "cart")
	if code, _ := restore(pos, "cart", false); code != 400 {
		t.Fatal("a key that did not exist cannot be restored")
	}
	c.want("3 items", "GET", "cart")
	for _, bad := range []string{"/api/change?pos=1-3", "/api/change?pos=99-0", "/api/change?pos=x", "/api/then?at=x", "/api/log?before=-1"} {
		if code, _ := w.call(bad, nil); code != 400 {
			t.Fatalf("%s: %d", bad, code)
		}
	}
	w.login("bob", "pw")
	if code, out := restore(pos, "cart", true); code != 400 || !strings.Contains(fmt.Sprint(out), "NOPERM") {
		t.Fatalf("a read-only user restored a key: %v", out)
	}
	off := &web{t: t, s: startServer(t, withUI, func(c *config.Config) { c.AppendOnly = false })}
	off.login("", "")
	if code, _ := off.call("/api/log", nil); code != 404 {
		t.Fatal("without a log there is no history")
	}
}

// Clients write and the log is rewritten while somebody looks at the past.
func TestRewindWhileWriting(t *testing.T) {
	s := startServer(t, aofCfg(t.TempDir()), withUI, func(c *config.Config) { c.HistorySize = 60000 })
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := dial(t, s)
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				if c.do("SET", fmt.Sprint("k", n%50), strings.Repeat("v", 50)); i == 0 && n%60 == 59 {
					if v := c.do("BGREWRITEAOF"); v.Kind == '-' {
						t.Errorf("rewrite: %s", v.Str)
					}
				}
			}
		}(i)
	}
	w := &web{t: t, s: s}
	w.login("", "")
	for i := 0; i < 60; i++ {
		_, out := w.call("/api/log?older=50", nil)
		rows, _ := out["rows"].([]any)
		if len(rows) == 0 {
			continue
		}
		row := rows[len(rows)-1].(map[string]any)
		code, out := w.call("/api/change?pos="+url.QueryEscape(row["pos"].(string)), nil)
		// An old file can be deleted between the two calls.
		if code != 200 && !strings.Contains(fmt.Sprint(out), "deleted to save space") {
			t.Fatalf("%d %v", code, out)
		}
		if code == 200 && out["after"] == nil {
			t.Fatalf("%v", out)
		}
	}
	close(stop)
	wg.Wait()
	if err := s.aof.HistoryErr(); err != nil {
		t.Fatal(err)
	}
}

// Every type must come back exactly as it was, on the replica and after a restart too.
func TestRestoreEveryType(t *testing.T) {
	dir := t.TempDir()
	m := startServer(t, aofCfg(dir), withUI)
	r := startReplica(t, m, aofCfg(t.TempDir()), withUI)
	waitLinked(t, r)
	c, w := dial(t, m), &web{t: t, s: m}
	w.login("", "")
	for _, line := range []string{"SET str hello EX 1000", "SET empty ''", "RPUSH list a b a", "ZADD z 1.5 a -2 b",
		"XADD s 1-1 f v", "XADD s 2-1 f w", "XADD s 3-1 f x", "XDEL s 3-1", "XGROUP CREATE s g 0",
		"XREADGROUP GROUP g w1 COUNT 1 STREAMS s >"} {
		if args, err := splitLine(line); err != nil {
			t.Fatal(err)
		} else if v := c.do(args...); v.Kind == '-' {
			t.Fatalf("%s: %s", line, v.Str)
		}
	}
	state := func(s *Server) string {
		s.mu.Lock()
		defer s.mu.Unlock()
		return dump(s.st)
	}
	want := state(m)
	undo := map[string]string{}
	for _, key := range []string{"str", "empty", "list", "z", "s"} {
		c.do("DEL", key)
		_, out := w.call("/api/log?older=1", nil)
		undo[key] = out["rows"].([]any)[0].(map[string]any)["pos"].(string)
		// Another type under the same name must not get in the way.
		c.do("RPUSH", key, "wrong")
	}
	restore := func(w *web, key string) (int, map[string]any) {
		return w.call("/api/restore", map[string]any{"pos": undo[key], "key": key, "before": true})
	}
	for key := range undo {
		if code, out := restore(w, key); code != 200 || out["note"] != "Restored." {
			t.Fatalf("%s: %d %v", key, code, out)
		}
	}
	if got := state(m); got != want {
		t.Fatalf("\n got %s\nwant %s", got, want)
	}
	if c.do("WAIT", "1", "5000").Int != 1 || state(r) != want {
		t.Fatalf("the replica has other data: %s", state(r))
	}
	// The restore is a change too, so it can be undone.
	_, out := w.call("/api/log?older=1&key=list", nil)
	undo["list"] = out["rows"].([]any)[0].(map[string]any)["pos"].(string)
	rw := &web{t: t, s: r}
	rw.login("", "")
	if code, out := restore(rw, "str"); code == 200 {
		t.Fatalf("a replica changed its own data: %v", out)
	}
	if state(r) != want {
		t.Fatal("a refused restore changed the data")
	}
	m = restart(t, m, dir, aofCfg(dir), withUI)
	if got := state(m); got != want {
		t.Fatalf("after a restart:\n got %s\nwant %s", got, want)
	}
	w = &web{t: t, s: m}
	w.login("", "")
	if code, out := restore(w, "list"); code != 400 {
		t.Fatalf("right before the last part of a restore the list was empty: %d %v", code, out)
	}
}
