package persistence

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"redis-from-scratch-go/internal/resp"
)

func openLog(t *testing.T, path string, keep int64) *AOF {
	t.Helper()
	a, err := Open(path, No, keep)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Load(func([]string) {}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	return a
}

func update(t *testing.T, tl *Timeline) View {
	t.Helper()
	v, err := tl.Update()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// Compares every question to the timeline with a simple list of all changes.
func TestTimelineFindsChanges(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	path := filepath.Join(t.TempDir(), "a.aof")
	a := openLog(t, path, 1<<30)
	tl := NewTimeline(a)
	type rec struct {
		ms   int64
		text string
	}
	var all []rec
	ms := int64(1000)
	for i := 0; i < 5000; i++ {
		if rnd.Intn(3) == 0 {
			ms += int64(rnd.Intn(50))
		}
		cmd := []string{"SET", fmt.Sprint("k", rnd.Intn(9)), strings.Repeat("v", rnd.Intn(40)) + fmt.Sprint(i)}
		tx := rnd.Intn(10) == 0
		if tx {
			a.Append(resp.EncodeCommand("MULTI"), ms)
		}
		a.Append(resp.EncodeCommand(cmd...), ms)
		if tx {
			a.Append(resp.EncodeCommand("EXEC"), ms)
		}
		all = append(all, rec{ms, strings.Join(cmd, " ")})
		switch {
		case i%1700 == 1699:
			if err := a.Rewrite(ms, func(emit func([]string)) { emit([]string{"SET", "copy", "x"}) }); err != nil {
				t.Fatal(err)
			}
		case i == 2500:
			a.Close()
			a = openLog(t, path, 1<<30)
			tl = NewTimeline(a)
		case i%400 == 0:
			update(t, tl)
		}
	}
	v := update(t, tl)
	if v.Count() != 5000 || len(v.segs) != 3 {
		t.Fatalf("%d changes in %d files", v.Count(), len(v.segs))
	}
	same := func(what string, got []Change, want []rec) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: %d changes, want %d", what, len(got), len(want))
		}
		for i, c := range got {
			if strings.Join(c.Args, " ") != want[i].text || c.Time != want[i].ms {
				t.Fatalf("%s: change %d is %v at %d, want %v", what, i, c.Args, c.Time, want[i])
			}
		}
	}
	newest := slices.Clone(all)
	slices.Reverse(newest)
	got, next, err := v.Older(v.End(), 5000, 1<<30, nil)
	if err != nil {
		t.Fatal(err)
	}
	same("all", got, newest)
	pos := got
	// Page by page with a filter and a small reading limit.
	var k3 []rec
	for _, r := range newest {
		if strings.HasPrefix(r.text, "SET k3 ") {
			k3 = append(k3, r)
		}
	}
	var pages []Change
	for end := v.End(); ; end = *next {
		var page []Change
		if page, next, err = v.Older(end, 40, 700, func(args []string) bool { return args[1] == "k3" }); err != nil {
			t.Fatal(err)
		}
		pages = append(pages, page...)
		if next == nil {
			break
		}
	}
	same("pages", pages, k3)
	for i := 0; i < 300; i++ {
		n := rnd.Intn(5000)
		c, err := v.Get(pos[4999-n].Pos)
		if err != nil {
			t.Fatal(err)
		}
		same("get", []Change{c}, all[n:n+1])
		newer, err := v.Newer(Pos{c.Pos.Seq, c.End}, c.Time, 5, 1<<30, nil)
		if err != nil {
			t.Fatal(err)
		}
		same("newer", newer, all[n+1:min(n+6, 5000)])
		at := int64(990 + rnd.Int63n(ms-950))
		last := -1
		for j, r := range all {
			if r.ms <= at {
				last = j
			}
		}
		p, ok, err := v.At(at)
		if err != nil || ok != (last >= 0) || (ok && p != pos[4999-last].Pos) {
			t.Fatalf("at %d: %v %v %v", at, p, ok, err)
		}
	}
	from, to := int64(1500), int64(60000)
	want := make([]int64, 50)
	for _, r := range all {
		if r.ms >= from && r.ms < to {
			want[(r.ms-from)*50/(to-from)]++
		}
	}
	if steps, err := v.Activity(from, to, 50); err != nil || !slices.Equal(steps, want) {
		t.Fatalf("activity:\n got %v\nwant %v %v", steps, want, err)
	}
	if _, err := v.Get(Pos{1, 3}); err == nil {
		t.Fatal("a wrong position must give an error")
	}
}

func TestOldLogsAreDeletedAtTheLimit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.aof")
	names := func() string {
		list, _ := filepath.Glob(filepath.Join(dir, "*"))
		for i := range list {
			list[i] = filepath.Base(list[i])
		}
		return strings.Join(list, " ")
	}
	a := openLog(t, path, 2500)
	tl := NewTimeline(a)
	first := Pos{}
	for i := 0; i < 5; i++ {
		a.Append(resp.EncodeCommand("SET", "k", strings.Repeat("v", 900)), int64(i+1))
		if i == 0 {
			first, _ = update(t, tl).Start()
		}
		if err := a.Rewrite(int64(i+1), func(emit func([]string)) {}); err != nil || a.HistoryErr() != nil {
			t.Fatal(err, a.HistoryErr())
		}
	}
	if got := names(); got != "a.aof a.aof.history-000004 a.aof.history-000005" {
		t.Fatal(got)
	}
	if _, err := update(t, tl).Get(first); err != ErrGone {
		t.Fatalf("got %v, want ErrGone", err)
	}
	a.Close()
	// A smaller limit also applies to files that already exist.
	a = openLog(t, path, 0)
	a.Append(resp.EncodeCommand("SET", "k", "v"), 9)
	if err := a.Rewrite(9, func(emit func([]string)) {}); err != nil {
		t.Fatal(err)
	}
	if got := names(); got != "a.aof" {
		t.Fatal(got)
	}
}

// The computer stops after the old log got its second name, but before the new log is in place.
func TestCrashDuringRewriteKeepsTheLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	a := openLog(t, path, 1<<20)
	a.Append(resp.EncodeCommand("SET", "a", "1"), 5)
	a.Close()
	if err := os.Link(path, path+".history-000001"); err != nil {
		t.Skip(err)
	}
	os.WriteFile(path+".rewrite", []byte("half"), 0o600)
	a = openLog(t, path, 1<<20)
	a.Append(resp.EncodeCommand("SET", "a", "2"), 6)
	if err := a.Rewrite(7, func(emit func([]string)) { emit([]string{"SET", "a", "2"}) }); err != nil {
		t.Fatal(err)
	}
	v := update(t, NewTimeline(a))
	if got, _, _ := v.Older(v.End(), 10, 100, nil); len(got) != 2 || got[0].Args[2] != "2" || got[1].Time != 5 {
		t.Fatalf("%v", got)
	}
}

func TestDamagedTimeLine(t *testing.T) {
	cmd := string(resp.EncodeCommand("SET", "a", "1"))
	for tail, saved := range map[string]bool{"#T": false, "#TS:12": false, "#BASE:7\r": false, "#TS:x\r\n" + cmd: true,
		"#hello\r\n": true, "#TS:1 2\r\n": true, "#TS:-4\r\n": true} {
		path := filepath.Join(t.TempDir(), "a.aof")
		os.WriteFile(path, []byte("#TS:10\r\n"+cmd+tail), 0o600)
		a, err := Open(path, No, 0)
		if err != nil {
			t.Fatal(err)
		}
		res, err := a.Load(func([]string) {})
		if err != nil || res.Commands != 1 || int(res.TruncatedBytes) != len(tail) || (res.SavedTail != "") != saved {
			t.Fatalf("%q: %+v %v", tail, res, err)
		}
		// The clock went back. The time in the log must not.
		a.Append([]byte(cmd), 3)
		a.Close()
		if b, _ := os.ReadFile(path); string(b) != "#TS:10\r\n"+cmd+cmd {
			t.Fatalf("%q: %q", tail, b)
		}
	}
}

// The log is much bigger than the read buffer, so commands and time lines lie across its edges in
// many different ways. Every command must be loaded.
func TestLoadReadsEveryCommand(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	a := openLog(t, path, 0)
	const n = 30000
	for i := 0; i < n; i++ {
		a.Append(resp.EncodeCommand("SET", fmt.Sprint("k", i), strings.Repeat("#*", i%37)), int64(i+1))
	}
	a.Close()
	a, err := Open(path, No, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	i := 0
	res, err := a.Load(func(args []string) {
		if len(args) != 3 || args[1] != fmt.Sprint("k", i) || args[2] != strings.Repeat("#*", i%37) {
			t.Fatalf("command %d is %q", i, args)
		}
		i++
	})
	if err != nil || res.Commands != n || res.TruncatedBytes != 0 || a.lastMs != n {
		t.Fatalf("%+v, last time %d, %v", res, a.lastMs, err)
	}
}
