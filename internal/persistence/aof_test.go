package persistence

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A half-written command at the end of the file is removed on load.
func TestAppendLoadAndTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	a, err := Open(path, Always, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		a.Append([]byte(fmt.Sprintf("*2\r\n$3\r\nGET\r\n$1\r\n%d\r\n", i)), 1)
	}
	if err := a.AfterBatch(); err != nil {
		t.Fatal(err)
	}
	a.Close()
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	f.WriteString("*2\r\n$3\r\nGET\r\n$5\r\nab")
	f.Close()

	a, _ = Open(path, No, 1<<20)
	var got []string
	res, err := a.Load(func(args []string) { got = append(got, args[1]) })
	if err != nil || res.Commands != 3 || res.TruncatedBytes == 0 || fmt.Sprint(got) != "[0 1 2]" {
		t.Fatalf("%+v %v %v", res, err, got)
	}
	st, _ := os.Stat(path)
	if st.Size() != a.Size() {
		t.Fatal("size bookkeeping after truncate")
	}
	a.Append([]byte("*1\r\n$4\r\nPING\r\n"), 1)
	a.Close()
	a, _ = Open(path, No, 1<<20)
	res, _ = a.Load(func([]string) {})
	if res.Commands != 4 || res.TruncatedBytes != 0 {
		t.Fatalf("append after recovery: %+v", res)
	}
	a.Close()
}

func TestRewriteIsAtomicReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	a, _ := Open(path, No, 1<<20)
	for i := 0; i < 100; i++ {
		a.Append([]byte("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"), 1)
	}
	err := a.Rewrite(1, func(emit func([]string)) { emit([]string{"SET", "k", "v"}) })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + ".rewrite"); err == nil {
		t.Fatal("temp file left behind")
	}
	n := 0
	a2, _ := Open(path, No, 1<<20)
	a2.Load(func([]string) { n++ })
	if n != 1 {
		t.Fatalf("rewritten log has %d commands", n)
	}
	a.Append([]byte("*1\r\n$4\r\nPING\r\n"), 1)
	a.Close()
	a2.Close()
	b, _ := os.ReadFile(path)
	if !strings.HasSuffix(string(b), "PING\r\n") || !strings.HasPrefix(string(b), "*3\r\n$3\r\nSET") {
		t.Fatalf("append after rewrite lost: %q", b)
	}
}

// Closing the file acts as a broken disk.
func TestStickyErrorStopsWrites(t *testing.T) {
	a, _ := Open(filepath.Join(t.TempDir(), "a.aof"), No, 1<<20)
	a.f.Close()
	a.Append(make([]byte, 100<<10), 1)
	if a.Flush() == nil || a.Err() == nil {
		t.Fatal("write failure must be reported and sticky")
	}
}

func TestUnreadableDataIsSavedBeforeCutting(t *testing.T) {
	good := "*2\r\n$3\r\nDEL\r\n$1\r\na\r\n"
	for _, bad := range []string{"xyz", "*2\r\n!bad\r\n" + good, "\x00\x00\x00"} {
		path := filepath.Join(t.TempDir(), "a.aof")
		os.WriteFile(path, []byte(good+bad), 0o600)
		a, err := Open(path, No, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		res, err := a.Load(func([]string) {})
		a.Close()
		if err != nil || res.Commands != 1 || res.SavedTail == "" {
			t.Fatalf("%q: %+v %v", bad, res, err)
		}
		saved, _ := os.ReadFile(res.SavedTail)
		left, _ := os.ReadFile(path)
		if string(saved) != bad || string(left) != good {
			t.Fatalf("saved %q, left %q", saved, left)
		}
	}
}
