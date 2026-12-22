package resp

import (
	"bytes"
	"io"
	"runtime"
	"strings"
	"testing"
)

func parse(t *testing.T, in string) ([]string, int, error) {
	t.Helper()
	return NewReader(strings.NewReader(in)).ReadCommand()
}

func TestReadCommandCountsExactBytes(t *testing.T) {
	in := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n"
	args, n, err := parse(t, in)
	if err != nil || strings.Join(args, " ") != "SET k hello" || n != len(in) {
		t.Fatalf("args=%v n=%d (want %d) err=%v", args, n, len(in), err)
	}
}

func TestBulkIsBinarySafe(t *testing.T) {
	val := "a\r\nb\x00$3\r\n"
	enc := EncodeCommand("SET", "k", val)
	args, _, err := NewReader(bytes.NewReader(enc)).ReadCommand()
	if err != nil || args[2] != val {
		t.Fatalf("round trip failed: %q %v", args, err)
	}
}

func TestMalformedInputIsAnErrorNotAPanic(t *testing.T) {
	for _, in := range []string{
		"*1\r\n$-1\r\n", "*1\r\n$-99\r\n", "*abc\r\n", "*1\r\n$abc\r\n", "*1\r\nGET\r\n",
		"*2\r\n$3\r\nGET\r\n", "*1\r\n$3\r\nabcde\r\n", "*1\r\n$600000000\r\n", "*99999999999999\r\n",
		"*1\r\n$3\r\nabc", "*1\r\n$3\r\nabc\r", "*", "*1", "*1\r\n$",
	} {
		_, _, err := parse(t, in)
		if err == nil {
			t.Errorf("%q: expected error", in)
		}
	}
}

func TestEmptyRequestsAreNotErrors(t *testing.T) {
	for _, in := range []string{"*0\r\n", "*-1\r\n", "\r\n"} {
		args, _, err := parse(t, in)
		if err != nil || len(args) != 0 {
			t.Errorf("%q: args=%v err=%v", in, args, err)
		}
	}
}

func TestInline(t *testing.T) {
	args, n, err := parse(t, "SET  a   b\r\n")
	if err != nil || strings.Join(args, "|") != "SET|a|b" || n != 12 {
		t.Fatalf("%v %d %v", args, n, err)
	}
	if _, _, err := parse(t, strings.Repeat("x", MaxInlineLen+10)+"\r\n"); err == nil {
		t.Fatal("over-long inline line must be rejected")
	}
}

type headerThenEOF struct{ sent bool }

func (h *headerThenEOF) Read(p []byte) (int, error) {
	if h.sent {
		return 0, io.EOF
	}
	h.sent = true
	return copy(p, "*1\r\n$536870912\r\nabc"), nil
}

// A big length without data must not use much memory.
func TestAnnouncedSizeIsNotPreallocated(t *testing.T) {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, _, err := NewReader(&headerThenEOF{}).ReadCommand()
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("expected an error")
	}
	if grown := after.TotalAlloc - before.TotalAlloc; grown > 8<<20 {
		t.Fatalf("allocated %d bytes for a 3-byte payload", grown)
	}
}

func TestReadValueAndPayload(t *testing.T) {
	in := "*3\r\n:1\r\n$-1\r\n*1\r\n+hi\r\n"
	v, err := NewReader(strings.NewReader(in)).ReadValue()
	if err != nil || len(v.Arr) != 3 || v.Arr[0].Int != 1 || !v.Arr[1].Null || v.Arr[2].Arr[0].Str != "hi" {
		t.Fatalf("%+v %v", v, err)
	}
	rd := NewReader(strings.NewReader("$5\r\nhello*1\r\n$4\r\nPING\r\n"))
	p, err := rd.ReadPayload()
	if err != nil || string(p) != "hello" {
		t.Fatalf("payload %q %v", p, err)
	}
	args, _, err := rd.ReadCommand()
	if err != nil || args[0] != "PING" {
		t.Fatalf("%v %v", args, err)
	}
	deep := strings.Repeat("*1\r\n", 50) + ":1\r\n"
	if _, err := NewReader(strings.NewReader(deep)).ReadValue(); err == nil {
		t.Fatal("deeply nested reply must be rejected")
	}
}

func TestEncodersSanitizeCRLF(t *testing.T) {
	if got := string(AppendError(nil, "ERR bad\r\n+OK")); got != "-ERR bad  +OK\r\n" {
		t.Fatalf("response splitting possible: %q", got)
	}
	if got := string(AppendSimple(nil, "a\nb")); got != "+a b\r\n" {
		t.Fatal(got)
	}
}

func FuzzReadCommand(f *testing.F) {
	f.Add([]byte("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"))
	f.Add([]byte("*1\r\n$-1\r\n"))
	f.Add([]byte("PING\r\n"))
	f.Add([]byte("*2\r\n$3\r\nGET\r\n$99999999999\r\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		rd := NewReader(bytes.NewReader(data))
		for i := 0; i < 64; i++ {
			_, _, err := rd.ReadCommand()
			if err != nil {
				return
			}
		}
	})
}

func FuzzRoundTrip(f *testing.F) {
	f.Add("SET", "key", "value")
	f.Add("A\r\n", "\x00", "$5\r\n")
	f.Fuzz(func(t *testing.T, a, b, c string) {
		if a == "" && b == "" && c == "" {
			return
		}
		args, n, err := NewReader(bytes.NewReader(EncodeCommand(a, b, c))).ReadCommand()
		if err != nil || len(args) != 3 || args[0] != a || args[1] != b || args[2] != c {
			t.Fatalf("round trip failed: %q %v", args, err)
		}
		if n != len(EncodeCommand(a, b, c)) {
			t.Fatal("byte count mismatch")
		}
	})
}
