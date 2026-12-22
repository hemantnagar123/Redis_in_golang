package auth

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLimiterBlocksAndForgets(t *testing.T) {
	now := time.Unix(1000, 0)
	l := NewLimiter(3)
	l.now = func() time.Time { return now }
	try := func(addr string, right, wantOK, wantBlocked bool) {
		t.Helper()
		ok, wait := l.Try(addr, func() bool { return right })
		if ok != wantOK || (wait > 0) != wantBlocked {
			t.Fatalf("%s: ok %v, wait %v", addr, ok, wait)
		}
	}
	const a = "10.0.0.1:1000"
	try(a, false, false, false)
	try(a, false, false, false)
	// A right password works, but does not reset the count.
	try(a, true, true, false)
	now = now.Add(50 * time.Second)
	try("10.0.0.1:2000", false, false, false)
	// Blocked, also from other ports and with the right password.
	try("10.0.0.1:3000", true, false, true)
	try("[::ffff:10.0.0.1]:1", true, false, true)
	try("10.0.0.2:1000", true, true, false)
	// The minute starts at the last wrong password, and tries in between do not make it longer.
	now = now.Add(59 * time.Second)
	try(a, true, false, true)
	now = now.Add(time.Second)
	try(a, true, true, false)
	try(a, false, false, false)
	// Two slow failures per minute never block.
	now = now.Add(time.Hour)
	for i := 0; i < 20; i++ {
		try(a, false, false, false)
		now = now.Add(31 * time.Second)
	}
}

func TestLimiterCountsNetworks(t *testing.T) {
	for addr, want := range map[string]string{
		"1.2.3.4:5": "1.2.3.4", "[::ffff:1.2.3.4]:5": "1.2.3.4", "[2001:db8:1:2:3:4:5:6]:7": "2001:db8:1:2::/64",
		"[fe80::1%eth0]:7": "fe80::/64", "pipe": "pipe",
	} {
		if got := network(addr); got != want {
			t.Errorf("%s: %s, want %s", addr, got, want)
		}
	}
}

func TestLimiterManyAtOnce(t *testing.T) {
	l := NewLimiter(10)
	var checked atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 500; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l.Try(fmt.Sprintf("10.0.0.1:%d", i), func() bool {
				checked.Add(1)
				return false
			})
		}()
	}
	wg.Wait()
	if n := checked.Load(); n != 10 {
		t.Fatalf("%d passwords were checked, want 10", n)
	}
	off := NewLimiter(0)
	for i := 0; i < 100; i++ {
		if _, wait := off.Try("10.0.0.1:1", func() bool { return false }); wait != 0 {
			t.Fatal("0 must turn the limit off")
		}
	}
}

func TestLimiterMemory(t *testing.T) {
	now := time.Unix(1000, 0)
	l := NewLimiter(3)
	l.now = func() time.Time { return now }
	for i := 0; i < limitMaxAddrs+500; i++ {
		l.Try(fmt.Sprintf("10.%d.%d.%d:1", i>>16, i>>8&255, i&255), func() bool { return false })
		if len(l.seen) > limitMaxAddrs {
			t.Fatalf("%d addresses", len(l.seen))
		}
	}
	// Old addresses are removed together.
	now = now.Add(2 * limitWindow)
	l.Try("1.1.1.1:1", func() bool { return false })
	if len(l.seen) != 1 {
		t.Fatalf("%d addresses are left", len(l.seen))
	}
}
