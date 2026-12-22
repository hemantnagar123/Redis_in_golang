package auth

import (
	"net/netip"
	"sync"
	"time"
)

const (
	// Failed logins are counted for this long, and a blocked address has to wait this long.
	limitWindow = time.Minute
	// Limits the memory if somebody uses very many addresses.
	limitMaxAddrs = 10000
)

type tries struct {
	failed int
	// The failures are forgotten at this time.
	until time.Time
}

// Limiter stops an address from logging in after too many wrong passwords. Without it, somebody
// could guess quickly by opening many connections.
type Limiter struct {
	max int
	now func() time.Time

	mu    sync.Mutex
	seen  map[string]tries
	swept time.Time
}

// NewLimiter allows max wrong passwords per minute and address. 0 means no limit.
func NewLimiter(max int) *Limiter {
	return &Limiter{max: max, now: time.Now, seen: make(map[string]tries)}
}

// Try runs check, which reports if the password is right. If the address is blocked, check does not
// run and wait is the time until the next try. A right password does not reset the count, because
// otherwise somebody with one account could guess the passwords of the others.
func (l *Limiter) Try(addr string, check func() bool) (ok bool, wait time.Duration) {
	if l.max <= 0 {
		return check(), 0
	}
	// The lock is held during the check, so many guesses at the same time cannot pass together.
	l.mu.Lock()
	defer l.mu.Unlock()
	now, key := l.now(), network(addr)
	t := l.seen[key]
	if !now.Before(t.until) {
		t = tries{until: now.Add(limitWindow)}
	}
	if t.failed >= l.max {
		return false, t.until.Sub(now)
	}
	if check() {
		return true, 0
	}
	if t.failed++; t.failed == l.max {
		t.until = now.Add(limitWindow)
	}
	l.makeRoom(now)
	l.seen[key] = t
	return false, 0
}

func (l *Limiter) makeRoom(now time.Time) {
	if len(l.seen) < limitMaxAddrs {
		return
	}
	if now.Sub(l.swept) >= limitWindow {
		l.swept = now
		for k, t := range l.seen {
			if !now.Before(t.until) {
				delete(l.seen, k)
			}
		}
	}
	for k := range l.seen {
		if len(l.seen) < limitMaxAddrs {
			return
		}
		delete(l.seen, k)
	}
}

// network removes the port. One IPv6 user normally has a whole /64 network, so that counts as one.
func network(addr string) string {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil {
		return addr
	}
	ip := ap.Addr().Unmap().WithZone("")
	if ip.Is6() {
		if p, err := ip.Prefix(64); err == nil {
			return p.String()
		}
	}
	return ip.String()
}
