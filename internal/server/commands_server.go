package server

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"redis-from-scratch-go/internal/auth"
	"redis-from-scratch-go/internal/resp"
)

func init() {
	register("PING", -1, fPubSub, cmdPing)
	register("ECHO", 2, 0, func(x *ctx) { x.bulk(x.args[1]) })
	register("QUIT", -1, fNoAuth|fPubSub|fTxCtl, func(x *ctx) { x.ok(); x.c.closeAfter = true })
	register("AUTH", -2, fNoAuth|fTxCtl, cmdAuth)
	register("SELECT", 2, 0, cmdSelect)
	register("CLIENT", -2, 0, cmdClient)
	register("COMMAND", -1, 0, func(x *ctx) { x.arrayLen(0) })
	register("DBSIZE", 1, 0, func(x *ctx) { x.integer(int64(x.s.st.DBSize())) })
	register("INFO", -1, 0, cmdInfo)
	register("MEMORY", -2, 0, cmdMemory)
	register("ACL", -2, 0, cmdACL)
	register("BGREWRITEAOF", 1, fAdmin|fNoTx, cmdRewrite)

	register("MULTI", 1, fTxCtl, cmdMulti)
	register("EXEC", 1, fTxCtl, cmdExec)
	register("DISCARD", 1, fTxCtl, cmdDiscard)
	register("WATCH", -2, fTxCtl, cmdWatch)
	register("UNWATCH", 1, fTxCtl, func(x *ctx) { x.s.unwatchAll(x.c); x.c.casDirty = false; x.ok() })

	register("SUBSCRIBE", -2, fPubSub|fNoTx, cmdSubscribe)
	register("UNSUBSCRIBE", -1, fPubSub|fNoTx, cmdUnsubscribe)
	register("PUBLISH", 3, fAdmin|fNoTx, cmdPublish)

	register("PSYNC", 3, fAdmin|fNoTx, cmdPsync)
	register("REPLCONF", -3, fAdmin|fNoTx, cmdReplconf)
	register("WAIT", 3, fAdmin|fNoTx, cmdWait)
}

func cmdPing(x *ctx) {
	// Clients in subscribe mode get an array reply.
	if len(x.c.subs) > 0 {
		x.arrayLen(2)
		x.bulk("pong")
		if len(x.args) > 1 {
			x.bulk(x.args[1])
		} else {
			x.bulk("")
		}
		return
	}
	switch len(x.args) {
	case 1:
		x.simple("PONG")
	case 2:
		x.bulk(x.args[1])
	default:
		x.errMsg("ERR wrong number of arguments for 'ping' command")
	}
}

// login checks a password, for clients and for the web page. wait is above 0 if the address had too
// many wrong passwords and must wait.
func (s *Server) login(addr, name, pass string) (u *auth.User, wait time.Duration) {
	ok, wait := s.limit.Try(addr, func() (ok bool) {
		u, ok = s.acl.Authenticate(name, pass)
		return ok
	})
	if !ok && wait == 0 {
		s.stats.authFailures.Add(1)
		s.log.Warn("authentication failed", "client", addr, "user", truncate(name, 32))
	}
	return u, wait
}

func tooManyLogins(wait time.Duration) string {
	return fmt.Sprintf("too many wrong passwords from this address, try again in %d seconds", int(wait/time.Second)+1)
}

func cmdAuth(x *ctx) {
	a, c, s := x.args, x.c, x.s
	if len(a) > 3 {
		x.syntaxErr()
		return
	}
	if !s.acl.RequiresAuth() && len(a) == 2 {
		x.errMsg("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?")
		return
	}
	user, pass := "default", a[1]
	if len(a) == 3 {
		user, pass = a[1], a[2]
	}
	u, wait := s.login(c.addr, user, pass)
	if u == nil {
		// Slow down password guessing.
		x.delay = authFailDelay
		if wait > 0 {
			x.errMsg("ERR " + tooManyLogins(wait))
			return
		}
		x.errMsg("WRONGPASS invalid username-password pair or user is disabled.")
		return
	}
	c.user, c.authed = u, true
	x.ok()
}

func cmdSelect(x *ctx) {
	if x.args[1] != "0" {
		x.errMsg("ERR DB index is out of range (only database 0 exists)")
		return
	}
	x.ok()
}

func cmdClient(x *ctx) {
	switch strings.ToUpper(x.args[1]) {
	case "SETNAME":
		if len(x.args) == 3 {
			x.c.name = truncate(x.args[2], 64)
		}
		x.ok()
	case "SETINFO", "NO-EVICT", "NO-TOUCH":
		x.ok()
	case "GETNAME":
		if x.c.name == "" {
			x.nullBulk()
		} else {
			x.bulk(x.c.name)
		}
	case "ID":
		x.integer(x.c.id)
	case "KILL":
		if x.c.user != nil && x.c.user.ReadOnly() {
			x.errMsg("NOPERM this user has no permissions to run the 'client|kill' command")
			return
		}
		if len(x.args) != 4 || !strings.EqualFold(x.args[2], "TYPE") || !strings.EqualFold(x.args[3], "replica") {
			x.errMsg("ERR only 'CLIENT KILL TYPE replica' is supported")
			return
		}
		n := len(x.s.repl.replicas)
		for r := range x.s.repl.replicas {
			x.s.dropReplica(r)
		}
		x.integer(int64(n))
	default:
		x.errf("ERR unknown subcommand '%s'", truncate(x.args[1], 32))
	}
}

func cmdACL(x *ctx) {
	if strings.EqualFold(x.args[1], "WHOAMI") {
		x.bulk(x.c.user.Name)
		return
	}
	x.errf("ERR unknown subcommand '%s'", truncate(x.args[1], 32))
}

func cmdMemory(x *ctx) {
	switch strings.ToUpper(x.args[1]) {
	case "USAGE":
		if len(x.args) < 3 {
			x.syntaxErr()
			return
		}
		if n := x.s.st.MemoryUsage(x.args[2]); n >= 0 {
			x.integer(n)
		} else {
			x.nullBulk()
		}
	case "STATS":
		st := x.s.st.Stats()
		x.bulk("used_memory:" + strconv.FormatInt(st.UsedMemory, 10) + "\r\nmaxmemory:" + strconv.FormatInt(st.MaxMemory, 10))
	default:
		x.errf("ERR unknown subcommand '%s'", truncate(x.args[1], 32))
	}
}

func cmdRewrite(x *ctx) {
	if err := x.s.rewriteAOFLocked(); err != nil {
		x.errMsg("ERR " + strings.TrimPrefix(err.Error(), "ERR "))
		return
	}
	x.simple("Append only file rewritten")
}

func cmdMulti(x *ctx) {
	if x.c.inTx {
		x.errMsg("ERR MULTI calls can not be nested")
		return
	}
	x.c.inTx = true
	x.ok()
}

func cmdDiscard(x *ctx) {
	if !x.c.inTx {
		x.errMsg("ERR DISCARD without MULTI")
		return
	}
	x.c.resetTx(x.s)
	x.ok()
}

func cmdWatch(x *ctx) {
	if x.c.inTx {
		x.errMsg("ERR WATCH inside MULTI is not allowed")
		return
	}
	for _, k := range x.args[1:] {
		x.s.watch(x.c, k)
	}
	x.ok()
}

func (s *Server) watch(c *Client, key string) {
	if c.watching == nil {
		c.watching = make(map[string]struct{})
	}
	if _, ok := c.watching[key]; ok {
		return
	}
	c.watching[key] = struct{}{}
	m := s.watchers[key]
	if m == nil {
		m = make(map[*Client]struct{})
		s.watchers[key] = m
	}
	m[c] = struct{}{}
}

func (s *Server) unwatchAll(c *Client) {
	for k := range c.watching {
		if m := s.watchers[k]; m != nil {
			delete(m, c)
			if len(m) == 0 {
				delete(s.watchers, k)
			}
		}
	}
	c.watching = nil
}

// Called when a key changes. Clients that WATCH the key will fail their EXEC.
func (s *Server) markDirty(key string) {
	for c := range s.watchers[key] {
		c.casDirty = true
	}
}

// Runs all queued commands under one lock, so no other client can run in between. If one fails,
// the others still run, like Redis.
func cmdExec(x *ctx) {
	c, s := x.c, x.s
	if !c.inTx {
		x.errMsg("ERR EXEC without MULTI")
		return
	}
	queue, aborted, dirty := c.txQueue, c.txErr, c.casDirty
	c.resetTx(s)
	if aborted {
		x.errMsg("EXECABORT Transaction discarded because of previous errors.")
		return
	}
	if dirty {
		x.nullArray()
		return
	}
	var all [][]string
	x.arrayLen(len(queue))
	for _, q := range queue {
		sub := &ctx{s: s, c: c, args: q, noBlock: true}
		s.safeRun(commands[strings.ToUpper(q[0])].fn, sub)
		s.stats.commands.Add(1)
		all = append(all, s.removedCommands()...)
		all = append(all, sub.prop...)
		x.out = append(x.out, sub.out...)
	}
	// Log the whole transaction between MULTI and EXEC so a replay applies all of it or nothing.
	if len(all) > 1 {
		wrapped := make([][]string, 0, len(all)+2)
		wrapped = append(wrapped, []string{"MULTI"})
		wrapped = append(wrapped, all...)
		all = append(wrapped, []string{"EXEC"})
	}
	x.prop = all
}

// Keeps track of which clients are subscribed to which channel. Messages are not stored.
type broker struct {
	mu   sync.RWMutex
	subs map[string]map[*Client]struct{}
}

func newBroker() *broker { return &broker{subs: make(map[string]map[*Client]struct{})} }

func (b *broker) subscribe(c *Client, ch string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	m := b.subs[ch]
	if m == nil {
		m = make(map[*Client]struct{})
		b.subs[ch] = m
	}
	m[c] = struct{}{}
}

func (b *broker) unsubscribe(c *Client, ch string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m := b.subs[ch]; m != nil {
		delete(m, c)
		if len(m) == 0 {
			delete(b.subs, ch)
		}
	}
}

func (b *broker) unsubscribeAll(c *Client) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch, m := range b.subs {
		delete(m, c)
		if len(m) == 0 {
			delete(b.subs, ch)
		}
	}
}

// Queues the message for every subscriber and returns how many got it.
func (b *broker) publish(ch, msg string) int {
	frame := resp.AppendBulk(resp.AppendBulk(resp.AppendBulk(resp.AppendArrayLen(nil, 3), "message"), ch), msg)
	b.mu.RLock()
	defer b.mu.RUnlock()
	n := 0
	for c := range b.subs[ch] {
		if c.push(frame) {
			n++
		}
	}
	return n
}

func cmdSubscribe(x *ctx) {
	c := x.c
	c.startPusher()
	if c.subs == nil {
		c.subs = make(map[string]struct{})
	}
	for _, ch := range x.args[1:] {
		c.subs[ch] = struct{}{}
		x.arrayLen(3)
		x.bulk("subscribe")
		x.bulk(ch)
		x.integer(int64(len(c.subs)))
	}
	chans := x.args[1:]
	// Subscribe after the reply is written, so no message can arrive before it.
	x.after = func() {
		for _, ch := range chans {
			x.s.broker.subscribe(c, ch)
		}
	}
}

func cmdUnsubscribe(x *ctx) {
	c := x.c
	chans := x.args[1:]
	if len(chans) == 0 {
		for ch := range c.subs {
			chans = append(chans, ch)
		}
	}
	if len(chans) == 0 {
		x.arrayLen(3)
		x.bulk("unsubscribe")
		x.nullBulk()
		x.integer(0)
		return
	}
	for _, ch := range chans {
		delete(c.subs, ch)
		x.s.broker.unsubscribe(c, ch)
		x.arrayLen(3)
		x.bulk("unsubscribe")
		x.bulk(ch)
		x.integer(int64(len(c.subs)))
	}
}

func cmdPublish(x *ctx) { x.integer(int64(x.s.broker.publish(x.args[1], x.args[2]))) }
