package server

import (
	"fmt"
	"math"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"redis-from-scratch-go/internal/resp"
)

type blockReq struct {
	keys    []string
	timeout time.Duration
}

type waitReq struct {
	numReplicas int
	timeout     time.Duration
	target      int64
}

// State of one running command. Handlers run with Server.mu held.
type ctx struct {
	s    *Server
	c    *Client
	args []string
	out  []byte
	// Commands to write to the AOF and send to replicas.
	prop  [][]string
	block *blockReq
	wait  *waitReq
	// The wait time of a blocking command is over.
	timedOut bool
	after    func()
	delay    time.Duration
	// Never wait, for example inside EXEC.
	noBlock bool
	// Filled in after the command ran. The web page shows them.
	ran    bool
	took   time.Duration
	logged [][]string
}

type cmdFunc func(x *ctx)

const (
	// Changes data.
	fWrite uint8 = 1 << iota
	// Not allowed for read-only users.
	fAdmin
	// Allowed before login.
	fNoAuth
	// Not allowed inside MULTI.
	fNoTx
	// Runs at once inside MULTI instead of being queued.
	fTxCtl
	// Allowed in subscribe mode.
	fPubSub
)

type cmdSpec struct {
	name string
	// Number of arguments including the command name. Negative means "at least".
	arity int
	flags uint8
	fn    cmdFunc
}

var commands = map[string]*cmdSpec{}

func register(name string, arity int, flags uint8, fn cmdFunc) {
	commands[name] = &cmdSpec{name: name, arity: arity, flags: flags, fn: fn}
}

func (x *ctx) ok()                     { x.out = resp.AppendSimple(x.out, "OK") }
func (x *ctx) simple(s string)         { x.out = resp.AppendSimple(x.out, s) }
func (x *ctx) errMsg(s string)         { x.out = resp.AppendError(x.out, s) }
func (x *ctx) integer(n int64)         { x.out = resp.AppendInt(x.out, n) }
func (x *ctx) bulk(s string)           { x.out = resp.AppendBulk(x.out, s) }
func (x *ctx) nullBulk()               { x.out = resp.AppendNullBulk(x.out) }
func (x *ctx) nullArray()              { x.out = resp.AppendNullArray(x.out) }
func (x *ctx) arrayLen(n int)          { x.out = resp.AppendArrayLen(x.out, n) }
func (x *ctx) bulkArray(s []string)    { x.out = resp.AppendBulkArray(x.out, s) }
func (x *ctx) syntaxErr()              { x.errMsg("ERR syntax error") }
func (x *ctx) notInt()                 { x.errMsg("ERR value is not an integer or out of range") }
func (x *ctx) storeErr(err error)      { x.errMsg(err.Error()) }
func (x *ctx) errf(f string, a ...any) { x.errMsg(fmt.Sprintf(f, a...)) }

func (x *ctx) propagate(args ...string) { x.prop = append(x.prop, args) }
func (x *ctx) propagateSelf()           { x.prop = append(x.prop, slices.Clone(x.args)) }

func parseInt(s string) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

// Converts milliseconds to a Duration without overflow.
func millis(n int64) time.Duration {
	return time.Duration(min(n, math.MaxInt64/int64(time.Millisecond))) * time.Millisecond
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// Runs a command and turns a panic into an error reply.
func (s *Server) safeRun(fn cmdFunc, x *ctx) {
	defer func() {
		if r := recover(); r != nil {
			s.stats.panics.Add(1)
			s.log.Error("panic while executing command", "cmd", truncate(x.args[0], 32), "panic", r,
				"stack", string(debug.Stack()))
			x.out = resp.AppendError(nil, "ERR internal error")
			x.prop, x.block, x.wait = nil, nil, nil
		}
	}()
	fn(x)
}

func (s *Server) safeProcess(x *ctx) {
	defer func() {
		if r := recover(); r != nil {
			s.stats.panics.Add(1)
			s.log.Error("panic in process", "panic", r, "stack", string(debug.Stack()))
			x.out = resp.AppendError(nil, "ERR internal error")
		}
	}()
	s.process(x)
}

// Expired and evicted keys are logged as DEL, so a replay or replica also drops them.
func (s *Server) removedCommands() [][]string {
	keys := s.st.DrainRemoved()
	if len(keys) == 0 {
		return nil
	}
	out := make([][]string, len(keys))
	for i, k := range keys {
		out[i] = []string{"DEL", k}
	}
	return out
}

// Writes commands to the AOF and to the replicas. Called with the lock held, so the order is the
// same as the order of execution.
func (s *Server) feed(cmds [][]string) {
	if s.loading || len(cmds) == 0 {
		return
	}
	now := time.Now().UnixMilli()
	for _, cmd := range cmds {
		b := resp.AppendCommand(nil, cmd)
		if s.aof != nil {
			s.aof.Append(b, now)
		}
		if !s.isReplica {
			s.repl.feed(s, b)
		}
	}
}

func (c *Client) resetTx(s *Server) {
	c.inTx, c.txErr, c.casDirty = false, false, false
	c.txQueue = nil
	s.unwatchAll(c)
}

// Checks a command and runs it. Every command goes through here with Server.mu held.
func (s *Server) process(x *ctx) {
	c, args := x.c, x.args
	// The log already contains a DEL for each expired key, so do not expire keys by the local clock
	// here.
	if c.master {
		s.st.SetApplying(true)
		defer s.st.SetApplying(false)
	}
	name := strings.ToUpper(args[0])
	spec := commands[name]
	reject := func(format string, a ...any) {
		x.errf(format, a...)
		if c.inTx {
			c.txErr = true
		}
	}
	if spec == nil {
		reject("ERR unknown command '%s'", truncate(args[0], 64))
		return
	}
	if (spec.arity > 0 && len(args) != spec.arity) || (spec.arity < 0 && len(args) < -spec.arity) {
		reject("ERR wrong number of arguments for '%s' command", strings.ToLower(name))
		return
	}
	if !c.authed && spec.flags&fNoAuth == 0 {
		x.errMsg("NOAUTH Authentication required.")
		return
	}
	if c.user != nil && c.user.ReadOnly() && spec.flags&(fWrite|fAdmin) != 0 {
		reject("NOPERM this user has no permissions to run the '%s' command", strings.ToLower(name))
		return
	}
	if len(c.subs) > 0 && spec.flags&fPubSub == 0 {
		x.errf("ERR Can't execute '%s': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context",
			strings.ToLower(name))
		return
	}
	if spec.flags&fWrite != 0 && !c.master {
		if s.isReplica {
			reject("READONLY You can't write against a read only replica.")
			return
		}
		if s.aof != nil && s.aof.Err() != nil {
			reject("MISCONF Errors writing to the append only file; refusing writes. Check the disk and restart.")
			return
		}
	}
	if c.inTx && spec.flags&fTxCtl == 0 {
		if spec.flags&fNoTx != 0 {
			reject("ERR Command '%s' not allowed inside a transaction", strings.ToLower(name))
			return
		}
		c.txQueue = append(c.txQueue, args)
		x.simple("QUEUED")
		return
	}

	start := time.Now()
	s.safeRun(spec.fn, x)
	x.ran, x.took = true, time.Since(start)
	s.stats.commands.Add(1)

	// The DEL commands go first because those keys were removed before the command ran.
	cmds := append(s.removedCommands(), x.prop...)
	if len(cmds) > 0 {
		c.wrote = true
	}
	x.logged = cmds
	s.feed(cmds)
}
