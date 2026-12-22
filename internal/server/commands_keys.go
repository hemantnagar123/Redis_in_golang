package server

import (
	"math"
	"strconv"
	"strings"
	"time"
)

func init() {
	register("SET", -3, fWrite, cmdSet)
	register("GET", 2, 0, cmdGet)
	register("INCR", 2, fWrite, func(x *ctx) { incrBy(x, x.args[1], 1) })
	register("DECR", 2, fWrite, func(x *ctx) { incrBy(x, x.args[1], -1) })
	register("INCRBY", 3, fWrite, func(x *ctx) { incrByArg(x, 1) })
	register("DECRBY", 3, fWrite, func(x *ctx) { incrByArg(x, -1) })
	register("DEL", -2, fWrite, cmdDel)
	register("EXISTS", -2, 0, func(x *ctx) { x.integer(int64(x.s.st.Exists(x.args[1:]))) })
	register("TYPE", 2, 0, func(x *ctx) { x.simple(x.s.st.Type(x.args[1])) })
	register("EXPIRE", 3, fWrite, func(x *ctx) { expireRel(x, 1000) })
	register("PEXPIRE", 3, fWrite, func(x *ctx) { expireRel(x, 1) })
	register("EXPIREAT", 3, fWrite, func(x *ctx) { expireAbs(x, 1000) })
	register("PEXPIREAT", 3, fWrite, func(x *ctx) { expireAbs(x, 1) })
	register("TTL", 2, 0, func(x *ctx) { ttl(x, true) })
	register("PTTL", 2, 0, func(x *ctx) { ttl(x, false) })
	register("PERSIST", 2, fWrite, cmdPersist)
	register("LPUSH", -3, fWrite, func(x *ctx) { push(x, true) })
	register("RPUSH", -3, fWrite, func(x *ctx) { push(x, false) })
	register("LPOP", -2, fWrite, func(x *ctx) { pop(x, true) })
	register("RPOP", -2, fWrite, func(x *ctx) { pop(x, false) })
	register("LRANGE", 4, 0, cmdLRange)
	register("LLEN", 2, 0, cmdLLen)
	register("BLPOP", -3, fWrite, func(x *ctx) { bpop(x, true) })
	register("BRPOP", -3, fWrite, func(x *ctx) { bpop(x, false) })
}

// SET key value [NX|XX] [EX s|PX ms|EXAT ts|PXAT ms-ts] [KEEPTTL]
func cmdSet(x *ctx) {
	a, st := x.args, x.s.st
	var (
		o      = struct{ nx, xx, keep bool }{}
		abs    int64
		hasExp bool
	)
	for i := 3; i < len(a); i++ {
		switch strings.ToUpper(a[i]) {
		case "NX":
			o.nx = true
		case "XX":
			o.xx = true
		case "KEEPTTL":
			o.keep = true
		case "EX", "PX", "EXAT", "PXAT":
			if hasExp || i+1 >= len(a) {
				x.syntaxErr()
				return
			}
			n, ok := parseInt(a[i+1])
			if !ok {
				x.notInt()
				return
			}
			unit := strings.ToUpper(a[i])
			mult := int64(1)
			if unit == "EX" || unit == "EXAT" {
				mult = 1000
			}
			if n <= 0 || n > math.MaxInt64/mult/2 {
				x.errMsg("ERR invalid expire time in 'set' command")
				return
			}
			abs = n * mult
			if unit == "EX" || unit == "PX" {
				abs += st.Now()
			}
			hasExp = true
			i++
		default:
			x.syntaxErr()
			return
		}
	}
	if (o.nx && o.xx) || (hasExp && o.keep) {
		x.syntaxErr()
		return
	}
	if !st.Set(a[1], a[2], storeSetOpts(abs, o.keep, o.nx, o.xx)) {
		x.nullBulk()
		return
	}
	x.ok()
	// Log the expiry as an absolute time. A relative time would start again on every replay.
	p := []string{"SET", a[1], a[2]}
	if hasExp {
		p = append(p, "PXAT", strconv.FormatInt(abs, 10))
	}
	if o.keep {
		p = append(p, "KEEPTTL")
	}
	x.propagate(p...)
}

func cmdGet(x *ctx) {
	v, ok, err := x.s.st.Get(x.args[1])
	switch {
	case err != nil:
		x.storeErr(err)
	case !ok:
		x.nullBulk()
	default:
		x.bulk(v)
	}
}

func incrBy(x *ctx, key string, delta int64) {
	n, err := x.s.st.Incr(key, delta)
	if err != nil {
		x.storeErr(err)
		return
	}
	x.integer(n)
	x.propagateSelf()
}

func incrByArg(x *ctx, sign int64) {
	d, ok := parseInt(x.args[2])
	if !ok || (sign < 0 && d == math.MinInt64) {
		x.notInt()
		return
	}
	incrBy(x, x.args[1], sign*d)
}

func cmdDel(x *ctx) {
	if n := x.s.st.Del(x.args[1:]); n > 0 {
		x.integer(int64(n))
		x.propagateSelf()
		// A worker that waits in XREADGROUP must see that its group is gone.
		for _, k := range x.args[1:] {
			x.s.signalKey(k)
		}
		return
	}
	x.integer(0)
}

// EXPIRE and PEXPIRE: turn the relative time into an absolute one.
func expireRel(x *ctx, unitMs int64) {
	n, ok := parseInt(x.args[2])
	if !ok {
		x.notInt()
		return
	}
	if n > math.MaxInt64/unitMs/2 || n < math.MinInt64/unitMs/2 {
		x.errMsg("ERR invalid expire time")
		return
	}
	doExpire(x, x.s.st.Now()+n*unitMs)
}

func expireAbs(x *ctx, unitMs int64) {
	n, ok := parseInt(x.args[2])
	if !ok {
		x.notInt()
		return
	}
	if n > math.MaxInt64/unitMs || n < 0 {
		x.errMsg("ERR invalid expire time")
		return
	}
	doExpire(x, n*unitMs)
}

func doExpire(x *ctx, absMs int64) {
	key := x.args[1]
	if !x.s.st.ExpireAt(key, absMs) {
		x.integer(0)
		return
	}
	x.integer(1)
	// The time has already passed, so the key was deleted.
	if !x.c.master && absMs <= x.s.st.Now() {
		x.propagate("DEL", key)
		return
	}
	x.propagate("PEXPIREAT", key, strconv.FormatInt(absMs, 10))
}

func ttl(x *ctx, seconds bool) {
	ms := x.s.st.PTTL(x.args[1])
	if seconds && ms >= 0 {
		// Round to the nearest second, like Redis.
		ms = (ms + 500) / 1000
	}
	x.integer(ms)
}

func cmdPersist(x *ctx) {
	if x.s.st.Persist(x.args[1]) {
		x.integer(1)
		x.propagateSelf()
		return
	}
	x.integer(0)
}

func push(x *ctx, left bool) {
	n, err := x.s.st.Push(x.args[1], x.args[2:], left)
	if err != nil {
		x.storeErr(err)
		return
	}
	x.integer(int64(n))
	x.propagateSelf()
	x.s.signalKey(x.args[1])
}

func pop(x *ctx, left bool) {
	a := x.args
	if len(a) > 3 {
		x.syntaxErr()
		return
	}
	withCount := len(a) == 3
	count := 1
	if withCount {
		n, ok := parseInt(a[2])
		if !ok || n < 0 || n > math.MaxInt32 {
			x.errMsg("ERR value is out of range, must be positive")
			return
		}
		count = int(n)
	}
	vals, err := x.s.st.Pop(a[1], left, count)
	switch {
	case err != nil:
		x.storeErr(err)
	case vals == nil && withCount:
		x.nullArray()
	case vals == nil:
		x.nullBulk()
	case withCount:
		x.bulkArray(vals)
	default:
		x.bulk(vals[0])
	}
	if len(vals) > 0 {
		x.propagateSelf()
	}
}

func cmdLRange(x *ctx) {
	start, ok1 := parseInt(x.args[2])
	stop, ok2 := parseInt(x.args[3])
	if !ok1 || !ok2 {
		x.notInt()
		return
	}
	vals, err := x.s.st.LRange(x.args[1], clampInt(start), clampInt(stop))
	if err != nil {
		x.storeErr(err)
		return
	}
	// Must be encoded while the lock is held, because vals points to the list's own memory.
	x.bulkArray(vals)
}

func clampInt(n int64) int {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	if n < math.MinInt32 {
		return math.MinInt32
	}
	return int(n)
}

func cmdLLen(x *ctx) {
	n, err := x.s.st.LLen(x.args[1])
	if err != nil {
		x.storeErr(err)
		return
	}
	x.integer(int64(n))
}

// Reads a timeout in seconds, 0 means wait forever.
func parseTimeout(s string) (time.Duration, string) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, "ERR timeout is not a float or out of range"
	}
	if f < 0 {
		return 0, "ERR timeout is negative"
	}
	if f > float64(math.MaxInt32) {
		return 0, "ERR timeout is out of range"
	}
	return time.Duration(f * float64(time.Second)), ""
}

// BLPOP / BRPOP key [key ...] timeout. Logged as a normal LPOP or RPOP.
func bpop(x *ctx, left bool) {
	a := x.args
	timeout, emsg := parseTimeout(a[len(a)-1])
	if emsg != "" {
		x.errMsg(emsg)
		return
	}
	keys := a[1 : len(a)-1]
	for _, k := range keys {
		vals, err := x.s.st.Pop(k, left, 1)
		if err != nil {
			x.storeErr(err)
			return
		}
		if len(vals) > 0 {
			x.arrayLen(2)
			x.bulk(k)
			x.bulk(vals[0])
			if left {
				x.propagate("LPOP", k)
			} else {
				x.propagate("RPOP", k)
			}
			return
		}
	}
	if x.timedOut || x.noBlock {
		x.nullArray()
		return
	}
	x.block = &blockReq{keys: keys, timeout: timeout}
}
