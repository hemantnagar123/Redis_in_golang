package server

import (
	"errors"
	"math"
	"strconv"
	"strings"

	"redis-from-scratch-go/internal/store"
)

// A safe job queue on top of streams. XADD adds a job and XREADGROUP gives it to one worker. The job
// stays in the group until XACK confirms it. If a worker crashes, XAUTOCLAIM gives its jobs to
// another worker.
func init() {
	register("XGROUP", -2, fWrite, cmdXGroup)
	register("XREADGROUP", -7, fWrite, cmdXReadGroup)
	register("XACK", -4, fWrite, cmdXAck)
	register("XPENDING", -3, 0, cmdXPending)
	register("XCLAIM", -6, fWrite, cmdXClaim)
	register("XAUTOCLAIM", -6, fWrite, cmdXAutoClaim)
	register("XINFO", -3, 0, cmdXInfo)
	register("XDEL", -3, fWrite, cmdXDel)
	register("XTRIM", -4, fWrite, cmdXTrim)
	register("XSETID", 3, fWrite, cmdXSetID)
}

func (x *ctx) groupErr(err error, key, group string) {
	if errors.Is(err, store.ErrNoGroup) {
		x.errf("NOGROUP No such key '%s' or consumer group '%s'", truncate(key, 128), truncate(group, 128))
		return
	}
	x.storeErr(err)
}

func parseIDs(list []string) ([]store.StreamID, error) {
	ids := make([]store.StreamID, len(list))
	for i, v := range list {
		var err error
		if ids[i], err = store.ParseStreamID(v, 0); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

// Adds the consumer to the group if it is new. Returns false after an error reply.
func (x *ctx) useConsumer(key, group, name string) bool {
	created, err := x.s.st.XGroupConsumer(key, group, name)
	if err != nil {
		x.groupErr(err, key, group)
		return false
	}
	if created {
		x.propagate("XGROUP", "CREATECONSUMER", key, group, name)
	}
	return true
}

// Logs who has which job now, with the exact time, so a replay gives the same result.
func (x *ctx) logJobs(key, group string, jobs []store.Job) {
	pending := make([]store.Pending, len(jobs))
	for i, j := range jobs {
		pending[i] = j.Pending
	}
	x.prop = append(x.prop, x.s.st.XClaimLog(key, group, pending)...)
}

func (x *ctx) logGone(key, group string, gone []store.StreamID) {
	if len(gone) == 0 {
		return
	}
	cmd := []string{"XACK", key, group}
	for _, id := range gone {
		cmd = append(cmd, id.String())
	}
	x.propagate(cmd...)
}

func (x *ctx) jobs(list []store.Job, justID bool) {
	x.arrayLen(len(list))
	for _, j := range list {
		if justID {
			x.bulk(j.ID.String())
			continue
		}
		x.arrayLen(2)
		x.bulk(j.ID.String())
		if j.Gone {
			x.nullArray()
		} else {
			x.bulkArray(j.Fields)
		}
	}
}

// XGROUP CREATE key group id|$ [MKSTREAM], SETID, DESTROY, CREATECONSUMER, DELCONSUMER
func cmdXGroup(x *ctx) {
	a, st := x.args, x.s.st
	sub := strings.ToUpper(a[1])
	switch {
	case sub == "CREATE" && (len(a) == 5 || len(a) == 6 && strings.EqualFold(a[5], "MKSTREAM")):
		id, err := st.XGroupCreate(a[2], a[3], a[4], len(a) == 6)
		if err != nil {
			x.storeErr(err)
			return
		}
		// Log the real ID, not "$".
		x.propagate("XGROUP", "CREATE", a[2], a[3], id.String(), "MKSTREAM")
		x.ok()
	case sub == "SETID" && len(a) == 5:
		id, err := st.XGroupSetID(a[2], a[3], a[4])
		if err != nil {
			x.groupErr(err, a[2], a[3])
			return
		}
		x.propagate("XGROUP", "SETID", a[2], a[3], id.String())
		x.s.signalKey(a[2])
		x.ok()
	case sub == "DESTROY" && len(a) == 4:
		ok, err := st.XGroupDestroy(a[2], a[3])
		if err != nil {
			x.storeErr(err)
			return
		}
		if !ok {
			x.integer(0)
			return
		}
		x.propagateSelf()
		// Workers that wait for this group must get an error now.
		x.s.signalKey(a[2])
		x.integer(1)
	case sub == "CREATECONSUMER" && len(a) == 5:
		created, err := st.XGroupConsumer(a[2], a[3], a[4])
		if err != nil {
			x.groupErr(err, a[2], a[3])
			return
		}
		if !created {
			x.integer(0)
			return
		}
		x.propagateSelf()
		x.integer(1)
	case sub == "DELCONSUMER" && len(a) == 5:
		n, existed, err := st.XGroupDelConsumer(a[2], a[3], a[4])
		if err != nil {
			x.groupErr(err, a[2], a[3])
			return
		}
		if existed {
			x.propagateSelf()
		}
		x.integer(int64(n))
	default:
		x.errf("ERR unknown subcommand or wrong number of arguments for '%s'", truncate(a[1], 64))
	}
}

// XREADGROUP GROUP group consumer [COUNT n] [BLOCK ms] [NOACK] STREAMS key... id...
// The ID ">" asks for new jobs. Any other ID lists the unconfirmed jobs of this consumer.
func cmdXReadGroup(x *ctx) {
	a, st := x.args, x.s.st
	if !strings.EqualFold(a[1], "GROUP") {
		x.syntaxErr()
		return
	}
	group, consumer := a[2], a[3]
	o, ok := parseRead(x, 4, true)
	if !ok {
		return
	}
	own := make([]store.StreamID, len(o.keys))
	onlyNew := true
	for i, id := range o.ids {
		if id == ">" {
			continue
		}
		onlyNew = false
		var err error
		if own[i], err = store.ParseStreamID(id, 0); err != nil {
			x.storeErr(err)
			return
		}
	}
	// Check every stream first, so an error does not leave half of the jobs given out.
	for _, k := range o.keys {
		if !x.useConsumer(k, group, consumer) {
			return
		}
	}
	type result struct {
		key  string
		jobs []store.Job
	}
	var results []result
	for i, k := range o.keys {
		var jobs []store.Job
		var err error
		if o.ids[i] == ">" {
			jobs, err = st.XReadNew(k, group, consumer, o.count, o.noAck)
		} else {
			jobs, err = st.XReadOwn(k, group, consumer, own[i], o.count)
		}
		if err != nil {
			x.groupErr(err, k, group)
			return
		}
		if o.ids[i] != ">" {
			results = append(results, result{k, jobs})
			x.logJobs(k, group, existing(jobs))
			continue
		}
		if len(jobs) == 0 {
			continue
		}
		results = append(results, result{k, jobs})
		if o.noAck {
			x.propagate("XGROUP", "SETID", k, group, jobs[len(jobs)-1].ID.String())
		} else {
			x.logJobs(k, group, jobs)
		}
	}
	if len(results) == 0 {
		if o.block && onlyNew && !x.timedOut && !x.noBlock {
			x.block = &blockReq{keys: o.keys, timeout: millis(o.blockMs)}
			return
		}
		x.nullArray()
		return
	}
	x.arrayLen(len(results))
	for _, r := range results {
		x.arrayLen(2)
		x.bulk(r.key)
		x.jobs(r.jobs, false)
	}
}

// Only the jobs whose entry is still in the stream.
func existing(jobs []store.Job) []store.Job {
	out := make([]store.Job, 0, len(jobs))
	for _, j := range jobs {
		if !j.Gone {
			out = append(out, j)
		}
	}
	return out
}

// XACK key group id...
func cmdXAck(x *ctx) {
	a := x.args
	ids, err := parseIDs(a[3:])
	if err != nil {
		x.storeErr(err)
		return
	}
	n, err := x.s.st.XAck(a[1], a[2], ids)
	if err != nil {
		x.storeErr(err)
		return
	}
	if n > 0 {
		x.propagateSelf()
	}
	x.integer(int64(n))
}

// XPENDING key group [[IDLE ms] start end count [consumer]]
func cmdXPending(x *ctx) {
	a, st := x.args, x.s.st
	if len(a) == 3 {
		pendingSummary(x, a[1], a[2])
		return
	}
	rest, idle := a[3:], int64(0)
	if strings.EqualFold(rest[0], "IDLE") && len(rest) > 1 {
		var ok bool
		if idle, ok = parseInt(rest[1]); !ok {
			x.notInt()
			return
		}
		rest = rest[2:]
	}
	if len(rest) != 3 && len(rest) != 4 {
		x.syntaxErr()
		return
	}
	count, ok := parseInt(rest[2])
	if !ok {
		x.notInt()
		return
	}
	consumer := ""
	if len(rest) == 4 {
		consumer = rest[3]
	}
	list, err := st.XPending(a[1], a[2], consumer, rest[0], rest[1], idle, int(max(0, min(count, math.MaxInt32))))
	if err != nil {
		x.groupErr(err, a[1], a[2])
		return
	}
	x.arrayLen(len(list))
	for _, p := range list {
		x.arrayLen(4)
		x.bulk(p.ID.String())
		x.bulk(p.Consumer)
		x.integer(max(0, st.Now()-p.At))
		x.integer(p.Tries)
	}
}

// Replies with the number of unconfirmed jobs, the first and last ID, and the number per consumer.
func pendingSummary(x *ctx, key, group string) {
	list, err := x.s.st.XPending(key, group, "", "-", "+", math.MinInt64, math.MaxInt)
	if err != nil {
		x.groupErr(err, key, group)
		return
	}
	x.arrayLen(4)
	x.integer(int64(len(list)))
	if len(list) == 0 {
		x.nullBulk()
		x.nullBulk()
		x.nullArray()
		return
	}
	x.bulk(list[0].ID.String())
	x.bulk(list[len(list)-1].ID.String())
	var names []string
	jobs := map[string]int{}
	for _, p := range list {
		if jobs[p.Consumer]++; jobs[p.Consumer] == 1 {
			names = append(names, p.Consumer)
		}
	}
	x.arrayLen(len(names))
	for _, n := range names {
		x.bulkArray([]string{n, strconv.Itoa(jobs[n])})
	}
}

// XCLAIM key group consumer min-idle id... [IDLE ms] [TIME ms] [RETRYCOUNT n] [FORCE] [JUSTID] [LASTID id]
func cmdXClaim(x *ctx) {
	a, st := x.args, x.s.st
	idle, ok := parseInt(a[4])
	if !ok {
		x.errMsg("ERR Invalid min-idle-time argument for XCLAIM")
		return
	}
	o := store.ClaimOpts{MinIdle: max(0, idle), At: -1, Tries: -1}
	var ids []store.StreamID
	i := 5
	for ; i < len(a); i++ {
		id, err := store.ParseStreamID(a[i], 0)
		if err != nil {
			break
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		x.storeErr(store.ErrStreamIDBad)
		return
	}
	for ; i < len(a); i++ {
		opt := strings.ToUpper(a[i])
		if opt == "FORCE" {
			o.Force = true
			continue
		}
		if opt == "JUSTID" {
			o.JustID = true
			continue
		}
		if i++; i >= len(a) {
			x.syntaxErr()
			return
		}
		if opt == "LASTID" {
			id, err := store.ParseStreamID(a[i], 0)
			if err != nil {
				x.storeErr(err)
				return
			}
			o.Last = id
			continue
		}
		n, ok := parseInt(a[i])
		if !ok || n < 0 {
			x.notInt()
			return
		}
		switch opt {
		case "IDLE":
			o.At = max(0, st.Now()-n)
		case "TIME":
			o.At = n
		case "RETRYCOUNT":
			o.Tries = n
		default:
			x.syntaxErr()
			return
		}
	}
	if !x.useConsumer(a[1], a[2], a[3]) {
		return
	}
	jobs, gone, err := st.XClaim(a[1], a[2], a[3], ids, o)
	if err != nil {
		x.groupErr(err, a[1], a[2])
		return
	}
	x.logGone(a[1], a[2], gone)
	x.logJobs(a[1], a[2], jobs)
	x.jobs(jobs, o.JustID)
}

// XAUTOCLAIM key group consumer min-idle start [COUNT n] [JUSTID]
func cmdXAutoClaim(x *ctx) {
	a, st := x.args, x.s.st
	idle, ok := parseInt(a[4])
	if !ok {
		x.errMsg("ERR Invalid min-idle-time argument for XAUTOCLAIM")
		return
	}
	start, err := store.ParseStreamID(a[5], 0)
	if err != nil {
		x.storeErr(err)
		return
	}
	o, count := store.ClaimOpts{MinIdle: max(0, idle), At: -1, Tries: -1}, int64(100)
	for i := 6; i < len(a); i++ {
		switch opt := strings.ToUpper(a[i]); {
		case opt == "JUSTID":
			o.JustID = true
		case opt == "COUNT" && i+1 < len(a):
			i++
			if count, ok = parseInt(a[i]); !ok || count <= 0 || count > math.MaxInt32 {
				x.errMsg("ERR COUNT must be > 0")
				return
			}
		default:
			x.syntaxErr()
			return
		}
	}
	if !x.useConsumer(a[1], a[2], a[3]) {
		return
	}
	next, jobs, gone, err := st.XAutoClaim(a[1], a[2], a[3], start, int(count), o)
	if err != nil {
		x.groupErr(err, a[1], a[2])
		return
	}
	x.logGone(a[1], a[2], gone)
	x.logJobs(a[1], a[2], jobs)
	x.arrayLen(3)
	x.bulk(next.String())
	x.jobs(jobs, o.JustID)
	x.arrayLen(len(gone))
	for _, id := range gone {
		x.bulk(id.String())
	}
}

// XINFO STREAM key, XINFO GROUPS key, XINFO CONSUMERS key group
func cmdXInfo(x *ctx) {
	a, st := x.args, x.s.st
	groups, err := st.XGroups(a[2])
	if err != nil {
		x.storeErr(err)
		return
	}
	switch sub := strings.ToUpper(a[1]); {
	case sub == "STREAM" && len(a) == 3:
		n, _ := st.XLen(a[2])
		ends := st.XEnds(a[2])
		last, _ := st.XLastID(a[2])
		x.arrayLen(10)
		x.bulk("length")
		x.integer(int64(n))
		x.bulk("last-generated-id")
		x.bulk(last.String())
		x.bulk("groups")
		x.integer(int64(len(groups)))
		for i, name := range []string{"first-entry", "last-entry"} {
			x.bulk(name)
			if len(ends) == 0 {
				x.nullArray()
				continue
			}
			e := ends[i]
			x.arrayLen(2)
			x.bulk(e.ID.String())
			x.bulkArray(e.Fields)
		}
	case sub == "GROUPS" && len(a) == 3:
		x.arrayLen(len(groups))
		for _, g := range groups {
			x.arrayLen(10)
			x.bulk("name")
			x.bulk(g.Name)
			x.bulk("consumers")
			x.integer(int64(len(g.Consumers)))
			x.bulk("pending")
			x.integer(int64(g.Pending))
			x.bulk("last-delivered-id")
			x.bulk(g.Last.String())
			x.bulk("lag")
			x.integer(int64(g.Waiting))
		}
	case sub == "CONSUMERS" && len(a) == 4:
		for _, g := range groups {
			if g.Name != a[3] {
				continue
			}
			x.arrayLen(len(g.Consumers))
			for _, c := range g.Consumers {
				x.arrayLen(6)
				x.bulk("name")
				x.bulk(c.Name)
				x.bulk("pending")
				x.integer(int64(c.Pending))
				x.bulk("idle")
				x.integer(max(0, st.Now()-c.Seen))
			}
			return
		}
		x.groupErr(store.ErrNoGroup, a[2], a[3])
	default:
		x.errf("ERR unknown subcommand or wrong number of arguments for '%s'", truncate(a[1], 64))
	}
}

func cmdXDel(x *ctx) {
	ids, err := parseIDs(x.args[2:])
	if err != nil {
		x.storeErr(err)
		return
	}
	n, err := x.s.st.XDel(x.args[1], ids)
	if err != nil {
		x.storeErr(err)
		return
	}
	if n > 0 {
		x.propagateSelf()
	}
	x.integer(int64(n))
}

// Reads "MAXLEN|MINID [=|~] value" at a[i]. "~" allows Redis to delete a bit less. Here it is always
// exact. Returns the position after it, or false after an error reply.
func parseTrim(x *ctx, i int) (o store.TrimOpts, next int, ok bool) {
	a := x.args
	o.ByID = strings.EqualFold(a[i], "MINID")
	i++
	if i < len(a) && (a[i] == "~" || a[i] == "=") {
		i++
	}
	if i >= len(a) {
		x.syntaxErr()
		return o, i, false
	}
	if o.ByID {
		id, err := store.ParseStreamID(a[i], 0)
		if err != nil {
			x.storeErr(err)
			return o, i, false
		}
		o.MinID = id
		return o, i + 1, true
	}
	n, isInt := parseInt(a[i])
	if !isInt {
		x.notInt()
		return o, i, false
	}
	if n < 0 {
		x.errMsg("ERR The MAXLEN argument must be >= 0.")
		return o, i, false
	}
	o.MaxLen = int(min(n, math.MaxInt32))
	return o, i + 1, true
}

func isTrim(s string) bool { return strings.EqualFold(s, "MAXLEN") || strings.EqualFold(s, "MINID") }

// XTRIM key MAXLEN|MINID [=|~] value
func cmdXTrim(x *ctx) {
	if !isTrim(x.args[2]) {
		x.syntaxErr()
		return
	}
	o, next, ok := parseTrim(x, 2)
	if !ok {
		return
	}
	if next != len(x.args) {
		x.syntaxErr()
		return
	}
	n, err := x.s.st.XTrim(x.args[1], o)
	if err != nil {
		x.storeErr(err)
		return
	}
	if n > 0 {
		x.propagateSelf()
	}
	x.integer(int64(n))
}

func cmdXSetID(x *ctx) {
	id, err := store.ParseStreamID(x.args[2], 0)
	if err == nil {
		err = x.s.st.XSetID(x.args[1], id)
	}
	if err != nil {
		x.storeErr(err)
		return
	}
	x.propagateSelf()
	x.ok()
}
