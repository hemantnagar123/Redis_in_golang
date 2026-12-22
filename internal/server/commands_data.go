package server

import (
	"math"
	"slices"
	"strconv"
	"strings"

	"redis-from-scratch-go/internal/store"
)

func storeSetOpts(abs int64, keep, nx, xx bool) store.SetOpts {
	return store.SetOpts{ExpireAt: abs, KeepTTL: keep, NX: nx, XX: xx}
}

func init() {
	register("XADD", -5, fWrite, cmdXAdd)
	register("XRANGE", -4, 0, cmdXRange)
	register("XLEN", 2, 0, cmdXLen)
	register("XREAD", -4, 0, cmdXRead)
	register("ZADD", -4, fWrite, cmdZAdd)
	register("ZSCORE", 3, 0, cmdZScore)
	register("ZRANGE", -4, 0, cmdZRange)
	register("ZREM", -3, fWrite, cmdZRem)
	register("ZCARD", 2, 0, cmdZCard)
	register("ZRANK", 3, 0, cmdZRank)
	register("GEOADD", -5, fWrite, cmdGeoAdd)
	register("GEOPOS", -3, 0, cmdGeoPos)
	register("GEODIST", -4, 0, cmdGeoDist)
	register("GEOSEARCH", -7, 0, cmdGeoSearch)
}

// XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] value] id|* field value [field value ...]
func cmdXAdd(x *ctx) {
	a, st := x.args, x.s.st
	var trim *store.TrimOpts
	noCreate := false
	i := 2
	for ; i < len(a); i++ {
		if strings.EqualFold(a[i], "NOMKSTREAM") {
			noCreate = true
		} else if isTrim(a[i]) {
			o, next, ok := parseTrim(x, i)
			if !ok {
				return
			}
			trim, i = &o, next-1
		} else {
			break
		}
	}
	if n := len(a) - i - 1; n < 2 || n%2 != 0 {
		x.errMsg("ERR wrong number of arguments for 'xadd' command")
		return
	}
	if noCreate && st.Exists(a[1:2]) == 0 {
		x.nullBulk()
		return
	}
	id, err := st.XAdd(a[1], a[i], a[i+1:])
	if err != nil {
		x.storeErr(err)
		return
	}
	if trim != nil {
		_, _ = st.XTrim(a[1], *trim)
	}
	x.bulk(id.String())
	// Log the real ID, not "*", so a replay creates the same entry.
	logged := slices.Clone(a)
	logged[i] = id.String()
	x.propagate(logged...)
	x.s.signalKey(a[1])
}

func appendEntries(x *ctx, es []store.StreamEntry) {
	x.arrayLen(len(es))
	for _, e := range es {
		x.arrayLen(2)
		x.bulk(e.ID.String())
		x.bulkArray(e.Fields)
	}
}

func cmdXRange(x *ctx) {
	a := x.args
	count := 0
	if len(a) == 6 && strings.EqualFold(a[4], "COUNT") {
		n, ok := parseInt(a[5])
		if !ok || n < 0 || n > math.MaxInt32 {
			x.notInt()
			return
		}
		count = int(n)
	} else if len(a) != 4 {
		x.syntaxErr()
		return
	}
	es, err := x.s.st.XRange(a[1], a[2], a[3], count)
	if err != nil {
		x.storeErr(err)
		return
	}
	appendEntries(x, es)
}

func cmdXLen(x *ctx) {
	n, err := x.s.st.XLen(x.args[1])
	if err != nil {
		x.storeErr(err)
		return
	}
	x.integer(int64(n))
}

type readOpts struct {
	count   int
	block   bool
	blockMs int64
	noAck   bool
	// Every key has the ID at the same position. They point into the arguments of the command.
	keys, ids []string
}

// Reads the options of XREAD and XREADGROUP, starting at argument i. Returns false after an error
// reply.
func parseRead(x *ctx, i int, group bool) (o readOpts, ok bool) {
	a := x.args
	for ; i < len(a); i++ {
		opt := strings.ToUpper(a[i])
		if opt == "STREAMS" {
			break
		}
		if opt == "NOACK" && group {
			o.noAck = true
			continue
		}
		if (opt != "COUNT" && opt != "BLOCK") || i+1 >= len(a) {
			x.syntaxErr()
			return o, false
		}
		i++
		n, isInt := parseInt(a[i])
		if opt == "BLOCK" {
			if !isInt || n < 0 {
				x.errMsg("ERR timeout is not an integer or out of range")
				return o, false
			}
			o.blockMs, o.block = n, true
			continue
		}
		if !isInt || n < 0 || n > math.MaxInt32 {
			x.notInt()
			return o, false
		}
		o.count = int(n)
	}
	if i >= len(a) {
		x.syntaxErr()
		return o, false
	}
	rest := a[i+1:]
	if len(rest) == 0 || len(rest)%2 != 0 {
		x.errf("ERR Unbalanced '%s' list of streams: for each stream key an ID must be specified.", strings.ToLower(a[0]))
		return o, false
	}
	o.keys, o.ids = rest[:len(rest)/2], rest[len(rest)/2:]
	return o, true
}

// XREAD [COUNT n] [BLOCK ms] STREAMS key... id...
func cmdXRead(x *ctx) {
	o, ok := parseRead(x, 1, false)
	if !ok {
		return
	}
	keys, count := o.keys, o.count
	for j := range o.ids {
		// "$" means only new entries. Replace it with the current last ID, so a retry after waking up uses
		// the same ID.
		if o.ids[j] == "$" {
			last, err := x.s.st.XLastID(keys[j])
			if err != nil {
				x.storeErr(err)
				return
			}
			o.ids[j] = last.String()
		}
	}
	ids, err := parseIDs(o.ids)
	if err != nil {
		x.storeErr(err)
		return
	}
	type result struct {
		key     string
		entries []store.StreamEntry
	}
	var results []result
	for j, k := range keys {
		es, err := x.s.st.XRead(k, ids[j], count)
		if err != nil {
			x.storeErr(err)
			return
		}
		if len(es) > 0 {
			results = append(results, result{k, es})
		}
	}
	if len(results) == 0 {
		if o.block && !x.timedOut && !x.noBlock {
			x.block = &blockReq{keys: keys, timeout: millis(o.blockMs)}
			return
		}
		x.nullArray()
		return
	}
	x.arrayLen(len(results))
	for _, r := range results {
		x.arrayLen(2)
		x.bulk(r.key)
		appendEntries(x, r.entries)
	}
}

func fmtScore(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "inf"
	case math.IsInf(f, -1):
		return "-inf"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func parseScore(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	return f, err == nil && !math.IsNaN(f)
}

func cmdZAdd(x *ctx) {
	a := x.args
	if (len(a)-2)%2 != 0 {
		x.syntaxErr()
		return
	}
	items := make([]store.ZItem, 0, (len(a)-2)/2)
	for i := 2; i < len(a); i += 2 {
		sc, ok := parseScore(a[i])
		if !ok {
			x.errMsg("ERR value is not a valid float")
			return
		}
		items = append(items, store.ZItem{Member: a[i+1], Score: sc})
	}
	n, err := x.s.st.ZAdd(a[1], items)
	if err != nil {
		x.storeErr(err)
		return
	}
	x.integer(int64(n))
	x.propagateSelf()
}

func cmdZScore(x *ctx) {
	sc, ok, err := x.s.st.ZScore(x.args[1], x.args[2])
	switch {
	case err != nil:
		x.storeErr(err)
	case !ok:
		x.nullBulk()
	default:
		x.bulk(fmtScore(sc))
	}
}

func cmdZRange(x *ctx) {
	a := x.args
	withScores := false
	if len(a) == 5 && strings.EqualFold(a[4], "WITHSCORES") {
		withScores = true
	} else if len(a) != 4 {
		x.syntaxErr()
		return
	}
	start, ok1 := parseInt(a[2])
	stop, ok2 := parseInt(a[3])
	if !ok1 || !ok2 {
		x.notInt()
		return
	}
	items, err := x.s.st.ZRange(a[1], clampInt(start), clampInt(stop))
	if err != nil {
		x.storeErr(err)
		return
	}
	if withScores {
		x.arrayLen(len(items) * 2)
	} else {
		x.arrayLen(len(items))
	}
	for _, it := range items {
		x.bulk(it.Member)
		if withScores {
			x.bulk(fmtScore(it.Score))
		}
	}
}

func cmdZRem(x *ctx) {
	n, err := x.s.st.ZRem(x.args[1], x.args[2:])
	if err != nil {
		x.storeErr(err)
		return
	}
	x.integer(int64(n))
	if n > 0 {
		x.propagateSelf()
	}
}

func cmdZCard(x *ctx) {
	n, err := x.s.st.ZCard(x.args[1])
	if err != nil {
		x.storeErr(err)
		return
	}
	x.integer(int64(n))
}

func cmdZRank(x *ctx) {
	r, ok, err := x.s.st.ZRank(x.args[1], x.args[2])
	switch {
	case err != nil:
		x.storeErr(err)
	case !ok:
		x.nullBulk()
	default:
		x.integer(int64(r))
	}
}

func cmdGeoAdd(x *ctx) {
	a := x.args
	if (len(a)-2)%3 != 0 {
		x.syntaxErr()
		return
	}
	items := make([]store.GeoItem, 0, (len(a)-2)/3)
	for i := 2; i < len(a); i += 3 {
		lon, e1 := strconv.ParseFloat(a[i], 64)
		lat, e2 := strconv.ParseFloat(a[i+1], 64)
		if e1 != nil || e2 != nil {
			x.errMsg("ERR value is not a valid float")
			return
		}
		items = append(items, store.GeoItem{Lon: lon, Lat: lat, Member: a[i+2]})
	}
	n, err := x.s.st.GeoAdd(a[1], items)
	if err != nil {
		x.storeErr(err)
		return
	}
	x.integer(int64(n))
	x.propagateSelf()
}

func fmtCoord(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

func cmdGeoPos(x *ctx) {
	pts, err := x.s.st.GeoPos(x.args[1], x.args[2:])
	if err != nil {
		x.storeErr(err)
		return
	}
	x.arrayLen(len(pts))
	for _, p := range pts {
		if p == nil {
			x.nullArray()
			continue
		}
		x.arrayLen(2)
		x.bulk(fmtCoord(p.Lon))
		x.bulk(fmtCoord(p.Lat))
	}
}

func unitMeters(u string) (float64, bool) {
	switch strings.ToLower(u) {
	case "m":
		return 1, true
	case "km":
		return 1000, true
	case "mi":
		return 1609.34, true
	case "ft":
		return 0.3048, true
	}
	return 0, false
}

func cmdGeoDist(x *ctx) {
	a := x.args
	unit := 1.0
	if len(a) == 5 {
		u, ok := unitMeters(a[4])
		if !ok {
			x.errMsg("ERR unsupported unit provided. please use M, KM, FT, MI")
			return
		}
		unit = u
	} else if len(a) != 4 {
		x.syntaxErr()
		return
	}
	pts, err := x.s.st.GeoPos(a[1], a[2:4])
	if err != nil {
		x.storeErr(err)
		return
	}
	if pts[0] == nil || pts[1] == nil {
		x.nullBulk()
		return
	}
	x.bulk(strconv.FormatFloat(store.GeoDistance(*pts[0], *pts[1])/unit, 'f', 4, 64))
}

// GEOSEARCH key FROMLONLAT lon lat | FROMMEMBER m BYRADIUS r unit [ASC|DESC] [COUNT n] [WITHDIST]
func cmdGeoSearch(x *ctx) {
	a := x.args
	var (
		centre              store.GeoPoint
		radius              float64
		haveCentre, haveRad bool
		withDist, desc      bool
		count               int
		unit                = 1.0
	)
	for i := 2; i < len(a); i++ {
		switch strings.ToUpper(a[i]) {
		case "FROMLONLAT":
			if i+2 >= len(a) {
				x.syntaxErr()
				return
			}
			lon, e1 := strconv.ParseFloat(a[i+1], 64)
			lat, e2 := strconv.ParseFloat(a[i+2], 64)
			if e1 != nil || e2 != nil {
				x.errMsg("ERR value is not a valid float")
				return
			}
			centre, haveCentre = store.GeoPoint{Lon: lon, Lat: lat}, true
			i += 2
		case "FROMMEMBER":
			if i+1 >= len(a) {
				x.syntaxErr()
				return
			}
			pts, err := x.s.st.GeoPos(a[1], a[i+1:i+2])
			if err != nil {
				x.storeErr(err)
				return
			}
			if pts[0] == nil {
				x.errMsg("ERR could not decode requested zset member")
				return
			}
			centre, haveCentre = *pts[0], true
			i++
		case "BYRADIUS":
			if i+2 >= len(a) {
				x.syntaxErr()
				return
			}
			r, err := strconv.ParseFloat(a[i+1], 64)
			u, ok := unitMeters(a[i+2])
			if err != nil || r < 0 || !ok {
				x.errMsg("ERR need numeric radius and a valid unit (m|km|ft|mi)")
				return
			}
			radius, unit, haveRad = r*u, u, true
			i += 2
		case "ASC":
			desc = false
		case "DESC":
			desc = true
		case "WITHDIST":
			withDist = true
		case "COUNT":
			if i+1 >= len(a) {
				x.syntaxErr()
				return
			}
			n, ok := parseInt(a[i+1])
			if !ok || n <= 0 || n > math.MaxInt32 {
				x.errMsg("ERR COUNT must be > 0")
				return
			}
			count = int(n)
			i++
		default:
			x.syntaxErr()
			return
		}
	}
	if !haveCentre || !haveRad {
		x.errMsg("ERR exactly one of FROMMEMBER or FROMLONLAT and BYRADIUS must be provided")
		return
	}
	hits, err := x.s.st.GeoSearchRadius(a[1], centre, radius)
	if err != nil {
		x.storeErr(err)
		return
	}
	if desc {
		for i, j := 0, len(hits)-1; i < j; i, j = i+1, j-1 {
			hits[i], hits[j] = hits[j], hits[i]
		}
	}
	if count > 0 && len(hits) > count {
		hits = hits[:count]
	}
	x.arrayLen(len(hits))
	for _, h := range hits {
		if withDist {
			x.arrayLen(2)
			x.bulk(h.Member)
			x.bulk(strconv.FormatFloat(h.Dist/unit, 'f', 4, 64))
		} else {
			x.bulk(h.Member)
		}
	}
}
