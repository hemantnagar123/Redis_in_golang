package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/persistence"
	"redis-from-scratch-go/internal/store"
)

const (
	rewindSteps   = 240
	rewindMaxRows = 200
	// Changes read per request while searching for a key.
	rewindScan = 300000
	// The copy of the old data is deleted when nobody has used it for this long.
	rewindIdle = time.Minute
)

// rewind shows the data as it was at an earlier moment. It replays the log into a second store, so
// the live data is never touched and clients do not wait.
type rewind struct {
	s  *Server
	tl *persistence.Timeline

	// mu protects the second store below. There is only one, because it can be as big as the data.
	mu sync.Mutex
	// A server that never listens. It only runs the old commands.
	past *Server
	// Everything before this byte of this log file is applied.
	seq   int
	off   int64
	timer *time.Timer
}

func newRewind(s *Server) *rewind {
	r := &rewind{s: s, tl: persistence.NewTimeline(s.aof)}
	r.timer = time.AfterFunc(rewindIdle, func() {
		r.mu.Lock()
		r.past = nil
		r.mu.Unlock()
	})
	return r
}

// seek brings the second store to the state right before byte to. Going forward continues from where
// it is, going back starts again from the beginning of the log file. The caller holds mu.
func (r *rewind) seek(rq context.Context, v persistence.View, seq int, to int64) error {
	r.timer.Reset(rewindIdle)
	if r.past == nil || r.seq != seq || r.off > to {
		cfg := config.Default()
		cfg.AppendOnly = false
		past, err := New(cfg, nil)
		if err != nil {
			return err
		}
		past.loading = true
		// Only the DEL commands in the log remove old keys, not the clock. With the clock at 0 the
		// "time left" of a key is the exact time when it ends.
		past.st.SetClock(func() int64 { return 0 })
		r.past, r.seq, r.off = past, seq, 0
	}
	c := r.past.newDetachedClient()
	n := 0
	err := v.Replay(seq, r.off, to, func(end int64, args []string) bool {
		if n++; n%1024 == 0 && rq.Err() != nil {
			return false
		}
		if len(args) > 0 {
			r.past.safeProcess(&ctx{s: r.past, c: c, args: args, noBlock: true})
			r.past.st.DrainRemoved()
		}
		r.off = end
		return true
	})
	if err == nil {
		err = rq.Err()
	}
	if err == nil {
		// There can be a time line between the last command and to.
		r.off = to
	}
	return err
}

// keysOf returns the keys that a logged command changes.
func keysOf(args []string) []string {
	switch {
	case len(args) < 2:
		return nil
	case strings.EqualFold(args[0], "DEL"):
		return args[1:]
	case strings.EqualFold(args[0], "XGROUP") && len(args) > 2:
		return args[2:3]
	}
	return args[1:2]
}

type changeRow struct {
	Pos  string `json:"pos"`
	Time int64  `json:"time"`
	Name string `json:"name"`
	Key  string `json:"key"`
	Rest string `json:"rest"`
}

func toRow(c persistence.Change, key string) changeRow {
	row := changeRow{Pos: c.Pos.String(), Time: c.Time, Name: strings.ToUpper(c.Args[0])}
	rest := c.Args[1:]
	if row.Name == "XGROUP" && len(rest) > 1 {
		row.Name += " " + strings.ToUpper(rest[0])
		rest = rest[1:]
	}
	if len(rest) > 0 {
		row.Key, rest = rest[0], rest[1:]
	}
	if row.Name == "DEL" && key != "" {
		row.Key, rest = key, nil
	}
	row.Key = truncate(row.Key, 200)
	row.Rest = truncate(joinArgs(rest[:min(len(rest), 40)]), 300)
	return row
}

// point is the moment that the page asks for. Before the first change there is no command, only the
// oldest data that is known.
type point struct {
	view   persistence.View
	change persistence.Change
	start  bool
}

func (p point) pos() string {
	if p.start {
		return "start"
	}
	return p.change.Pos.String()
}

// The file and byte right before and right after the change.
func (p point) bounds() (seq int, before, after int64) {
	return p.change.Pos.Seq, p.change.Pos.Off, p.change.End
}

// point finds the moment from the parameters pos or at.
func (r *rewind) point(v persistence.View, pos, at string) (point, error) {
	p := point{view: v}
	start := func() (point, error) {
		first, ms := v.Start()
		p.start, p.change = true, persistence.Change{Pos: first, End: first.Off, Time: ms}
		return p, nil
	}
	if pos == "start" {
		return start()
	}
	var id persistence.Pos
	if pos != "" {
		var err error
		if id, err = persistence.ParsePos(pos); err != nil {
			return p, err
		}
	} else {
		ms, err := strconv.ParseInt(at, 10, 64)
		if err != nil {
			return p, errors.New("bad time")
		}
		found, ok, err := v.At(ms)
		if err != nil {
			return p, err
		}
		if !ok {
			return start()
		}
		id = found
	}
	c, err := v.Get(id)
	p.change = c
	return p, err
}

// past runs a handler that needs a moment in the past.
func (u *webUI) past(fn func(w http.ResponseWriter, r *http.Request, v persistence.View) error) func(http.ResponseWriter, *http.Request, *uiSession) {
	return func(w http.ResponseWriter, r *http.Request, _ *uiSession) {
		if u.rewind == nil {
			apiError(w, http.StatusNotFound, "The disk log is off, so there is no history.")
			return
		}
		v, err := u.rewind.tl.Update()
		if err == nil {
			err = fn(w, r, v)
		}
		if err != nil && r.Context().Err() == nil {
			apiError(w, http.StatusBadRequest, "Could not read the history: "+err.Error())
		}
	}
}

// history describes the whole timeline. span is how many milliseconds the page shows, 0 means all.
func (u *webUI) history(w http.ResponseWriter, r *http.Request, v persistence.View) error {
	now := time.Now().UnixMilli()
	span, _ := strconv.ParseInt(r.URL.Query().Get("span"), 10, 64)
	first := v.First()
	if first == 0 {
		first = now
	}
	from := now - span
	if span <= 0 {
		from = min(first, now-1000)
	}
	steps, err := v.Activity(from, now, rewindSteps)
	if err != nil {
		return err
	}
	size := int64(0)
	for _, s := range u.s.aof.Segments() {
		size += s.Size
	}
	writeJSON(w, http.StatusOK, map[string]any{"from": from, "to": now, "first": first, "steps": steps,
		"count": v.Count(), "bytes": size})
	return nil
}

// log returns changes, newest first. Without pos or at it returns the newest ones. With older and
// newer it returns the changes around a moment.
func (u *webUI) log(w http.ResponseWriter, r *http.Request, v persistence.View) error {
	q := r.URL.Query()
	num := func(name string) int {
		n, _ := strconv.Atoi(q.Get(name))
		return max(0, min(n, rewindMaxRows))
	}
	key := q.Get("key")
	var match func(args []string) bool
	if key != "" {
		match = func(args []string) bool { return slices.Contains(keysOf(args), key) }
	}
	out := map[string]any{"pos": "", "time": int64(0)}
	end := v.End()
	var rows []persistence.Change
	if q.Get("pos") != "" || q.Get("at") != "" {
		p, err := u.rewind.point(v, q.Get("pos"), q.Get("at"))
		if err != nil {
			return err
		}
		out["pos"], out["time"] = p.pos(), p.change.Time
		end = persistence.Pos{Seq: p.change.Pos.Seq, Off: p.change.End}
		if n := num("newer"); n > 0 {
			if rows, err = v.Newer(end, p.change.Time, n, rewindScan, match); err != nil {
				return err
			}
			slices.Reverse(rows)
		}
	}
	if before := q.Get("before"); before != "" {
		var err error
		if end, err = persistence.ParsePos(before); err != nil {
			return err
		}
	}
	older, next, err := v.Older(end, max(1, num("older")), rewindScan, match)
	if err != nil {
		return err
	}
	list := []changeRow{}
	for _, c := range append(rows, older...) {
		list = append(list, toRow(c, key))
	}
	out["rows"], out["next"] = list, ""
	if next != nil {
		out["next"] = next.String()
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

// then returns the keys as they were right after a change.
func (u *webUI) then(w http.ResponseWriter, r *http.Request, v persistence.View) error {
	q, rw := r.URL.Query(), u.rewind
	p, err := rw.point(v, q.Get("pos"), q.Get("at"))
	if err != nil {
		return err
	}
	rw.mu.Lock()
	defer rw.mu.Unlock()
	seq, _, after := p.bounds()
	if err := rw.seek(r.Context(), v, seq, after); err != nil {
		return err
	}
	list, more := rw.past.st.Browse(q.Get("match"), uiMaxKeys, uiMaxScan)
	writeJSON(w, http.StatusOK, map[string]any{"keys": list, "more": more, "total": rw.past.st.DBSize()})
	return nil
}

// change shows one key right before and right after a change. Without key it is the key that the
// command changed.
func (u *webUI) change(w http.ResponseWriter, r *http.Request, v persistence.View) error {
	q, rw := r.URL.Query(), u.rewind
	p, err := rw.point(v, q.Get("pos"), "")
	if err != nil {
		return err
	}
	key := q.Get("key")
	if key == "" && !p.start {
		if keys := keysOf(p.change.Args); len(keys) > 0 {
			key = keys[0]
		}
	}
	rw.mu.Lock()
	defer rw.mu.Unlock()
	out := map[string]any{"pos": p.pos(), "time": p.change.Time, "key": key, "before": nil, "after": nil}
	if !p.start {
		out["row"] = toRow(p.change, "")
		out["touched"] = slices.Contains(keysOf(p.change.Args), key)
	}
	seq, before, after := p.bounds()
	var rows, jobs [2][][2]string
	for i, to := range []int64{before, after} {
		if err := rw.seek(r.Context(), v, seq, to); err != nil {
			return err
		}
		rows[i], jobs[i] = rw.past.st.Rows(key)
		if d, ok := rw.past.st.Inspect(key, uiMaxRows, uiMaxText); ok {
			out[[]string{"before", "after"}[i]] = d
		}
	}
	out["rows"] = store.Diff(rows[0], rows[1], uiMaxRows, uiMaxText)
	out["jobs"] = store.Diff(jobs[0], jobs[1], uiMaxRows, uiMaxText)
	writeJSON(w, http.StatusOK, out)
	return nil
}

// restore copies one key from the past into the live data. It is a normal transaction, so it is
// logged, sent to the replicas and can be undone in the same way.
func (u *webUI) restore(w http.ResponseWriter, r *http.Request, ses *uiSession) {
	var in struct {
		Pos, Key string
		// Use the value before the change, not after it.
		Before bool
	}
	if !readJSON(w, r, &in) {
		return
	}
	var cmds [][]string
	u.past(func(w http.ResponseWriter, r *http.Request, v persistence.View) error {
		rw := u.rewind
		p, err := rw.point(v, in.Pos, "")
		if err != nil {
			return err
		}
		rw.mu.Lock()
		defer rw.mu.Unlock()
		seq, before, after := p.bounds()
		if in.Before {
			after = before
		}
		if err := rw.seek(r.Context(), v, seq, after); err != nil {
			return err
		}
		rw.past.st.SnapshotKey(in.Key, func(args []string) { cmds = append(cmds, args) })
		if len(cmds) == 0 {
			return errors.New("the key did not exist at this moment")
		}
		return nil
	})(w, r, ses)
	if len(cmds) == 0 {
		return
	}
	note := "Restored."
	// A time limit that is over would delete the key again at once.
	if last := cmds[len(cmds)-1]; last[0] == "PEXPIREAT" {
		if ms, _ := strconv.ParseInt(last[2], 10, 64); ms <= time.Now().UnixMilli() {
			cmds = cmds[:len(cmds)-1]
			note = "Restored without its time limit, because that time is over."
		}
	}
	if msg := u.s.runTogether(ses.c, append([][]string{{"DEL", in.Key}}, cmds...)); msg != "" {
		apiError(w, http.StatusBadRequest, msg)
		return
	}
	if err := u.s.afterBatch(); err != nil {
		apiError(w, http.StatusInternalServerError, "The write could not be saved to disk.")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"note": note})
}

// runTogether runs commands as one transaction with the rights of a client. It returns the first
// error, and then nothing was changed.
func (s *Server) runTogether(as *Client, cmds [][]string) string {
	c := &Client{s: s, id: as.id, addr: as.addr, user: as.user, authed: true, done: make(chan struct{})}
	s.mu.Lock()
	defer s.mu.Unlock()
	run := func(args ...string) string {
		x := &ctx{s: s, c: c, args: args, noBlock: true}
		s.safeProcess(x)
		return string(x.out)
	}
	run("MULTI")
	for _, cmd := range cmds {
		if out := run(cmd...); strings.HasPrefix(out, "-") {
			run("DISCARD")
			return strings.TrimSpace(out[1:])
		}
	}
	if out := run("EXEC"); !strings.HasPrefix(out, "*") {
		return strings.TrimSpace(strings.TrimPrefix(out, "-"))
	}
	return ""
}
