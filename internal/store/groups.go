package store

import (
	"errors"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
)

var (
	ErrNoGroup     = errors.New("NOGROUP No such key or consumer group")
	ErrGroupExists = errors.New("BUSYGROUP Consumer Group name already exists")
	ErrNoStream    = errors.New("ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.")
	ErrNoKey       = errors.New("ERR no such key")
	ErrSetIDSmall  = errors.New("ERR The ID specified in XSETID is smaller than the target stream top item")
)

// Estimated memory of one unconfirmed job, and of one group or consumer without its name.
const (
	pendingSize = 80
	groupSize   = 96
)

// Pending is a job that was given to a consumer but is not confirmed yet.
type Pending struct {
	ID       StreamID
	Consumer string
	// When it was given out, in unix milliseconds.
	At int64
	// How many times it was given out.
	Tries int64
}

// Job is a pending job with its data. Gone is true if the entry was deleted from the stream.
type Job struct {
	Pending
	Fields []string
	Gone   bool
}

// A group of consumers that share the entries of a stream, so that each entry goes to one of them.
type group struct {
	// The last entry that was given out. Everything after it is still waiting.
	last StreamID
	// Sorted by ID.
	pending []*Pending
	// Name and the last time the consumer was seen.
	consumers map[string]int64
}

func (g *group) bytes(name string) int64 {
	n := groupSize + int64(len(name)) + pendingSize*int64(len(g.pending))
	for c := range g.consumers {
		n += groupSize + int64(len(c))
	}
	return n
}

// Position of the first pending job with an ID >= id.
func (g *group) firstAtOrAfter(id StreamID) int {
	return sort.Search(len(g.pending), func(i int) bool { return !g.pending[i].ID.Less(id) })
}

func (g *group) find(id StreamID) (int, *Pending) {
	i := g.firstAtOrAfter(id)
	if i < len(g.pending) && g.pending[i].ID == id {
		return i, g.pending[i]
	}
	return i, nil
}

// Gives a job to a consumer. A job that is already pending changes its owner.
func (g *group) give(p Pending) {
	i, old := g.find(p.ID)
	if old != nil {
		*old = p
		return
	}
	g.pending = slices.Insert(g.pending, i, &p)
}

// Removes one item by moving the shorter side. Jobs are mostly removed near the front, so this is
// fast for long queues too.
func removeAt[T any](list []T, i int) []T {
	var zero T
	if i < len(list)/2 {
		copy(list[1:i+1], list[:i])
		list[0] = zero
		return list[1:]
	}
	copy(list[i:], list[i+1:])
	list[len(list)-1] = zero
	return list[:len(list)-1]
}

func (st *streamVal) fields(id StreamID) ([]string, bool) {
	i := st.firstAtOrAfter(id)
	if i < len(st.entries) && st.entries[i].ID == id {
		return st.entries[i].Fields, true
	}
	return nil, false
}

func (s *Store) getGroup(key, name string) (*streamVal, *entry, *group, error) {
	st, e, err := s.getStream(key, true)
	if err != nil {
		return nil, nil, nil, err
	}
	if st == nil || st.groups[name] == nil {
		return nil, nil, nil, ErrNoGroup
	}
	return st, e, st.groups[name], nil
}

// "$" is the last ID of the stream.
func (st *streamVal) groupStart(id string) (StreamID, error) {
	if id == "$" {
		return st.last, nil
	}
	return ParseStreamID(id, 0)
}

// XGroupCreate returns the ID after which the group starts. mkstream creates a missing stream.
func (s *Store) XGroupCreate(key, name, id string, mkstream bool) (StreamID, error) {
	st, e, err := s.getStream(key, true)
	if err != nil {
		return StreamID{}, err
	}
	create := st == nil
	if create {
		if !mkstream {
			return StreamID{}, ErrNoStream
		}
		st = &streamVal{}
	}
	start, err := st.groupStart(id)
	if err != nil {
		return start, err
	}
	if st.groups[name] != nil {
		return start, ErrGroupExists
	}
	if st.groups == nil {
		st.groups = make(map[string]*group)
	}
	st.groups[name] = &group{last: start, consumers: make(map[string]int64)}
	if create {
		s.newEntry(key, st, 0)
	} else {
		s.touched(key, e)
	}
	return start, nil
}

func (s *Store) XGroupSetID(key, name, id string) (StreamID, error) {
	st, e, g, err := s.getGroup(key, name)
	if err != nil {
		return StreamID{}, err
	}
	start, err := st.groupStart(id)
	if err != nil {
		return start, err
	}
	g.last = start
	s.touched(key, e)
	return start, nil
}

func (s *Store) XGroupDestroy(key, name string) (bool, error) {
	st, e, _, err := s.getGroup(key, name)
	if err == ErrNoGroup {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	delete(st.groups, name)
	s.touched(key, e)
	return true, nil
}

// XGroupConsumer adds a consumer if it is new, and remembers that it was seen now.
func (s *Store) XGroupConsumer(key, name, consumer string) (created bool, err error) {
	_, e, g, err := s.getGroup(key, name)
	if err != nil {
		return false, err
	}
	_, known := g.consumers[consumer]
	g.consumers[consumer] = s.nowFn()
	if !known {
		s.touched(key, e)
	}
	return !known, nil
}

// XGroupDelConsumer also drops the jobs of this consumer and returns how many there were.
func (s *Store) XGroupDelConsumer(key, name, consumer string) (dropped int, existed bool, err error) {
	_, e, g, err := s.getGroup(key, name)
	if err != nil {
		return 0, false, err
	}
	if _, existed = g.consumers[consumer]; !existed {
		return 0, false, nil
	}
	before := len(g.pending)
	g.pending = slices.DeleteFunc(g.pending, func(p *Pending) bool { return p.Consumer == consumer })
	delete(g.consumers, consumer)
	s.touched(key, e)
	return before - len(g.pending), true, nil
}

// XReadNew gives the next waiting entries to a consumer. With noAck they count as done at once.
func (s *Store) XReadNew(key, name, consumer string, count int, noAck bool) ([]Job, error) {
	st, e, g, err := s.getGroup(key, name)
	if err != nil {
		return nil, err
	}
	entries := st.after(g.last, count)
	if len(entries) == 0 {
		return nil, nil
	}
	jobs := make([]Job, len(entries))
	for i, en := range entries {
		p := Pending{ID: en.ID, Consumer: consumer, At: s.nowFn(), Tries: 1}
		jobs[i] = Job{Pending: p, Fields: en.Fields}
		if !noAck {
			g.give(p)
		}
	}
	g.last = entries[len(entries)-1].ID
	s.touched(key, e)
	return jobs, nil
}

// XReadOwn returns the unconfirmed jobs of one consumer with an ID greater than after. A worker uses
// it after a restart. It counts as a new try, so that no other worker takes the jobs right away.
func (s *Store) XReadOwn(key, name, consumer string, after StreamID, count int) ([]Job, error) {
	st, e, g, err := s.getGroup(key, name)
	if err != nil {
		return nil, err
	}
	var jobs []Job
	for _, p := range g.pending[g.firstAtOrAfter(after):] {
		if p.ID == after || p.Consumer != consumer {
			continue
		}
		if count > 0 && len(jobs) >= count {
			break
		}
		fields, ok := st.fields(p.ID)
		if ok {
			p.At = s.nowFn()
			p.Tries++
		}
		jobs = append(jobs, Job{Pending: *p, Fields: fields, Gone: !ok})
	}
	if len(jobs) > 0 {
		s.touched(key, e)
	}
	return jobs, nil
}

// XAck confirms jobs and returns how many were pending.
func (s *Store) XAck(key, name string, ids []StreamID) (int, error) {
	_, e, g, err := s.getGroup(key, name)
	if err == ErrNoGroup {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	n := 0
	for _, id := range ids {
		if i, p := g.find(id); p != nil {
			g.pending = removeAt(g.pending, i)
			n++
		}
	}
	if n > 0 {
		s.touched(key, e)
	}
	return n, nil
}

// ClaimOpts are the options of XCLAIM. At and Tries are -1 if they are not set.
type ClaimOpts struct {
	MinIdle, At, Tries int64
	// Also take entries that are not pending.
	Force bool
	// Only the ID is wanted, so this does not count as a try.
	JustID bool
	Last   StreamID
}

// Changes the owner of a job.
func (p *Pending) claim(consumer string, now int64, o ClaimOpts) {
	p.Consumer, p.At = consumer, now
	if o.At >= 0 {
		p.At = o.At
	}
	if o.Tries >= 0 {
		p.Tries = o.Tries
	} else if !o.JustID {
		p.Tries++
	}
}

// XClaim moves jobs to another consumer if nobody worked on them for MinIdle milliseconds. gone
// contains jobs whose entry was deleted. They are removed from the group.
func (s *Store) XClaim(key, name, consumer string, ids []StreamID, o ClaimOpts) (jobs []Job, gone []StreamID, err error) {
	st, e, g, err := s.getGroup(key, name)
	if err != nil {
		return nil, nil, err
	}
	now := s.nowFn()
	if !s.applying {
		o.At = min(o.At, now)
	}
	moved := g.last.Less(o.Last)
	if moved {
		g.last = o.Last
	}
	for _, id := range ids {
		i, p := g.find(id)
		fields, ok := st.fields(id)
		// The log and the master are always right, even if the entry is already deleted.
		if !ok && !s.applying {
			if p != nil {
				g.pending = removeAt(g.pending, i)
				gone = append(gone, id)
			}
			continue
		}
		if p == nil {
			if !o.Force {
				continue
			}
			g.give(Pending{ID: id})
			_, p = g.find(id)
		} else if o.MinIdle > 0 && now-p.At < o.MinIdle {
			continue
		}
		p.claim(consumer, now, o)
		jobs = append(jobs, Job{Pending: *p, Fields: fields})
	}
	if moved || len(jobs)+len(gone) > 0 {
		s.touched(key, e)
	}
	return jobs, gone, nil
}

// XAutoClaim looks for jobs that nobody confirmed for minIdle milliseconds and gives them to
// consumer. next is where the following call should start, or 0-0 at the end.
func (s *Store) XAutoClaim(key, name, consumer string, start StreamID, count int, o ClaimOpts) (next StreamID, jobs []Job, gone []StreamID, err error) {
	st, e, g, err := s.getGroup(key, name)
	if err != nil {
		return next, nil, nil, err
	}
	now := s.nowFn()
	i := g.firstAtOrAfter(start)
	// The limit stops a call that finds nothing from holding the lock for long.
	for looked := 0; i < len(g.pending) && looked < count*10 && len(jobs)+len(gone) < count; looked++ {
		p := g.pending[i]
		if now-p.At < o.MinIdle {
			i++
			continue
		}
		fields, ok := st.fields(p.ID)
		if !ok {
			gone = append(gone, p.ID)
			g.pending = removeAt(g.pending, i)
			continue
		}
		p.claim(consumer, now, o)
		jobs = append(jobs, Job{Pending: *p, Fields: fields})
		i++
	}
	next = StreamID{}
	if i < len(g.pending) {
		next = g.pending[i].ID
	}
	if len(jobs)+len(gone) > 0 {
		s.touched(key, e)
	}
	return next, jobs, gone, nil
}

// XPending lists unconfirmed jobs. An empty consumer means all of them.
func (s *Store) XPending(key, name, consumer, start, end string, minIdle int64, count int) ([]Pending, error) {
	_, _, g, err := s.getGroup(key, name)
	if err != nil {
		return nil, err
	}
	lo, hi, err := parseRange(start, end)
	if err != nil {
		return nil, err
	}
	var out []Pending
	for _, p := range g.pending[g.firstAtOrAfter(lo):] {
		if hi.Less(p.ID) || len(out) >= count {
			break
		}
		if (consumer == "" || p.Consumer == consumer) && s.nowFn()-p.At >= minIdle {
			out = append(out, *p)
		}
	}
	return out, nil
}

// XClaimLog returns the commands that put these jobs into the group again. Jobs with the same owner,
// time and number of tries share one command.
func (s *Store) XClaimLog(key, name string, jobs []Pending) [][]string {
	_, _, g, err := s.getGroup(key, name)
	if err != nil {
		return nil
	}
	return claimLog(key, name, g.last, jobs)
}

func claimLog(key, name string, last StreamID, jobs []Pending) (cmds [][]string) {
	for i := 0; i < len(jobs); {
		p := jobs[i]
		cmd := []string{"XCLAIM", key, name, p.Consumer, "0"}
		for n := 0; n < snapshotChunk && i < len(jobs); n++ {
			q := jobs[i]
			if q.Consumer != p.Consumer || q.At != p.At || q.Tries != p.Tries {
				break
			}
			cmd = append(cmd, q.ID.String())
			i++
		}
		cmds = append(cmds, append(cmd, "TIME", strconv.FormatInt(p.At, 10), "RETRYCOUNT",
			strconv.FormatInt(p.Tries, 10), "FORCE", "JUSTID", "LASTID", last.String()))
	}
	return cmds
}

// Produces the commands that rebuild the groups of a stream.
func snapshotGroups(key string, st *streamVal, emit func(args []string)) {
	for name, g := range st.groups {
		emit([]string{"XGROUP", "CREATE", key, name, g.last.String()})
		for c := range g.consumers {
			emit([]string{"XGROUP", "CREATECONSUMER", key, name, c})
		}
		jobs := make([]Pending, len(g.pending))
		for i, p := range g.pending {
			jobs[i] = *p
		}
		for _, cmd := range claimLog(key, name, g.last, jobs) {
			emit(cmd)
		}
	}
}

// XDel deletes entries and returns how many there were.
func (s *Store) XDel(key string, ids []StreamID) (int, error) {
	st, e, err := s.getStream(key, true)
	if err != nil || st == nil {
		return 0, err
	}
	n := 0
	for _, id := range ids {
		i := st.firstAtOrAfter(id)
		if i < len(st.entries) && st.entries[i].ID == id {
			st.bytes -= entrySize(st.entries[i].Fields)
			st.entries = removeAt(st.entries, i)
			n++
		}
	}
	if n > 0 {
		s.touched(key, e)
	}
	return n, nil
}

// TrimOpts say which old entries to delete: all but the newest MaxLen, or all before MinID.
type TrimOpts struct {
	ByID   bool
	MaxLen int
	MinID  StreamID
}

func (s *Store) XTrim(key string, o TrimOpts) (int, error) {
	st, e, err := s.getStream(key, true)
	if err != nil || st == nil {
		return 0, err
	}
	n := max(0, len(st.entries)-o.MaxLen)
	if o.ByID {
		n = st.firstAtOrAfter(o.MinID)
	}
	if n == 0 {
		return 0, nil
	}
	for i := range st.entries[:n] {
		st.bytes -= entrySize(st.entries[i].Fields)
		st.entries[i] = StreamEntry{}
	}
	st.entries = st.entries[n:]
	s.touched(key, e)
	return n, nil
}

// XSetID changes the last ID of a stream. The next entry gets a greater one.
func (s *Store) XSetID(key string, id StreamID) error {
	st, e, err := s.getStream(key, true)
	if err != nil {
		return err
	}
	if st == nil {
		return ErrNoKey
	}
	if n := len(st.entries); n > 0 && id.Less(st.entries[n-1].ID) {
		return ErrSetIDSmall
	}
	st.last = id
	s.touched(key, e)
	return nil
}

// Reads a range like "- +". "(" in front of an ID leaves out the ID itself.
func parseRange(start, end string) (lo, hi StreamID, err error) {
	hi = StreamID{Ms: math.MaxUint64, Seq: math.MaxUint64}
	if start != "-" {
		id, open := strings.CutPrefix(start, "(")
		if lo, err = ParseStreamID(id, 0); err != nil {
			return lo, hi, err
		}
		if open {
			if lo == (StreamID{Ms: math.MaxUint64, Seq: math.MaxUint64}) {
				return lo, hi, errors.New("ERR invalid start ID for the interval")
			}
			if lo.Seq++; lo.Seq == 0 {
				lo.Ms++
			}
		}
	}
	if end != "+" {
		id, open := strings.CutPrefix(end, "(")
		if hi, err = ParseStreamID(id, math.MaxUint64); err != nil {
			return lo, hi, err
		}
		if open {
			if hi == (StreamID{}) {
				return lo, hi, errors.New("ERR invalid end ID for the interval")
			}
			if hi.Seq == 0 {
				hi.Ms--
			}
			hi.Seq--
		}
	}
	return lo, hi, nil
}

// GroupInfo describes a group for XINFO, XPENDING and the web page.
type GroupInfo struct {
	Name string   `json:"name"`
	Last StreamID `json:"-"`
	// Entries that were not given out yet.
	Waiting   int            `json:"waiting"`
	Pending   int            `json:"pending"`
	Consumers []ConsumerInfo `json:"consumers"`
}

type ConsumerInfo struct {
	Name    string `json:"name"`
	Pending int    `json:"pending"`
	Seen    int64  `json:"seen"`
}

func (st *streamVal) groupInfo() []GroupInfo {
	out := make([]GroupInfo, 0, len(st.groups))
	for name, g := range st.groups {
		in := GroupInfo{Name: name, Last: g.last, Waiting: len(st.after(g.last, 0)), Pending: len(g.pending)}
		jobs := map[string]int{}
		for _, p := range g.pending {
			jobs[p.Consumer]++
		}
		in.Consumers = make([]ConsumerInfo, 0, len(g.consumers))
		for c, seen := range g.consumers {
			in.Consumers = append(in.Consumers, ConsumerInfo{Name: c, Pending: jobs[c], Seen: seen})
		}
		sort.Slice(in.Consumers, func(i, j int) bool { return in.Consumers[i].Name < in.Consumers[j].Name })
		out = append(out, in)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// XGroups returns all groups of a stream, sorted by name.
func (s *Store) XGroups(key string) ([]GroupInfo, error) {
	st, _, err := s.getStream(key, true)
	if err != nil {
		return nil, err
	}
	if st == nil {
		return nil, ErrNoKey
	}
	return st.groupInfo(), nil
}
