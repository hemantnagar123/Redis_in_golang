package persistence

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Every so many changes the timeline remembers a position, so it does not have to read a file from
// the start to find something.
const markEvery = 256

// Pos is the place of one change: the log file and the byte where the command starts.
type Pos struct {
	Seq int
	Off int64
}

func (p Pos) String() string { return fmt.Sprintf("%d-%d", p.Seq, p.Off) }

func ParsePos(s string) (Pos, error) {
	a, b, ok := strings.Cut(s, "-")
	seq, err1 := strconv.Atoi(a)
	off, err2 := strconv.ParseInt(b, 10, 64)
	if !ok || err1 != nil || err2 != nil || off < 0 {
		return Pos{}, errors.New("bad position")
	}
	return Pos{Seq: seq, Off: off}, nil
}

// Change is one write command from the past.
type Change struct {
	Pos  Pos
	End  int64
	Time int64
	Args []string
}

type mark struct {
	off, time, n int64
}

// What is known about one log file.
type segIndex struct {
	seq int
	// The changes start here. Before it is the full copy of the data.
	base, baseTime int64
	// Position, time and number of changes after the last complete command.
	end, endTime, count int64
	marks               []mark
}

// Timeline finds changes in the log files by time or position.
type Timeline struct {
	a    *AOF
	mu   sync.Mutex
	segs []*segIndex
}

func NewTimeline(a *AOF) *Timeline { return &Timeline{a: a} }

// MULTI and EXEC are only in the log to keep a transaction together. They change nothing.
func isTx(c LogCmd) bool { return len(c.Args[0]) <= 5 && (c.Args[0] == "MULTI" || c.Args[0] == "EXEC") }

// Update reads what was added to the log since the last call. The result does not change later, so it
// can be used without a lock.
func (t *Timeline) Update() (View, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var segs []*segIndex
	for _, s := range t.a.Segments() {
		i := slices.IndexFunc(t.segs, func(x *segIndex) bool { return x.seq == s.Seq })
		x := &segIndex{seq: s.Seq}
		if i >= 0 {
			x = t.segs[i]
		}
		err := t.a.hist.Scan(s.Seq, x.end, s.Size, x.endTime, NameOnly, func(c LogCmd) bool {
			x.end, x.endTime = c.End, c.Time
			if c.Base {
				x.base, x.baseTime, x.count, x.marks = c.End, c.Time, 0, nil
				return true
			}
			if isTx(c) {
				return true
			}
			if x.count%markEvery == 0 {
				x.marks = append(x.marks, mark{c.Off, c.Time, x.count})
			}
			x.count++
			return true
		})
		if err == ErrGone {
			continue
		}
		if err != nil {
			return View{}, err
		}
		segs = append(segs, x)
	}
	t.segs = segs
	v := View{h: t.a.hist}
	for _, x := range segs {
		v.segs = append(v.segs, *x)
	}
	return v, nil
}

// View is the timeline at one moment.
type View struct {
	h    *History
	segs []segIndex
}

func (v View) seg(seq int) int {
	return slices.IndexFunc(v.segs, func(s segIndex) bool { return s.seq == seq })
}

// Start is the oldest moment that can still be rebuilt.
func (v View) Start() (p Pos, ms int64) {
	return Pos{v.segs[0].seq, v.segs[0].base}, v.segs[0].baseTime
}

// End is the position after the newest change.
func (v View) End() Pos {
	s := v.segs[len(v.segs)-1]
	return Pos{s.seq, s.end}
}

func (v View) Count() (n int64) {
	for _, s := range v.segs {
		n += s.count
	}
	return n
}

// First is the oldest known time, or 0.
func (v View) First() int64 {
	for _, s := range v.segs {
		if s.baseTime > 0 {
			return s.baseTime
		}
		for _, m := range s.marks {
			if m.time > 0 {
				return m.time
			}
		}
	}
	return 0
}

// Get reads the change at p with all of its arguments.
func (v View) Get(p Pos) (Change, error) {
	i := v.seg(p.Seq)
	if i < 0 {
		return Change{}, ErrGone
	}
	s := v.segs[i]
	if p.Off < s.base || p.Off >= s.end {
		return Change{}, errors.New("there is no change at this position")
	}
	// Start at the mark before it, because the time can be on an earlier line.
	k := s.markBefore(p.Off + 1)
	if k < 0 {
		return Change{}, errors.New("there is no change at this position")
	}
	m := s.marks[k]
	var out Change
	err := v.h.Scan(s.seq, m.off, s.end, m.time, NameOnly, func(c LogCmd) bool {
		if c.Off == p.Off && !isTx(c) {
			out = Change{Pos: p, End: c.End, Time: c.Time}
		}
		return c.Off < p.Off
	})
	if err == nil && out.End == 0 {
		err = errors.New("there is no change at this position")
	}
	if err != nil {
		return out, err
	}
	err = v.h.Scan(s.seq, p.Off, out.End, out.Time, Full, func(c LogCmd) bool { out.Args = c.Args; return false })
	if err == nil && out.Args == nil {
		err = ErrGone
	}
	return out, err
}

// Index of the last mark before off, or -1.
func (s segIndex) markBefore(off int64) int {
	return sort.Search(len(s.marks), func(i int) bool { return s.marks[i].off >= off }) - 1
}

// At returns the last change at or before the time ms. ok is false if there is none.
func (v View) At(ms int64) (p Pos, ok bool, err error) {
	for i := len(v.segs) - 1; i >= 0; i-- {
		s := v.segs[i]
		k := sort.Search(len(s.marks), func(j int) bool { return s.marks[j].time > ms }) - 1
		if k < 0 {
			continue
		}
		to := s.end
		if k+1 < len(s.marks) {
			to = s.marks[k+1].off
		}
		err = v.h.Scan(s.seq, s.marks[k].off, to, s.marks[k].time, NameOnly, func(c LogCmd) bool {
			if c.Time > ms {
				return false
			}
			if !isTx(c) {
				p, ok = Pos{s.seq, c.Off}, true
			}
			return true
		})
		return p, ok, err
	}
	return p, false, nil
}

// Long values are not needed to show or find a change.
const searchKeep = 4096

// Older returns up to n changes before end, newest first. If it has read scan changes without
// finding enough, it stops and returns the position where the next call should go on.
func (v View) Older(end Pos, n, scan int, match func(args []string) bool) (out []Change, next *Pos, err error) {
	for i := v.seg(end.Seq); i >= 0; i-- {
		s := v.segs[i]
		hi := s.end
		if s.seq == end.Seq {
			hi = min(hi, end.Off)
		}
		for k := s.markBefore(hi); k >= 0; k-- {
			m := s.marks[k]
			var block []Change
			err = v.h.Scan(s.seq, m.off, hi, m.time, searchKeep, func(c LogCmd) bool {
				scan--
				if !isTx(c) && (match == nil || match(c.Args)) {
					block = append(block, Change{Pos{s.seq, c.Off}, c.End, c.Time, c.Args})
				}
				return true
			})
			if err != nil {
				return out, nil, err
			}
			slices.Reverse(block)
			if len(out)+len(block) >= n {
				out = append(out, block[:n-len(out)]...)
				if len(out) > 0 {
					next = &out[len(out)-1].Pos
				}
				return out, next, nil
			}
			out = append(out, block...)
			hi = m.off
			if scan <= 0 && (k > 0 || i > 0) {
				return out, &Pos{s.seq, hi}, nil
			}
		}
	}
	return out, nil, nil
}

// Newer returns up to n changes from start on, oldest first.
func (v View) Newer(start Pos, ms int64, n, scan int, match func(args []string) bool) (out []Change, err error) {
	first := v.seg(start.Seq)
	if first < 0 {
		return nil, ErrGone
	}
	for _, s := range v.segs[first:] {
		from, t := s.base, s.baseTime
		if s.seq == start.Seq {
			from, t = start.Off, ms
		}
		err = v.h.Scan(s.seq, from, s.end, t, searchKeep, func(c LogCmd) bool {
			if !isTx(c) && !c.Base && (match == nil || match(c.Args)) {
				out = append(out, Change{Pos{s.seq, c.Off}, c.End, c.Time, c.Args})
			}
			scan--
			return len(out) < n && scan > 0
		})
		if err != nil || len(out) >= n || scan <= 0 {
			break
		}
	}
	return out, err
}

// Up to this many changes are counted one by one. For more, the marks are exact enough.
const countExact = 20000

// Activity counts the changes between two times in n equal steps.
func (v View) Activity(from, to int64, n int) ([]int64, error) {
	out := make([]int64, n)
	if to <= from {
		return out, nil
	}
	step := func(ms int64) int { return int(float64(ms-from) / float64(to-from) * float64(n)) }
	total := int64(0)
	for _, s := range v.segs {
		for k, m := range s.marks {
			if stop, t := s.after(k); t >= from && m.time < to {
				total += stop.n - m.n
			}
		}
	}
	for _, s := range v.segs {
		for k, m := range s.marks {
			stop, t := s.after(k)
			if t < from || m.time >= to {
				continue
			}
			if total <= countExact {
				err := v.h.Scan(s.seq, m.off, stop.off, m.time, NameOnly, func(c LogCmd) bool {
					if !isTx(c) && c.Time >= from && c.Time < to {
						out[step(c.Time)]++
					}
					return true
				})
				if err != nil {
					return out, err
				}
				continue
			}
			// Spread the changes between two marks over the steps between them.
			a, b := step(max(m.time, from)), step(min(t, to-1))
			for i := a; i <= b; i++ {
				out[i] += (stop.n - m.n) / int64(b-a+1)
			}
		}
	}
	return out, nil
}

// The mark after mark k, or the end of the file.
func (s segIndex) after(k int) (m mark, ms int64) {
	if k+1 < len(s.marks) {
		return s.marks[k+1], s.marks[k+1].time
	}
	return mark{s.end, s.endTime, s.count}, s.endTime
}

// Replay calls fn for the commands of one log file from byte from to byte to.
func (v View) Replay(seq int, from, to int64, fn func(end int64, args []string) bool) error {
	return v.h.Scan(seq, from, to, 0, Full, func(c LogCmd) bool {
		if c.Base || isTx(c) {
			return fn(c.End, nil)
		}
		return fn(c.End, c.Args)
	})
}
