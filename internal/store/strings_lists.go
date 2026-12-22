package store

import (
	"math"
	"strconv"
)

type SetOpts struct {
	ExpireAt int64
	KeepTTL  bool
	NX, XX   bool
}

// Returns false if NX or XX stopped the write.
func (s *Store) Set(key, val string, o SetOpts) bool {
	e := s.lookup(key)
	if (o.NX && e != nil) || (o.XX && e == nil) {
		return false
	}
	exp := o.ExpireAt
	if o.KeepTTL && e != nil {
		exp = e.expireAt
	}
	s.newEntry(key, val, exp)
	return true
}

func (s *Store) Get(key string) (string, bool, error) {
	e := s.get(key)
	if e == nil {
		return "", false, nil
	}
	v, ok := e.val.(string)
	if !ok {
		return "", false, ErrWrongType
	}
	return v, true, nil
}

// A missing key counts as 0. The expiry is kept.
func (s *Store) Incr(key string, delta int64) (int64, error) {
	e := s.lookup(key)
	var cur int64
	if e != nil {
		str, ok := e.val.(string)
		if !ok {
			return 0, ErrWrongType
		}
		n, err := strconv.ParseInt(str, 10, 64)
		if err != nil {
			return 0, ErrNotInteger
		}
		cur = n
	}
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		return 0, ErrOverflow
	}
	cur += delta
	str := strconv.FormatInt(cur, 10)
	if e == nil {
		s.newEntry(key, str, 0)
	} else {
		e.val = str
		s.touched(key, e)
	}
	return cur, nil
}

const listItemOverhead = 16

// List stored in an array with free space on both sides, so push and pop are O(1) on average at
// both ends.
type listVal struct {
	buf   []string
	head  int
	n     int
	bytes int64
}

func (l *listVal) slice() []string { return l.buf[l.head : l.head+l.n] }

// Makes room for one more item on the given side.
func (l *listVal) ensure(front bool) {
	if (front && l.head > 0) || (!front && l.head+l.n < len(l.buf)) {
		return
	}
	newCap := len(l.buf)
	if l.n*2 >= newCap {
		newCap = max(16, newCap*2)
	}
	nb := make([]string, newCap)
	nh := (newCap - l.n) / 2
	copy(nb[nh:], l.slice())
	l.buf, l.head = nb, nh
}

func (l *listVal) pushFront(v string) {
	l.ensure(true)
	l.head--
	l.buf[l.head] = v
	l.n++
	l.bytes += int64(len(v)) + listItemOverhead
}

func (l *listVal) pushBack(v string) {
	l.ensure(false)
	l.buf[l.head+l.n] = v
	l.n++
	l.bytes += int64(len(v)) + listItemOverhead
}

func (l *listVal) popFront() string {
	v := l.buf[l.head]
	// Drop the reference so the memory can be freed.
	l.buf[l.head] = ""
	l.head++
	l.n--
	l.bytes -= int64(len(v)) + listItemOverhead
	if l.n == 0 {
		l.head = len(l.buf) / 2
	}
	return v
}

func (l *listVal) popBack() string {
	i := l.head + l.n - 1
	v := l.buf[i]
	l.buf[i] = ""
	l.n--
	l.bytes -= int64(len(v)) + listItemOverhead
	if l.n == 0 {
		l.head = len(l.buf) / 2
	}
	return v
}

func (s *Store) getList(key string, write bool) (*listVal, *entry, error) {
	var e *entry
	if write {
		e = s.lookup(key)
	} else {
		e = s.get(key)
	}
	if e == nil {
		return nil, nil, nil
	}
	l, ok := e.val.(*listVal)
	if !ok {
		return nil, nil, ErrWrongType
	}
	return l, e, nil
}

func (s *Store) Push(key string, vals []string, left bool) (int, error) {
	l, e, err := s.getList(key, true)
	if err != nil {
		return 0, err
	}
	create := l == nil
	if create {
		l = &listVal{}
	}
	for _, v := range vals {
		if left {
			l.pushFront(v)
		} else {
			l.pushBack(v)
		}
	}
	if create {
		s.newEntry(key, l, 0)
	} else {
		s.touched(key, e)
	}
	return l.n, nil
}

// Removes up to count items. An empty list is deleted.
func (s *Store) Pop(key string, left bool, count int) ([]string, error) {
	l, e, err := s.getList(key, true)
	if err != nil || l == nil {
		return nil, err
	}
	n := min(count, l.n)
	out := make([]string, n)
	for i := 0; i < n; i++ {
		if left {
			out[i] = l.popFront()
		} else {
			out[i] = l.popBack()
		}
	}
	if l.n == 0 {
		s.remove(key, e, false)
	} else {
		s.touched(key, e)
	}
	return out, nil
}

// The result points to the list's own memory, so use it only while holding the server lock.
func (s *Store) LRange(key string, start, stop int) ([]string, error) {
	l, _, err := s.getList(key, false)
	if err != nil || l == nil {
		return nil, err
	}
	n := l.n
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	start = max(start, 0)
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		return []string{}, nil
	}
	return l.slice()[start : stop+1], nil
}

func (s *Store) LLen(key string) (int, error) {
	l, _, err := s.getList(key, false)
	if err != nil || l == nil {
		return 0, err
	}
	return l.n, nil
}
