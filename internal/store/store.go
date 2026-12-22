// Package store: In-memory data. The store has no lock of its own, the server makes sure only one
// command uses it at a time.
package store

import (
	"container/list"
	"errors"
	"time"
)

var (
	ErrWrongType  = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	ErrNotInteger = errors.New("ERR value is not an integer or out of range")
	ErrOverflow   = errors.New("ERR increment or decrement would overflow")
)

// Estimated extra bytes per key for the map and the LRU list.
const keyOverhead = 96

// One key. val is a string, *listVal, *zsetVal or *streamVal. expireAt is in unix milliseconds, 0
// means no expiry.
type entry struct {
	val      any
	expireAt int64
	lru      *list.Element
	size     int64
}

type Stats struct {
	Keys, KeysWithTTL int
	UsedMemory        int64
	MaxMemory         int64
	Evicted, Expired  int64
}

type Store struct {
	data map[string]*entry
	// Keys that have an expiry.
	expires map[string]struct{}
	// Most recently used key is at the front.
	lru      *list.List
	used     int64
	max      int64
	nowFn    func() int64
	replica  bool
	applying bool
	// Keys removed by expiry or eviction that still have to be logged as DEL.
	removed []string

	// Called for every key that is created, changed or removed. Used by WATCH.
	OnModify func(key string)

	evicted, expired int64
}

func New() *Store {
	return &Store{
		data:    make(map[string]*entry),
		expires: make(map[string]struct{}),
		lru:     list.New(),
		nowFn:   func() int64 { return time.Now().UnixMilli() },
	}
}

func (s *Store) Now() int64              { return s.nowFn() }
func (s *Store) SetClock(f func() int64) { s.nowFn = f }

// A replica hides expired keys but waits for the master's DEL before removing them.
func (s *Store) SetReplica(b bool) { s.replica = b }

// While commands from the AOF or the master are applied, expiry times are ignored.
func (s *Store) SetApplying(b bool) { s.applying = b }

func (s *Store) SetMaxMemory(n int64) {
	s.max = n
	s.evict(nil)
}

func (s *Store) Stats() Stats {
	return Stats{Keys: len(s.data), KeysWithTTL: len(s.expires), UsedMemory: s.used, MaxMemory: s.max,
		Evicted: s.evicted, Expired: s.expired}
}

// Returns the expired and evicted keys since the last call.
func (s *Store) DrainRemoved() []string {
	r := s.removed
	s.removed = nil
	return r
}

func (s *Store) notify(key string) {
	if s.OnModify != nil {
		s.OnModify(key)
	}
}

// Finds a key and deletes it if it has expired.
func (s *Store) lookup(key string) *entry {
	e, ok := s.data[key]
	if !ok {
		return nil
	}
	if !s.applying && e.expireAt != 0 && s.nowFn() >= e.expireAt {
		if s.replica {
			return nil
		}
		s.remove(key, e, true)
		s.expired++
		return nil
	}
	return e
}

// Like lookup, but also marks the key as recently used.
func (s *Store) get(key string) *entry {
	e := s.lookup(key)
	if e != nil {
		s.lru.MoveToFront(e.lru)
	}
	return e
}

// track is true for expired and evicted keys, which must be logged as DEL.
func (s *Store) remove(key string, e *entry, track bool) {
	delete(s.data, key)
	delete(s.expires, key)
	s.lru.Remove(e.lru)
	s.used -= e.size
	if track {
		s.removed = append(s.removed, key)
	}
	s.notify(key)
}

func (s *Store) newEntry(key string, val any, expireAt int64) *entry {
	if old, ok := s.data[key]; ok {
		s.used -= old.size
		s.lru.Remove(old.lru)
		delete(s.expires, key)
	}
	e := &entry{val: val, expireAt: expireAt}
	e.lru = s.lru.PushFront(key)
	s.data[key] = e
	if expireAt != 0 {
		s.expires[key] = struct{}{}
	}
	s.touched(key, e)
	return e
}

// Must be called after every change. Updates memory usage and LRU order, and evicts old keys if
// needed.
func (s *Store) touched(key string, e *entry) {
	ns := valueSize(e.val) + int64(len(key)) + keyOverhead
	s.used += ns - e.size
	e.size = ns
	s.lru.MoveToFront(e.lru)
	s.notify(key)
	s.evict(e)
}

func valueSize(v any) int64 {
	switch t := v.(type) {
	case string:
		return int64(len(t))
	case *listVal:
		return t.bytes
	case *zsetVal:
		return t.bytes
	case *streamVal:
		n := t.bytes
		for name, g := range t.groups {
			n += g.bytes(name)
		}
		return n
	}
	return 0
}

// Removes the least recently used keys until memory is below the limit. The key just written is
// kept.
func (s *Store) evict(keep *entry) {
	if s.max <= 0 || s.replica {
		return
	}
	for s.used > s.max {
		el := s.lru.Back()
		if el == nil {
			return
		}
		key := el.Value.(string)
		e := s.data[key]
		if e == keep {
			return
		}
		s.remove(key, e, true)
		s.evicted++
	}
}

// Checks a few keys with an expiry and repeats while more than 25% of them were expired.
func (s *Store) ActiveExpire(sample, maxLoops int) int {
	if s.replica {
		return 0
	}
	total := 0
	for loop := 0; loop < maxLoops; loop++ {
		now := s.nowFn()
		n, expired := 0, 0
		for key := range s.expires {
			n++
			if e := s.data[key]; e != nil && e.expireAt != 0 && e.expireAt <= now {
				s.remove(key, e, true)
				s.expired++
				expired++
			}
			if n >= sample {
				break
			}
		}
		total += expired
		if n == 0 || expired*4 <= n {
			break
		}
	}
	return total
}

func (s *Store) Del(keys []string) int {
	n := 0
	for _, k := range keys {
		if s.replica {
			if e, ok := s.data[k]; ok {
				s.remove(k, e, false)
				n++
			}
			continue
		}
		if e := s.lookup(k); e != nil {
			s.remove(k, e, false)
			n++
		}
	}
	return n
}

func (s *Store) Exists(keys []string) int {
	n := 0
	for _, k := range keys {
		if s.get(k) != nil {
			n++
		}
	}
	return n
}

func (s *Store) DBSize() int { return len(s.data) }

func (s *Store) Type(key string) string {
	e := s.get(key)
	if e == nil {
		return "none"
	}
	switch e.val.(type) {
	case string:
		return "string"
	case *listVal:
		return "list"
	case *zsetVal:
		return "zset"
	case *streamVal:
		return "stream"
	}
	return "none"
}

// ms is an absolute time. A time in the past deletes the key.
func (s *Store) ExpireAt(key string, ms int64) bool {
	e := s.lookup(key)
	if e == nil {
		return false
	}
	if !s.applying && ms <= s.nowFn() {
		s.remove(key, e, false)
		return true
	}
	e.expireAt = ms
	s.expires[key] = struct{}{}
	s.touched(key, e)
	return true
}

func (s *Store) Persist(key string) bool {
	e := s.lookup(key)
	if e == nil || e.expireAt == 0 {
		return false
	}
	e.expireAt = 0
	delete(s.expires, key)
	s.touched(key, e)
	return true
}

// Returns milliseconds left, -1 if there is no expiry, -2 if there is no key.
func (s *Store) PTTL(key string) int64 {
	e := s.get(key)
	if e == nil {
		return -2
	}
	if e.expireAt == 0 {
		return -1
	}
	return e.expireAt - s.nowFn()
}

func (s *Store) MemoryUsage(key string) int64 {
	e := s.lookup(key)
	if e == nil {
		return -1
	}
	return e.size
}

func (s *Store) Flush() {
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	s.data = make(map[string]*entry)
	s.expires = make(map[string]struct{})
	s.lru = list.New()
	s.used = 0
	s.removed = nil
	for _, k := range keys {
		s.notify(k)
	}
}
