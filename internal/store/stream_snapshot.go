package store

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

var (
	ErrStreamIDZero  = errors.New("ERR The ID specified in XADD must be greater than 0-0")
	ErrStreamIDSmall = errors.New("ERR The ID specified in XADD is equal or smaller than the target stream top item")
	ErrStreamIDFull  = errors.New("ERR The stream has exhausted the last possible ID, unable to add more items")
	ErrStreamIDBad   = errors.New("ERR Invalid stream ID specified as stream command argument")
)

type StreamID struct{ Ms, Seq uint64 }

func (a StreamID) Less(b StreamID) bool {
	return a.Ms < b.Ms || (a.Ms == b.Ms && a.Seq < b.Seq)
}
func (a StreamID) String() string { return fmt.Sprintf("%d-%d", a.Ms, a.Seq) }

// Reads "ms" or "ms-seq". missingSeq is used when there is no seq part.
func ParseStreamID(s string, missingSeq uint64) (StreamID, error) {
	msStr, seqStr, hasSeq := strings.Cut(s, "-")
	ms, err := strconv.ParseUint(msStr, 10, 64)
	if err != nil {
		return StreamID{}, ErrStreamIDBad
	}
	if !hasSeq {
		return StreamID{Ms: ms, Seq: missingSeq}, nil
	}
	seq, err := strconv.ParseUint(seqStr, 10, 64)
	if err != nil {
		return StreamID{}, ErrStreamIDBad
	}
	return StreamID{Ms: ms, Seq: seq}, nil
}

// Fields is [key1, value1, key2, value2, ...], which keeps the order and allows duplicates.
type StreamEntry struct {
	ID     StreamID
	Fields []string
}

// entries is sorted by ID, so ranges can use binary search.
type streamVal struct {
	entries []StreamEntry
	last    StreamID
	// Memory used by the entries.
	bytes  int64
	groups map[string]*group
}

func entrySize(fields []string) int64 {
	n := int64(48)
	for _, f := range fields {
		n += int64(len(f)) + 16
	}
	return n
}

func (s *Store) getStream(key string, write bool) (*streamVal, *entry, error) {
	var e *entry
	if write {
		e = s.lookup(key)
	} else {
		e = s.get(key)
	}
	if e == nil {
		return nil, nil, nil
	}
	st, ok := e.val.(*streamVal)
	if !ok {
		return nil, nil, ErrWrongType
	}
	return st, e, nil
}

// idSpec is "*", "ms-*" or a full ID. Returns the ID that was used.
func (s *Store) XAdd(key, idSpec string, fields []string) (StreamID, error) {
	st, e, err := s.getStream(key, true)
	if err != nil {
		return StreamID{}, err
	}
	create := st == nil
	if create {
		st = &streamVal{}
	}
	id, err := nextStreamID(st.last, idSpec, uint64(s.nowFn()))
	if err != nil {
		return StreamID{}, err
	}
	st.entries = append(st.entries, StreamEntry{ID: id, Fields: append([]string(nil), fields...)})
	st.last = id
	st.bytes += entrySize(fields)
	if create {
		s.newEntry(key, st, 0)
	} else {
		s.touched(key, e)
	}
	return id, nil
}

// A new ID must always be greater than the last one.
func nextStreamID(last StreamID, spec string, nowMs uint64) (StreamID, error) {
	var id StreamID
	switch {
	case spec == "*":
		id = StreamID{Ms: nowMs}
		if id.Ms <= last.Ms {
			switch {
			case last.Seq < math.MaxUint64:
				id = StreamID{Ms: last.Ms, Seq: last.Seq + 1}
			case last.Ms < math.MaxUint64:
				id = StreamID{Ms: last.Ms + 1}
			default:
				return id, ErrStreamIDFull
			}
		}
	case strings.HasSuffix(spec, "-*"):
		ms, err := strconv.ParseUint(strings.TrimSuffix(spec, "-*"), 10, 64)
		if err != nil {
			return id, ErrStreamIDBad
		}
		switch {
		case ms < last.Ms:
			return id, ErrStreamIDSmall
		case ms == last.Ms && last.Seq == math.MaxUint64:
			return id, ErrStreamIDSmall
		case ms == last.Ms:
			id = StreamID{Ms: ms, Seq: last.Seq + 1}
		default:
			id = StreamID{Ms: ms}
		}
		if id == (StreamID{}) {
			id.Seq = 1
		}
	default:
		var err error
		if id, err = ParseStreamID(spec, 0); err != nil {
			return id, err
		}
		if id == (StreamID{}) {
			return id, ErrStreamIDZero
		}
		if !last.Less(id) {
			return id, ErrStreamIDSmall
		}
	}
	return id, nil
}

func (s *Store) XLen(key string) (int, error) {
	st, _, err := s.getStream(key, false)
	if err != nil || st == nil {
		return 0, err
	}
	return len(st.entries), nil
}

// XEnds returns the oldest and the newest entry, or nil if the stream has no entries.
func (s *Store) XEnds(key string) []StreamEntry {
	st, _, err := s.getStream(key, false)
	if err != nil || st == nil || len(st.entries) == 0 {
		return nil
	}
	return []StreamEntry{st.entries[0], st.entries[len(st.entries)-1]}
}

func (s *Store) XLastID(key string) (StreamID, error) {
	st, _, err := s.getStream(key, false)
	if err != nil || st == nil {
		return StreamID{}, err
	}
	return st.last, nil
}

// Binary search for the first entry with an ID >= id.
func (st *streamVal) firstAtOrAfter(id StreamID) int {
	return sort.Search(len(st.entries), func(i int) bool { return !st.entries[i].ID.Less(id) })
}

func (s *Store) XRange(key, start, end string, count int) ([]StreamEntry, error) {
	st, _, err := s.getStream(key, false)
	if err != nil || st == nil {
		return nil, err
	}
	lo, hi, err := parseRange(start, end)
	if err != nil {
		return nil, err
	}
	var out []StreamEntry
	for i := st.firstAtOrAfter(lo); i < len(st.entries); i++ {
		if hi.Less(st.entries[i].ID) || (count > 0 && len(out) >= count) {
			break
		}
		out = append(out, st.entries[i])
	}
	return out, nil
}

// Returns entries with an ID greater than after.
func (s *Store) XRead(key string, after StreamID, count int) ([]StreamEntry, error) {
	st, _, err := s.getStream(key, false)
	if err != nil || st == nil {
		return nil, err
	}
	return st.after(after, count), nil
}

// Entries with an ID greater than id. count 0 means all.
func (st *streamVal) after(id StreamID, count int) []StreamEntry {
	i := st.firstAtOrAfter(id)
	if i < len(st.entries) && st.entries[i].ID == id {
		i++
	}
	end := len(st.entries)
	if count > 0 && i+count < end {
		end = i + count
	}
	return st.entries[i:end]
}

const snapshotChunk = 256

// Snapshot produces the commands needed to rebuild all data. Used for AOF rewrite and for new
// replicas.
func (s *Store) Snapshot(emit func(args []string)) {
	for key := range s.data {
		s.SnapshotKey(key, emit)
	}
}

// SnapshotKey produces the commands needed to rebuild one key, or nothing if it does not exist.
func (s *Store) SnapshotKey(key string, emit func(args []string)) {
	e := s.data[key]
	if e == nil || (!s.replica && e.expireAt != 0 && s.nowFn() >= e.expireAt) {
		return
	}
	switch v := e.val.(type) {
	case string:
		emit([]string{"SET", key, v})
	case *listVal:
		items := v.slice()
		for i := 0; i < len(items); i += snapshotChunk {
			emit(append([]string{"RPUSH", key}, items[i:min(i+snapshotChunk, len(items))]...))
		}
	case *zsetVal:
		for i := 0; i < len(v.nodes); i += snapshotChunk {
			args := []string{"ZADD", key}
			for _, nd := range v.nodes[i:min(i+snapshotChunk, len(v.nodes))] {
				args = append(args, strconv.FormatFloat(nd.score, 'g', -1, 64), nd.member)
			}
			emit(args)
		}
	case *streamVal:
		for _, en := range v.entries {
			emit(append([]string{"XADD", key, en.ID.String()}, en.Fields...))
		}
		// The last ID can be greater than the newest entry if that one was deleted. It must be kept, or
		// an old ID could be used again.
		top := StreamID{Seq: 1}
		if n := len(v.entries); n > 0 {
			top = v.entries[n-1].ID
		} else {
			emit([]string{"XADD", key, "MAXLEN", "0", top.String(), "x", "x"})
		}
		if top != v.last {
			emit([]string{"XSETID", key, v.last.String()})
		}
		snapshotGroups(key, v, emit)
	}
	if e.expireAt != 0 {
		emit([]string{"PEXPIREAT", key, strconv.FormatInt(e.expireAt, 10)})
	}
}
