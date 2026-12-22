package store

import (
	"sort"
	"strconv"
	"strings"
)

// KeyInfo is one row in the key list of the web page.
type KeyInfo struct {
	Name  string `json:"name"`
	Type  string `json:"type"`
	TTL   int64  `json:"ttl"`
	Bytes int64  `json:"bytes"`
}

// KeyDetail is one key with the first part of its value.
type KeyDetail struct {
	KeyInfo
	Length int         `json:"length"`
	Text   string      `json:"text"`
	Rows   [][2]string `json:"rows"`
	// Only for streams.
	Groups []GroupJobs `json:"groups"`
}

// GroupJobs is a consumer group with its oldest unconfirmed jobs.
type GroupJobs struct {
	GroupInfo
	Jobs []JobRow `json:"jobs"`
}

type JobRow struct {
	ID       string `json:"id"`
	Consumer string `json:"consumer"`
	At       int64  `json:"at"`
	Tries    int64  `json:"tries"`
}

func joinFields(f []string) string { return strings.Join(f, " ") }

func (s *Store) info(key string, e *entry, now int64) KeyInfo {
	k := KeyInfo{Name: key, TTL: -1, Bytes: e.size}
	if e.expireAt != 0 {
		k.TTL = e.expireAt - now
	}
	switch e.val.(type) {
	case string:
		k.Type = "string"
	case *listVal:
		k.Type = "list"
	case *zsetVal:
		k.Type = "zset"
	case *streamVal:
		k.Type = "stream"
	}
	return k
}

// Browse returns keys that contain match, sorted by name. It looks at no more than maxScan keys, so
// it cannot hold the lock for long. more is true if some keys are missing from the result.
// Unlike GET it does not change the LRU order.
func (s *Store) Browse(match string, limit, maxScan int) (out []KeyInfo, more bool) {
	now := s.nowFn()
	out = []KeyInfo{}
	for key, e := range s.data {
		if maxScan--; maxScan < 0 {
			more = true
			break
		}
		if (e.expireAt != 0 && now >= e.expireAt) || !strings.Contains(key, match) {
			continue
		}
		out = append(out, s.info(key, e, now))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	if len(out) > limit {
		out, more = out[:limit], true
	}
	return out, more
}

// Inspect returns a key with at most limit items or maxText bytes of its value.
func (s *Store) Inspect(key string, limit, maxText int) (KeyDetail, bool) {
	e, now := s.data[key], s.nowFn()
	if e == nil || (e.expireAt != 0 && now >= e.expireAt) {
		return KeyDetail{}, false
	}
	d := KeyDetail{KeyInfo: s.info(key, e, now), Rows: [][2]string{}}
	cut := func(v string) string { return v[:min(len(v), maxText)] }
	switch v := e.val.(type) {
	case string:
		d.Length, d.Text = len(v), cut(v)
	case *listVal:
		d.Length = v.n
		for i, item := range v.slice()[:min(limit, v.n)] {
			d.Rows = append(d.Rows, [2]string{strconv.Itoa(i), cut(item)})
		}
	case *zsetVal:
		d.Length = len(v.nodes)
		for _, n := range v.nodes[:min(limit, len(v.nodes))] {
			d.Rows = append(d.Rows, [2]string{cut(n.member), strconv.FormatFloat(n.score, 'g', -1, 64)})
		}
	case *streamVal:
		d.Length = len(v.entries)
		for _, en := range v.entries[:min(limit, len(v.entries))] {
			d.Rows = append(d.Rows, [2]string{en.ID.String(), cut(joinFields(en.Fields))})
		}
		for _, in := range v.groupInfo() {
			g := GroupJobs{GroupInfo: in, Jobs: []JobRow{}}
			for _, p := range v.groups[in.Name].pending[:min(limit, in.Pending)] {
				g.Jobs = append(g.Jobs, JobRow{ID: p.ID.String(), Consumer: p.Consumer, At: p.At, Tries: p.Tries})
			}
			d.Groups = append(d.Groups, g)
		}
	}
	return d, true
}
