package store

import (
	"fmt"
	"strconv"
)

// Changes are the differences between two versions of a key. Same is the number of equal rows.
type Changes struct {
	Removed     [][2]string `json:"removed"`
	Added       [][2]string `json:"added"`
	MoreRemoved int         `json:"moreRemoved"`
	MoreAdded   int         `json:"moreAdded"`
	Same        int         `json:"same"`
}

// Rows returns the complete value of a key as rows, and the open jobs of a stream. Strings have one
// row. The second part of a list row is empty, because positions change all the time.
func (s *Store) Rows(key string) (rows, jobs [][2]string) {
	e := s.data[key]
	if e == nil || (e.expireAt != 0 && s.nowFn() >= e.expireAt) {
		return nil, nil
	}
	switch v := e.val.(type) {
	case string:
		rows = [][2]string{{v}}
	case *listVal:
		for _, item := range v.slice() {
			rows = append(rows, [2]string{item})
		}
	case *zsetVal:
		for _, n := range v.nodes {
			rows = append(rows, [2]string{n.member, strconv.FormatFloat(n.score, 'g', -1, 64)})
		}
	case *streamVal:
		for _, en := range v.entries {
			rows = append(rows, [2]string{en.ID.String(), joinFields(en.Fields)})
		}
		for _, in := range v.groupInfo() {
			jobs = append(jobs, [2]string{"group " + in.Name, "last given out " + in.Last.String()})
			for _, p := range v.groups[in.Name].pending {
				jobs = append(jobs, [2]string{p.ID.String(), fmt.Sprintf("%s, %s, try %d", in.Name, p.Consumer, p.Tries)})
			}
		}
	}
	return rows, jobs
}

// Diff compares two versions. One command changes a small part of a key, so equal rows at the start
// and the end are skipped first. At most limit rows with maxText bytes are returned per side.
func Diff(before, after [][2]string, limit, maxText int) Changes {
	a, b := before, after
	for len(a) > 0 && len(b) > 0 && a[0] == b[0] {
		a, b = a[1:], b[1:]
	}
	for len(a) > 0 && len(b) > 0 && a[len(a)-1] == b[len(b)-1] {
		a, b = a[:len(a)-1], b[:len(b)-1]
	}
	count := make(map[[2]string]int, len(a))
	for _, r := range a {
		count[r]++
	}
	c := Changes{Removed: [][2]string{}, Added: [][2]string{}}
	cut := func(r [2]string) [2]string {
		return [2]string{r[0][:min(len(r[0]), maxText)], r[1][:min(len(r[1]), maxText)]}
	}
	for _, r := range b {
		if count[r] > 0 {
			count[r]--
		} else if len(c.Added) < limit {
			c.Added = append(c.Added, cut(r))
		} else {
			c.MoreAdded++
		}
	}
	for _, r := range a {
		if count[r] == 0 {
			continue
		}
		count[r]--
		if len(c.Removed) < limit {
			c.Removed = append(c.Removed, cut(r))
		} else {
			c.MoreRemoved++
		}
	}
	c.Same = len(before) - len(c.Removed) - c.MoreRemoved
	return c
}
