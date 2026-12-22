package store

import (
	"fmt"
	"math"
	"sort"
)

const zNodeOverhead = 40

type zNode struct {
	member string
	score  float64
}

// Sorted set: a map for fast lookup by member and a slice sorted by score and member. Insert is
// O(n), lookup is O(log n) or better.
type zsetVal struct {
	dict  map[string]float64
	nodes []zNode
	bytes int64
}

func newZSet() *zsetVal { return &zsetVal{dict: make(map[string]float64)} }

// Binary search for the position of (score, member).
func (z *zsetVal) search(score float64, member string) int {
	return sort.Search(len(z.nodes), func(i int) bool {
		n := z.nodes[i]
		return n.score > score || (n.score == score && n.member >= member)
	})
}

func (z *zsetVal) insert(score float64, member string) {
	i := z.search(score, member)
	z.nodes = append(z.nodes, zNode{})
	copy(z.nodes[i+1:], z.nodes[i:])
	z.nodes[i] = zNode{member: member, score: score}
	z.dict[member] = score
	z.bytes += int64(len(member)) + zNodeOverhead
}

func (z *zsetVal) remove(member string) bool {
	score, ok := z.dict[member]
	if !ok {
		return false
	}
	i := z.search(score, member)
	copy(z.nodes[i:], z.nodes[i+1:])
	z.nodes = z.nodes[:len(z.nodes)-1]
	delete(z.dict, member)
	z.bytes -= int64(len(member)) + zNodeOverhead
	return true
}

type ZItem struct {
	Member string
	Score  float64
}

func (s *Store) getZSet(key string, write bool) (*zsetVal, *entry, error) {
	var e *entry
	if write {
		e = s.lookup(key)
	} else {
		e = s.get(key)
	}
	if e == nil {
		return nil, nil, nil
	}
	z, ok := e.val.(*zsetVal)
	if !ok {
		return nil, nil, ErrWrongType
	}
	return z, e, nil
}

// Returns how many members are new.
func (s *Store) ZAdd(key string, items []ZItem) (int, error) {
	z, e, err := s.getZSet(key, true)
	if err != nil {
		return 0, err
	}
	create := z == nil
	if create {
		z = newZSet()
	}
	added := 0
	for _, it := range items {
		if old, ok := z.dict[it.Member]; ok {
			if old == it.Score {
				continue
			}
			z.remove(it.Member)
		} else {
			added++
		}
		z.insert(it.Score, it.Member)
	}
	if create {
		s.newEntry(key, z, 0)
	} else {
		s.touched(key, e)
	}
	return added, nil
}

func (s *Store) ZScore(key, member string) (float64, bool, error) {
	z, _, err := s.getZSet(key, false)
	if err != nil || z == nil {
		return 0, false, err
	}
	sc, ok := z.dict[member]
	return sc, ok, nil
}

func (s *Store) ZCard(key string) (int, error) {
	z, _, err := s.getZSet(key, false)
	if err != nil || z == nil {
		return 0, err
	}
	return len(z.nodes), nil
}

// Position in the sorted set, starting at 0.
func (s *Store) ZRank(key, member string) (int, bool, error) {
	z, _, err := s.getZSet(key, false)
	if err != nil || z == nil {
		return 0, false, err
	}
	sc, ok := z.dict[member]
	if !ok {
		return 0, false, nil
	}
	return z.search(sc, member), true, nil
}

func (s *Store) ZRange(key string, start, stop int) ([]ZItem, error) {
	z, _, err := s.getZSet(key, false)
	if err != nil || z == nil {
		return nil, err
	}
	n := len(z.nodes)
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
		return []ZItem{}, nil
	}
	out := make([]ZItem, 0, stop-start+1)
	for _, nd := range z.nodes[start : stop+1] {
		out = append(out, ZItem{Member: nd.member, Score: nd.score})
	}
	return out, nil
}

func (s *Store) ZRem(key string, members []string) (int, error) {
	z, e, err := s.getZSet(key, true)
	if err != nil || z == nil {
		return 0, err
	}
	n := 0
	for _, m := range members {
		if z.remove(m) {
			n++
		}
	}
	if len(z.nodes) == 0 {
		s.remove(key, e, false)
	} else if n > 0 {
		s.touched(key, e)
	}
	return n, nil
}

const (
	geoLatMax    = 85.05112878
	geoLonMax    = 180.0
	geoStep      = 26
	earthRadiusM = 6372797.560856
)

type GeoItem struct {
	Lon, Lat float64
	Member   string
}

type GeoPoint struct{ Lon, Lat float64 }

// Puts a zero bit between all bits of v.
func spread(v uint32) uint64 {
	x := uint64(v)
	x = (x | x<<16) & 0x0000FFFF0000FFFF
	x = (x | x<<8) & 0x00FF00FF00FF00FF
	x = (x | x<<4) & 0x0F0F0F0F0F0F0F0F
	x = (x | x<<2) & 0x3333333333333333
	x = (x | x<<1) & 0x5555555555555555
	return x
}

// Reverse of spread.
func squash(x uint64) uint32 {
	x &= 0x5555555555555555
	x = (x | x>>1) & 0x3333333333333333
	x = (x | x>>2) & 0x0F0F0F0F0F0F0F0F
	x = (x | x>>4) & 0x00FF00FF00FF00FF
	x = (x | x>>8) & 0x0000FFFF0000FFFF
	x = (x | x>>16) & 0x00000000FFFFFFFF
	return uint32(x)
}

// Turns a position into one number by mixing the bits of latitude and longitude. The number is the
// score in a sorted set.
func geoEncode(lon, lat float64) uint64 {
	const cells = float64(uint64(1) << geoStep)
	latOff := (lat + geoLatMax) / (2 * geoLatMax) * cells
	lonOff := (lon + geoLonMax) / (2 * geoLonMax) * cells
	maxCell := uint32(1<<geoStep - 1)
	li, oi := uint32(math.Min(latOff, float64(maxCell))), uint32(math.Min(lonOff, float64(maxCell)))
	return spread(li) | spread(oi)<<1
}

// Returns the centre of the cell, so it can be less than a metre off.
func geoDecode(bits uint64) GeoPoint {
	const cells = float64(uint64(1) << geoStep)
	li := float64(squash(bits))
	oi := float64(squash(bits >> 1))
	latMin := -geoLatMax + li/cells*(2*geoLatMax)
	latMax := -geoLatMax + (li+1)/cells*(2*geoLatMax)
	lonMin := -geoLonMax + oi/cells*(2*geoLonMax)
	lonMax := -geoLonMax + (oi+1)/cells*(2*geoLonMax)
	return GeoPoint{
		Lon: math.Max(-geoLonMax, math.Min(geoLonMax, (lonMin+lonMax)/2)),
		Lat: math.Max(-geoLatMax, math.Min(geoLatMax, (latMin+latMax)/2)),
	}
}

// Haversine distance in metres.
func GeoDistance(a, b GeoPoint) float64 {
	rad := func(d float64) float64 { return d * math.Pi / 180 }
	u := math.Sin((rad(b.Lat) - rad(a.Lat)) / 2)
	v := math.Sin((rad(b.Lon) - rad(a.Lon)) / 2)
	h := u*u + math.Cos(rad(a.Lat))*math.Cos(rad(b.Lat))*v*v
	return 2 * earthRadiusM * math.Asin(math.Sqrt(math.Min(h, 1)))
}

func (s *Store) GeoAdd(key string, items []GeoItem) (int, error) {
	zs := make([]ZItem, len(items))
	for i, it := range items {
		if math.IsNaN(it.Lon) || math.IsNaN(it.Lat) || it.Lon < -geoLonMax || it.Lon > geoLonMax ||
			it.Lat < -geoLatMax || it.Lat > geoLatMax {
			return 0, fmt.Errorf("ERR invalid longitude,latitude pair %f,%f", it.Lon, it.Lat)
		}
		zs[i] = ZItem{Member: it.Member, Score: float64(geoEncode(it.Lon, it.Lat))}
	}
	return s.ZAdd(key, zs)
}

func (s *Store) GeoPos(key string, members []string) ([]*GeoPoint, error) {
	z, _, err := s.getZSet(key, false)
	if err != nil {
		return nil, err
	}
	out := make([]*GeoPoint, len(members))
	if z == nil {
		return out, nil
	}
	for i, m := range members {
		if sc, ok := z.dict[m]; ok {
			p := geoDecode(uint64(sc))
			out[i] = &p
		}
	}
	return out, nil
}

type GeoHit struct {
	Member string
	Dist   float64
}

// Checks every member, nearest first in the result.
func (s *Store) GeoSearchRadius(key string, centre GeoPoint, radiusM float64) ([]GeoHit, error) {
	z, _, err := s.getZSet(key, false)
	if err != nil || z == nil {
		return nil, err
	}
	var hits []GeoHit
	for _, nd := range z.nodes {
		d := GeoDistance(centre, geoDecode(uint64(nd.score)))
		if d <= radiusM {
			hits = append(hits, GeoHit{Member: nd.member, Dist: d})
		}
	}
	sort.Slice(hits, func(i, j int) bool { return hits[i].Dist < hits[j].Dist })
	return hits, nil
}
