package store

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"
)

type clock struct{ ms int64 }

func (c *clock) now() int64 { return c.ms }

func newTestStore() (*Store, *clock) {
	c := &clock{ms: 1_000_000}
	s := New()
	s.SetClock(c.now)
	return s, c
}

func TestLazyExpiryOnEveryType(t *testing.T) {
	s, clk := newTestStore()
	s.Set("str", "v", SetOpts{ExpireAt: clk.ms + 100})
	s.Push("list", []string{"a"}, false)
	s.ZAdd("z", []ZItem{{"m", 1}})
	s.XAdd("x", "1-1", []string{"f", "v"})
	for _, k := range []string{"list", "z", "x"} {
		s.ExpireAt(k, clk.ms+100)
	}
	clk.ms += 100
	if _, ok, _ := s.Get("str"); ok {
		t.Fatal("string")
	}
	if n, _ := s.LLen("list"); n != 0 {
		t.Fatal("list")
	}
	if n, _ := s.ZCard("z"); n != 0 {
		t.Fatal("zset")
	}
	if n, _ := s.XLen("x"); n != 0 {
		t.Fatal("stream")
	}
	if s.DBSize() != 0 || s.Stats().UsedMemory != 0 {
		t.Fatalf("expired keys must release memory: %+v", s.Stats())
	}
	if got := s.DrainRemoved(); len(got) != 4 {
		t.Fatalf("each expiry must be reported for DEL propagation: %v", got)
	}
}

func TestReplicaHidesButDoesNotDeleteExpiredKeys(t *testing.T) {
	s, clk := newTestStore()
	s.Set("k", "v", SetOpts{ExpireAt: clk.ms + 10})
	s.SetReplica(true)
	clk.ms += 50
	if _, ok, _ := s.Get("k"); ok {
		t.Fatal("expired key must be invisible on a replica")
	}
	if s.DBSize() != 1 || len(s.DrainRemoved()) != 0 {
		t.Fatal("a replica must wait for the master's DEL")
	}
	if s.Del([]string{"k"}) != 1 || s.DBSize() != 0 {
		t.Fatal("master's DEL must remove the hidden key")
	}
}

func TestActiveExpire(t *testing.T) {
	s, clk := newTestStore()
	for i := 0; i < 1000; i++ {
		s.Set(fmt.Sprint("k", i), "v", SetOpts{ExpireAt: clk.ms + 10})
	}
	s.Set("forever", "v", SetOpts{})
	clk.ms += 20
	total := 0
	for i := 0; i < 100 && total < 1000; i++ {
		total += s.ActiveExpire(20, 16)
	}
	if total != 1000 || s.DBSize() != 1 {
		t.Fatalf("swept %d, %d keys left", total, s.DBSize())
	}
}

func TestIncr(t *testing.T) {
	s, _ := newTestStore()
	if n, _ := s.Incr("c", 5); n != 5 {
		t.Fatal(n)
	}
	s.Set("big", "9223372036854775807", SetOpts{})
	if _, err := s.Incr("big", 1); err != ErrOverflow {
		t.Fatalf("overflow must be detected, got %v", err)
	}
	s.Set("neg", "-9223372036854775808", SetOpts{})
	if _, err := s.Incr("neg", -1); err != ErrOverflow {
		t.Fatal("underflow must be detected")
	}
	s.Set("txt", "abc", SetOpts{})
	if _, err := s.Incr("txt", 1); err != ErrNotInteger {
		t.Fatal(err)
	}
	s.Push("l", []string{"a"}, false)
	if _, err := s.Incr("l", 1); err != ErrWrongType {
		t.Fatal(err)
	}
}

// Compares the running memory total with a full recount after random changes.
func TestAccountingMatchesGroundTruthForEveryMutation(t *testing.T) {
	s, _ := newTestStore()
	truth := func() int64 {
		var n int64
		for k, e := range s.data {
			n += valueSize(e.val) + int64(len(k)) + keyOverhead
		}
		return n
	}
	check := func(step string) {
		t.Helper()
		if s.used != truth() {
			t.Fatalf("%s: used=%d truth=%d", step, s.used, truth())
		}
	}
	for i := 0; i < 50; i++ {
		s.Set(fmt.Sprint("s", i), strings.Repeat("x", i), SetOpts{})
		s.Push("l", []string{"a", "bb"}, i%2 == 0)
		s.ZAdd("z", []ZItem{{fmt.Sprint("m", i), float64(i)}})
		s.GeoAdd("g", []GeoItem{{Lon: float64(i), Lat: 1, Member: fmt.Sprint("p", i)}})
		s.XAdd("x", "*", []string{"f", "v"})
		check("grow")
	}
	s.Pop("l", true, 10)
	s.Pop("l", false, 10)
	s.ZRem("z", []string{"m1", "m2", "m3"})
	s.Incr("s1", 1)
	s.Set("s2", "short", SetOpts{})
	check("shrink")
	s.Del([]string{"s5", "z", "g", "x", "l"})
	check("delete")
	for i := 0; i < 50; i++ {
		s.Del([]string{fmt.Sprint("s", i)})
	}
	if s.used != 0 {
		t.Fatalf("empty store reports %d bytes in use", s.used)
	}
}

func TestEvictionRespectsRecencyAndProtectsTheNewKey(t *testing.T) {
	s, _ := newTestStore()
	s.SetMaxMemory(1000)
	for i := 0; i < 4; i++ {
		s.Set(fmt.Sprint("k", i), strings.Repeat("v", 100), SetOpts{})
	}
	s.Get("k0")
	s.Set("k4", strings.Repeat("v", 100), SetOpts{})
	s.Set("k5", strings.Repeat("v", 100), SetOpts{})
	if _, ok, _ := s.Get("k0"); !ok {
		t.Fatal("recently read key evicted")
	}
	if _, ok, _ := s.Get("k5"); !ok {
		t.Fatal("newest key evicted")
	}
	if s.Stats().Evicted == 0 || s.Stats().UsedMemory > 1000 {
		t.Fatalf("%+v", s.Stats())
	}
	if len(s.DrainRemoved()) != int(s.Stats().Evicted) {
		t.Fatal("every eviction must be reported for DEL propagation")
	}
	s2, _ := newTestStore()
	s2.SetMaxMemory(1500)
	s2.Push("hot", []string{"x"}, false)
	for i := 0; i < 5; i++ {
		s2.Set(fmt.Sprint("c", i), strings.Repeat("v", 100), SetOpts{})
		s2.LLen("hot")
	}
	if n, _ := s2.LLen("hot"); n != 1 {
		t.Fatal("LLEN must count as a use for LRU")
	}
}

func TestOnModifyFiresForWatch(t *testing.T) {
	s, clk := newTestStore()
	var seen []string
	s.OnModify = func(k string) { seen = append(seen, k) }
	s.Set("a", "1", SetOpts{ExpireAt: clk.ms + 5})
	s.Push("l", []string{"x"}, false)
	s.Del([]string{"a"})
	clk.ms += 10
	s.Set("b", "1", SetOpts{ExpireAt: clk.ms + 1})
	clk.ms += 10
	s.Get("b")
	want := []string{"a", "l", "a", "b", "b"}
	if strings.Join(seen, ",") != strings.Join(want, ",") {
		t.Fatalf("OnModify calls: %v want %v", seen, want)
	}
}

func TestZSetOrderingAndRank(t *testing.T) {
	s, _ := newTestStore()
	s.ZAdd("z", []ZItem{{"b", 1}, {"a", 1}, {"c", 0.5}, {"d", 3}})
	items, _ := s.ZRange("z", 0, -1)
	var order []string
	for _, it := range items {
		order = append(order, it.Member)
	}
	if strings.Join(order, "") != "cabd" {
		t.Fatalf("order=%v", order)
	}
	if r, ok, _ := s.ZRank("z", "b"); !ok || r != 2 {
		t.Fatalf("rank=%d", r)
	}
	if added, _ := s.ZAdd("z", []ZItem{{"a", 1}, {"e", 4}}); added != 1 {
		t.Fatalf("added=%d (re-adding an identical member must not count)", added)
	}
	s.ZAdd("z", []ZItem{{"c", 100}})
	if items[0].Member != "c" {
		t.Fatal("ZRange result aliased internal storage")
	}
}

func TestStreamIDRules(t *testing.T) {
	s, clk := newTestStore()
	id, _ := s.XAdd("s", "*", []string{"a", "1"})
	if id.Ms != uint64(clk.ms) || id.Seq != 0 {
		t.Fatal(id)
	}
	id2, _ := s.XAdd("s", "*", []string{"a", "2"})
	if id2.Ms != id.Ms || id2.Seq != 1 {
		t.Fatalf("same-ms IDs must bump the sequence: %v", id2)
	}
	clk.ms -= 5000
	id3, _ := s.XAdd("s", "*", []string{"a", "3"})
	if !id2.Less(id3) {
		t.Fatalf("IDs must stay monotonic: %v then %v", id2, id3)
	}
	if _, err := s.XAdd("s", "0-0", nil); err != ErrStreamIDZero {
		t.Fatal(err)
	}
	if _, err := s.XAdd("s", "1-1", []string{"a", "b"}); err != ErrStreamIDSmall {
		t.Fatal(err)
	}
	if id, _ := s.XAdd("fresh", "0-*", []string{"a", "b"}); id.String() != "0-1" {
		t.Fatalf("0-* on an empty stream must be 0-1, got %v", id)
	}
	es, _ := s.XRange("s", fmt.Sprint(id.Ms), fmt.Sprint(id.Ms), 0)
	if len(es) != 3 {
		t.Fatalf("range by bare ms: %d", len(es))
	}
	after, _ := s.XRead("s", id, 0)
	if len(after) != 2 || after[0].ID != id2 || after[1].ID != id3 {
		t.Fatalf("XRead must be exclusive: %v", after)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	src, clk := newTestStore()
	src.Set("s", "v", SetOpts{ExpireAt: clk.ms + 5000})
	src.Set("gone", "v", SetOpts{ExpireAt: clk.ms - 1})
	for i := 0; i < 600; i++ {
		src.Push("l", []string{fmt.Sprint(i)}, false)
		src.ZAdd("z", []ZItem{{fmt.Sprint("m", i), float64(i % 7)}})
	}
	src.GeoAdd("g", []GeoItem{{13.361389, 38.115556, "Palermo"}})
	src.XAdd("x", "7-1", []string{"b", "1", "a", "2"})
	src.XAdd("x", "7-2", []string{"c", "3"})

	dst, _ := newTestStore()
	src.Snapshot(func(args []string) { replay(t, dst, args) })
	if dst.DBSize() != 5 {
		t.Fatalf("keys: %d", dst.DBSize())
	}
	if n, _ := dst.LLen("l"); n != 600 {
		t.Fatal(n)
	}
	a, _ := src.ZRange("z", 0, -1)
	b, _ := dst.ZRange("z", 0, -1)
	if fmt.Sprint(a) != fmt.Sprint(b) {
		t.Fatal("zset differs after snapshot")
	}
	if dst.PTTL("s") != 5000 {
		t.Fatalf("TTL: %d", dst.PTTL("s"))
	}
	pa, _ := src.GeoPos("g", []string{"Palermo"})
	pb, _ := dst.GeoPos("g", []string{"Palermo"})
	if *pa[0] != *pb[0] {
		t.Fatal("geo differs")
	}
	if es, _ := dst.XRange("x", "-", "+", 0); es[0].Fields[0] != "b" || es[0].ID.String() != "7-1" {
		t.Fatal("stream order/IDs differ")
	}
	if dst.used != src.used-int64(len("gone"))-keyOverhead-1 && dst.used > src.used {
		t.Fatalf("accounting after replay: dst=%d src=%d", dst.used, src.used)
	}
}

func replay(t *testing.T, s *Store, a []string) {
	t.Helper()
	switch a[0] {
	case "SET":
		s.Set(a[1], a[2], SetOpts{})
	case "RPUSH":
		s.Push(a[1], a[2:], false)
	case "ZADD":
		var items []ZItem
		for i := 2; i < len(a); i += 2 {
			var f float64
			fmt.Sscan(a[i], &f)
			items = append(items, ZItem{a[i+1], f})
		}
		s.ZAdd(a[1], items)
	case "XADD":
		if _, err := s.XAdd(a[1], a[2], a[3:]); err != nil {
			t.Fatal(err)
		}
	case "PEXPIREAT":
		var ms int64
		fmt.Sscan(a[2], &ms)
		s.ExpireAt(a[1], ms)
	default:
		t.Fatalf("snapshot emitted unexpected command %v", a)
	}
}

func TestGeoMatchesRedisDocs(t *testing.T) {
	s, _ := newTestStore()
	s.GeoAdd("Sicily", []GeoItem{{13.361389, 38.115556, "Palermo"}, {15.087269, 37.502669, "Catania"}})
	p, _ := s.GeoPos("Sicily", []string{"Palermo", "Catania", "nope"})
	if p[2] != nil {
		t.Fatal("unknown member must be nil")
	}
	if d := GeoDistance(*p[0], *p[1]); d < 166274.15 || d > 166274.16 {
		t.Fatalf("distance %f", d)
	}
	hits, _ := s.GeoSearchRadius("Sicily", GeoPoint{Lon: 15, Lat: 37}, 200_000)
	if len(hits) != 2 || hits[0].Member != "Catania" {
		t.Fatalf("%v", hits)
	}
	if hits, _ := s.GeoSearchRadius("Sicily", GeoPoint{Lon: 15, Lat: 37}, 100_000); len(hits) != 1 {
		t.Fatalf("radius filter: %v", hits)
	}
}

// Compares the list with a simple slice using random operations.
func TestListMatchesNaiveModel(t *testing.T) {
	s, _ := newTestStore()
	var model []string
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < 20000; i++ {
		switch op := rng.Intn(5); {
		case op == 0:
			v := fmt.Sprint(i)
			s.Push("l", []string{v}, true)
			model = append([]string{v}, model...)
		case op == 1 || op == 2:
			v := fmt.Sprint(i)
			s.Push("l", []string{v}, false)
			model = append(model, v)
		case op == 3 && len(model) > 0:
			got, _ := s.Pop("l", true, 1)
			if got[0] != model[0] {
				t.Fatalf("step %d popfront %q want %q", i, got[0], model[0])
			}
			model = model[1:]
		case op == 4 && len(model) > 0:
			got, _ := s.Pop("l", false, 1)
			if got[0] != model[len(model)-1] {
				t.Fatalf("step %d popback", i)
			}
			model = model[:len(model)-1]
		}
		if n, _ := s.LLen("l"); n != len(model) {
			t.Fatalf("step %d len %d want %d", i, n, len(model))
		}
	}
	got, _ := s.LRange("l", 0, -1)
	if strings.Join(got, ",") != strings.Join(model, ",") {
		t.Fatal("final contents differ")
	}
	if s.used != int64(len("l"))+keyOverhead+s.data["l"].val.(*listVal).bytes && len(model) > 0 {
		t.Fatal("accounting")
	}
}

func TestListPushesAreAmortisedConstantTime(t *testing.T) {
	s, _ := newTestStore()
	start := time.Now()
	for i := 0; i < 300_000; i++ {
		s.Push("l", []string{"x"}, i%2 == 0)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("300k alternating pushes took %v: pushes are not O(1)", d)
	}
	for i := 0; i < 300_000; i++ {
		s.Push("q", []string{"x"}, false)
		s.Pop("q", true, 1)
	}
	if n, _ := s.LLen("q"); n != 0 || s.DBSize() != 1 {
		t.Fatal("queue pattern left residue")
	}
}
