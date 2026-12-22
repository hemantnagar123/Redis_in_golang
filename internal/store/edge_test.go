package store

import "testing"

func TestStreamSequenceDoesNotWrap(t *testing.T) {
	for _, spec := range []string{"5-*", "*"} {
		s := New()
		s.SetClock(func() int64 { return 5 })
		if _, err := s.XAdd("s", "5-18446744073709551615", []string{"f", "v"}); err != nil {
			t.Fatal(err)
		}
		id, err := s.XAdd("s", spec, []string{"f", "v"})
		if err == nil && !(StreamID{Ms: 5, Seq: 1<<64 - 1}).Less(id) {
			t.Fatalf("%s: new id %s is not greater than the last id", spec, id)
		}
	}
}

func TestLoggedCommandsIgnoreLocalClock(t *testing.T) {
	s := New()
	now := int64(1000)
	s.SetClock(func() int64 { return now })
	s.SetReplica(true)
	s.SetApplying(true)
	s.Push("l", []string{"a"}, false)
	s.ExpireAt("l", 1010)
	now = 1020
	s.Push("l", []string{"b"}, false)
	s.ExpireAt("l", 5000)
	s.SetApplying(false)
	if n, _ := s.LLen("l"); n != 2 {
		t.Fatalf("replica has %d items, master has 2", n)
	}
}
