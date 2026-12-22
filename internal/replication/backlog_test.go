package replication

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestBacklogBasics(t *testing.T) {
	b := NewBacklog(10)
	b.Append([]byte("abcd"))
	if b.Start() != 0 || b.End() != 4 || string(b.CopyFrom(0)) != "abcd" || string(b.CopyFrom(2)) != "cd" {
		t.Fatal("basic")
	}
	b.Append([]byte("efghij"))
	if string(b.CopyFrom(0)) != "abcdefghij" {
		t.Fatalf("%q", b.CopyFrom(0))
	}
	b.Append([]byte("kl"))
	if b.Start() != 2 || string(b.CopyFrom(2)) != "cdefghijkl" {
		t.Fatalf("start=%d %q", b.Start(), b.CopyFrom(2))
	}
	if b.Contains(1) || b.CopyFrom(1) != nil {
		t.Fatal("offset older than the window must not be served")
	}
	if !b.Contains(12) || len(b.CopyFrom(12)) != 0 {
		t.Fatal("an up-to-date replica gets an empty tail")
	}
	if b.Contains(13) {
		t.Fatal("offset from the future")
	}
	b.Append(bytes.Repeat([]byte("z"), 25))
	if string(b.CopyFrom(b.Start())) != "zzzzzzzzzz" || b.End() != 37 {
		t.Fatalf("%q %d", b.CopyFrom(b.Start()), b.End())
	}
}

// Compares the ring buffer with a simple slice using random data.
func TestBacklogMatchesNaiveModel(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	b := NewBacklog(64)
	var all []byte
	for i := 0; i < 2000; i++ {
		chunk := make([]byte, rng.Intn(40))
		rng.Read(chunk)
		b.Append(chunk)
		all = append(all, chunk...)
		start := max(0, len(all)-64)
		if b.Start() != int64(start) || b.End() != int64(len(all)) {
			t.Fatalf("window mismatch at %d", i)
		}
		off := int64(start + rng.Intn(len(all)-start+1))
		if !bytes.Equal(b.CopyFrom(off), all[off:]) {
			t.Fatalf("CopyFrom(%d) wrong at iteration %d", off, i)
		}
	}
}
