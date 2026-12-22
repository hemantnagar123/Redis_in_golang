// Package replication: Ring buffer with the latest bytes sent to replicas.
package replication

// A replica that reconnects can continue from its last offset if that offset is still in the
// buffer.
type Backlog struct {
	buf []byte
	// pos is where the next byte is written.
	pos int
	// n is the number of valid bytes.
	n int
	// end is the total number of bytes ever written.
	end int64
}

func NewBacklog(size int) *Backlog {
	if size < 1 {
		size = 1
	}
	return &Backlog{buf: make([]byte, size)}
}

func (b *Backlog) End() int64 { return b.end }

func (b *Backlog) Start() int64 { return b.end - int64(b.n) }

func (b *Backlog) Len() int { return b.n }

func (b *Backlog) Size() int { return len(b.buf) }

func (b *Backlog) Append(p []byte) {
	b.end += int64(len(p))
	if len(p) >= len(b.buf) {
		copy(b.buf, p[len(p)-len(b.buf):])
		b.pos, b.n = 0, len(b.buf)
		return
	}
	b.n = min(len(b.buf), b.n+len(p))
	for len(p) > 0 {
		c := copy(b.buf[b.pos:], p)
		p = p[c:]
		b.pos = (b.pos + c) % len(b.buf)
	}
}

func (b *Backlog) Contains(off int64) bool { return off >= b.Start() && off <= b.end }

// Returns everything from off to the end, or nil if off is too old.
func (b *Backlog) CopyFrom(off int64) []byte {
	if !b.Contains(off) {
		return nil
	}
	want := int(b.end - off)
	out := make([]byte, want)
	start := (b.pos - want + 2*len(b.buf)) % len(b.buf)
	c := copy(out, b.buf[start:])
	if c < want {
		copy(out[c:], b.buf[:want-c])
	}
	return out
}
