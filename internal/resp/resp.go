// Package resp: Reads and writes RESP2, the Redis protocol.
package resp

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
)

// Limits for data coming from the network. Lengths are checked before memory is allocated.
const (
	MaxBulkLen      = 512 << 20
	MaxArrayLen     = 1 << 20
	MaxInlineLen    = 64 << 10
	MaxPayloadLen   = int64(16) << 30
	MaxRequestBytes = 512 << 20
	maxHeaderLine   = 64
	readChunk       = 32 << 10
	maxReplyDepth   = 8
)

// Returned when the input is not valid RESP. The server then closes the connection.
type ProtocolError struct{ Msg string }

func (e *ProtocolError) Error() string { return "Protocol error: " + e.Msg }

func protoErr(format string, a ...any) error {
	return &ProtocolError{Msg: fmt.Sprintf(format, a...)}
}

type Reader struct {
	br       *bufio.Reader
	maxArgs  int64
	maxBytes int64
}

func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, 16<<10), maxArgs: MaxArrayLen, maxBytes: MaxRequestBytes}
}

// Sets the biggest command this reader accepts. Clients that are not logged in get a small limit.
func (r *Reader) SetLimits(args, bytes int64) { r.maxArgs, r.maxBytes = args, bytes }

func (r *Reader) Buffered() int { return r.br.Buffered() }

func (r *Reader) Peek(n int) ([]byte, error) { return r.br.Peek(n) }

func noEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (r *Reader) readLine(max int) ([]byte, int, error) {
	var acc []byte
	n := 0
	for {
		frag, err := r.br.ReadSlice('\n')
		n += len(frag)
		if err == nil {
			line := frag
			if acc != nil {
				acc = append(acc, frag...)
				line = acc
			}
			line = bytes.TrimSuffix(line, []byte("\n"))
			line = bytes.TrimSuffix(line, []byte("\r"))
			if len(line) > max {
				return nil, n, protoErr("line too long")
			}
			return line, n, nil
		}
		if err == bufio.ErrBufferFull {
			acc = append(acc, frag...)
			if len(acc) > max {
				return nil, n, protoErr("line too long")
			}
			continue
		}
		return nil, n, err
	}
}

// Returns the arguments and the number of bytes read. Replication offsets need the exact byte
// count.
func (r *Reader) ReadCommand() ([]string, int, error) {
	first, err := r.br.Peek(1)
	if err != nil {
		return nil, 0, err
	}
	// Plain text command, for example typed in telnet.
	if first[0] != '*' {
		line, n, err := r.readLine(MaxInlineLen)
		if err != nil {
			return nil, n, err
		}
		return strings.Fields(string(line)), n, nil
	}
	line, n, err := r.readLine(maxHeaderLine)
	if err != nil {
		return nil, n, noEOF(err)
	}
	count, err := strconv.ParseInt(string(line[1:]), 10, 64)
	if err != nil || count > r.maxArgs {
		return nil, n, protoErr("invalid multibulk length")
	}
	if count <= 0 {
		return nil, n, nil
	}
	args := make([]string, 0, min(count, 64))
	total := int64(0)
	for i := int64(0); i < count; i++ {
		line, m, err := r.readLine(maxHeaderLine)
		n += m
		if err != nil {
			return nil, n, noEOF(err)
		}
		if len(line) == 0 || line[0] != '$' {
			return nil, n, protoErr("expected '$' bulk header")
		}
		size, err := strconv.ParseInt(string(line[1:]), 10, 64)
		if err != nil || size < 0 || size > MaxBulkLen {
			return nil, n, protoErr("invalid bulk length")
		}
		if total += size; total > r.maxBytes {
			return nil, n, protoErr("request too large")
		}
		data, err := r.readBulk(int(size))
		if err != nil {
			return nil, n, noEOF(err)
		}
		n += int(size) + 2
		args = append(args, string(data))
	}
	return args, n, nil
}

// Memory grows as data arrives, so a client cannot reserve 500 MB by only sending a big length.
func (r *Reader) readBulk(size int) ([]byte, error) {
	buf := make([]byte, 0, min(size, 4096))
	for len(buf) < size {
		chunk := min(size-len(buf), readChunk)
		old := len(buf)
		buf = slices.Grow(buf, chunk)[:old+chunk]
		if _, err := io.ReadFull(r.br, buf[old:]); err != nil {
			return nil, err
		}
	}
	var crlf [2]byte
	if _, err := io.ReadFull(r.br, crlf[:]); err != nil {
		return nil, err
	}
	if crlf[0] != '\r' || crlf[1] != '\n' {
		return nil, protoErr("missing CRLF after bulk string")
	}
	return buf, nil
}

// Reads a replication snapshot. Unlike a bulk string it has no CRLF at the end.
func (r *Reader) ReadPayload() ([]byte, error) {
	line, _, err := r.readLine(maxHeaderLine)
	if err != nil {
		return nil, err
	}
	if len(line) < 2 || line[0] != '$' {
		return nil, protoErr("expected '$' payload header, got %q", line)
	}
	size, err := strconv.ParseInt(string(line[1:]), 10, 64)
	if err != nil || size < 0 || size > MaxPayloadLen {
		return nil, protoErr("invalid payload length")
	}
	buf := make([]byte, 0, min(int(size), 4096))
	for len(buf) < int(size) {
		chunk := min(int(size)-len(buf), readChunk)
		old := len(buf)
		buf = slices.Grow(buf, chunk)[:old+chunk]
		if _, err := io.ReadFull(r.br, buf[old:]); err != nil {
			return nil, noEOF(err)
		}
	}
	return buf, nil
}

// One parsed reply. Kind is '+', '-', ':', '$' or '*'.
type Value struct {
	Kind byte
	Str  string
	Int  int64
	Arr  []Value
	Null bool
}

func (r *Reader) ReadValue() (Value, error) { return r.readValue(0) }

func (r *Reader) readValue(depth int) (Value, error) {
	if depth > maxReplyDepth {
		return Value{}, protoErr("reply nested too deeply")
	}
	line, _, err := r.readLine(MaxInlineLen)
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, protoErr("empty reply line")
	}
	kind, rest := line[0], string(line[1:])
	switch kind {
	case '+', '-':
		return Value{Kind: kind, Str: rest}, nil
	case ':':
		n, err := strconv.ParseInt(rest, 10, 64)
		if err != nil {
			return Value{}, protoErr("bad integer reply")
		}
		return Value{Kind: kind, Int: n}, nil
	case '$':
		n, err := strconv.ParseInt(rest, 10, 64)
		if err != nil || n > MaxBulkLen {
			return Value{}, protoErr("bad bulk length")
		}
		if n < 0 {
			return Value{Kind: kind, Null: true}, nil
		}
		data, err := r.readBulk(int(n))
		if err != nil {
			return Value{}, noEOF(err)
		}
		return Value{Kind: kind, Str: string(data)}, nil
	case '*':
		n, err := strconv.ParseInt(rest, 10, 64)
		if err != nil || n > MaxArrayLen {
			return Value{}, protoErr("bad array length")
		}
		if n < 0 {
			return Value{Kind: kind, Null: true}, nil
		}
		arr := make([]Value, 0, min(n, 64))
		for i := int64(0); i < n; i++ {
			v, err := r.readValue(depth + 1)
			if err != nil {
				return Value{}, noEOF(err)
			}
			arr = append(arr, v)
		}
		return Value{Kind: kind, Arr: arr}, nil
	}
	return Value{}, protoErr("unknown reply type %q", kind)
}

// Replaces line breaks so user input cannot add a fake reply.
func appendClean(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\r' || c == '\n' {
			c = ' '
		}
		dst = append(dst, c)
	}
	return dst
}

func AppendSimple(dst []byte, s string) []byte {
	dst = append(dst, '+')
	dst = appendClean(dst, s)
	return append(dst, '\r', '\n')
}

func AppendError(dst []byte, s string) []byte {
	dst = append(dst, '-')
	dst = appendClean(dst, s)
	return append(dst, '\r', '\n')
}

func AppendInt(dst []byte, n int64) []byte {
	dst = append(dst, ':')
	dst = strconv.AppendInt(dst, n, 10)
	return append(dst, '\r', '\n')
}

func AppendBulk(dst []byte, s string) []byte {
	dst = append(dst, '$')
	dst = strconv.AppendInt(dst, int64(len(s)), 10)
	dst = append(dst, '\r', '\n')
	dst = append(dst, s...)
	return append(dst, '\r', '\n')
}

func AppendNullBulk(dst []byte) []byte  { return append(dst, "$-1\r\n"...) }
func AppendNullArray(dst []byte) []byte { return append(dst, "*-1\r\n"...) }

func AppendArrayLen(dst []byte, n int) []byte {
	dst = append(dst, '*')
	dst = strconv.AppendInt(dst, int64(n), 10)
	return append(dst, '\r', '\n')
}

func AppendBulkArray(dst []byte, ss []string) []byte {
	dst = AppendArrayLen(dst, len(ss))
	for _, s := range ss {
		dst = AppendBulk(dst, s)
	}
	return dst
}

// Encodes a command for the AOF and for replicas.
func AppendCommand(dst []byte, args []string) []byte { return AppendBulkArray(dst, args) }

func EncodeCommand(args ...string) []byte { return AppendCommand(nil, args) }
