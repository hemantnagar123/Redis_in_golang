package persistence

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// ErrGone means that this part of the history was deleted to save space.
var ErrGone = errors.New("this part of the history was deleted to save space")

var errBadLog = errors.New("the log contains data that cannot be read")

// Lines in the log that are not commands. "#TS:ms" is the time of the commands after it.
// "#BASE:ms" ends the full copy of the data at the start of a rewritten file.
const (
	timeMark = "#TS:"
	baseMark = "#BASE:"
)

func appendMark(dst []byte, mark string, ms int64) []byte {
	return append(strconv.AppendInt(append(dst, mark...), ms, 10), "\r\n"...)
}

func parseMark(line string) (ms int64, base, ok bool) {
	v, base := strings.CutPrefix(line, baseMark)
	if !base {
		if v, ok = strings.CutPrefix(line, timeMark); !ok {
			return 0, false, false
		}
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	return ms, base, err == nil && ms >= 0
}

// Segment is one log file. The newest one is the file that is being written now. Each file can
// rebuild the data without the others, because it starts with a full copy or with nothing.
type Segment struct {
	Seq  int
	Size int64
}

// History keeps the old log files when the log is rewritten.
type History struct {
	path string
	// Maximum total size of the old files in bytes.
	limit int64

	// Held while files are renamed or deleted, because Windows cannot replace an open file. Readers
	// only hold it for one short read, so they never block writes for long.
	mu  sync.RWMutex
	old []Segment
	cur int
	// Why the last old file could not be kept, or nil.
	err error
}

func openHistory(path string, limit int64) (*History, error) {
	h := &History{path: path, limit: limit, cur: 1}
	files, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	now, _ := os.Stat(path)
	for _, f := range files {
		num, ok := strings.CutPrefix(f.Name(), filepath.Base(path)+".history-")
		seq, err := strconv.Atoi(num)
		if !ok || err != nil || seq < 1 {
			continue
		}
		st, err := os.Stat(h.name(seq))
		if err != nil {
			return nil, err
		}
		// A crash during a rewrite can leave a second name for the current file. Remove that name.
		if os.SameFile(st, now) {
			if err := os.Remove(h.name(seq)); err != nil {
				return nil, err
			}
			continue
		}
		h.old = append(h.old, Segment{Seq: seq, Size: st.Size()})
		h.cur = max(h.cur, seq+1)
	}
	slices.SortFunc(h.old, func(a, b Segment) int { return a.Seq - b.Seq })
	h.prune()
	return h, nil
}

func (h *History) name(seq int) string { return fmt.Sprintf("%s.history-%06d", h.path, seq) }

// Deletes the oldest files until the rest fits into the limit.
func (h *History) prune() {
	total := int64(0)
	for _, s := range h.old {
		total += s.Size
	}
	for len(h.old) > 0 && total > h.limit {
		if err := os.Remove(h.name(h.old[0].Seq)); err != nil && !errors.Is(err, os.ErrNotExist) {
			h.err = err
			return
		}
		total -= h.old[0].Size
		h.old = h.old[1:]
	}
}

// Replaces the current log with the file tmp and keeps the old one. The old file first gets a second
// name, so at every moment there is a complete log on disk, even if the computer stops here.
// The log must be closed.
func (h *History) swap(tmp string, size int64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.err = nil
	kept := false
	if size > 0 && size <= h.limit {
		if err := os.Link(h.path, h.name(h.cur)); err != nil {
			h.err = fmt.Errorf("keeping the old log: %w", err)
		} else {
			kept = true
		}
	}
	if err := os.Rename(tmp, h.path); err != nil {
		if kept {
			os.Remove(h.name(h.cur))
		}
		return err
	}
	if kept {
		h.old = append(h.old, Segment{Seq: h.cur, Size: size})
	}
	h.cur++
	h.prune()
	return nil
}

func (h *History) readAt(seq int, p []byte, off int64) (int, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	name := h.path
	if seq != h.cur {
		if !slices.ContainsFunc(h.old, func(s Segment) bool { return s.Seq == seq }) {
			return 0, ErrGone
		}
		name = h.name(seq)
	}
	f, err := os.Open(name)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	n, err := f.ReadAt(p, off)
	if n > 0 {
		err = nil
	}
	return n, err
}

type segReader struct {
	h       *History
	seq     int
	off, to int64
}

func (r *segReader) Read(p []byte) (int, error) {
	if r.off >= r.to {
		return 0, io.EOF
	}
	n, err := r.h.readAt(r.seq, p[:min(int64(len(p)), r.to-r.off)], r.off)
	r.off += int64(n)
	return n, err
}

// LogCmd is one command in the log. Base is true for the line that ends the full copy of the data;
// it has no arguments.
type LogCmd struct {
	Off, End int64
	// Unix milliseconds, or 0 in logs from before times were saved.
	Time int64
	Base bool
	Args []string
}

// How much of each argument Scan keeps.
const (
	// Only the command name. This is much faster, because the other data is skipped.
	NameOnly = 0
	Full     = -1
)

// Scan reads one log file from byte from to byte to and calls fn for each command, until fn returns
// false. ms is the time before the first command. A command that is cut at the end is ignored.
func (h *History) Scan(seq int, from, to, ms int64, keep int, fn func(c LogCmd) bool) error {
	br := bufio.NewReaderSize(&segReader{h: h, seq: seq, off: from, to: to}, int(max(4096, min(256<<10, to-from))))
	for off := from; off < to; {
		c, err := readLogCmd(br, keep)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil
		}
		if err != nil {
			return err
		}
		c.Off, off = off, off+c.End
		c.End = off
		if c.Args == nil {
			ms = c.Time
			if !c.Base {
				continue
			}
		}
		c.Time = ms
		if !fn(c) {
			return nil
		}
	}
	return nil
}

// End is the number of bytes that were read.
func readLogCmd(br *bufio.Reader, keep int) (c LogCmd, err error) {
	line := func() (string, error) {
		b, err := br.ReadSlice('\n')
		c.End += int64(len(b))
		if err == bufio.ErrBufferFull {
			err = errBadLog
		}
		return strings.TrimSuffix(string(b), "\r\n"), err
	}
	first, err := line()
	if err != nil {
		return c, err
	}
	if strings.HasPrefix(first, "#") {
		var ok bool
		if c.Time, c.Base, ok = parseMark(first); !ok {
			return c, errBadLog
		}
		return c, nil
	}
	count, err := strconv.Atoi(strings.TrimPrefix(first, "*"))
	if err != nil || count < 1 || first[0] != '*' {
		return c, errBadLog
	}
	for i := 0; i < count; i++ {
		head, err := line()
		if err != nil {
			return c, err
		}
		size, err := strconv.Atoi(strings.TrimPrefix(head, "$"))
		if err != nil || size < 0 {
			return c, errBadLog
		}
		n := size
		if keep >= 0 && i > 0 {
			n = min(size, keep)
		}
		if i == 0 || keep != NameOnly {
			b, err := readFull(br, n)
			if err != nil {
				return c, err
			}
			c.Args = append(c.Args, string(b))
		}
		// The rest of the argument and the line end.
		if _, err := br.Discard(size - n + 2); err != nil {
			return c, err
		}
		c.End += int64(size) + 2
	}
	return c, nil
}

// Memory for large values grows as data arrives, so a damaged length cannot reserve too much.
func readFull(r io.Reader, n int) ([]byte, error) {
	if n > 1<<20 {
		b, err := io.ReadAll(io.LimitReader(r, int64(n)))
		if err == nil && len(b) < n {
			err = io.ErrUnexpectedEOF
		}
		return b, err
	}
	b := make([]byte, n)
	_, err := io.ReadFull(r, b)
	return b, err
}
