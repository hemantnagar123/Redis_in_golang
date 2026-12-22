// Package persistence: Append-only file (AOF). Every write command is added to this file, and the
// file is replayed on startup.
package persistence

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"redis-from-scratch-go/internal/resp"
)

// When to call fsync: on every write, once per second, or never (the OS decides).
type Policy int

const (
	Always Policy = iota
	EverySec
	No
)

func ParsePolicy(s string) (Policy, error) {
	switch s {
	case "always":
		return Always, nil
	case "everysec":
		return EverySec, nil
	case "no":
		return No, nil
	}
	return 0, fmt.Errorf("unknown appendfsync policy %q", s)
}

type AOF struct {
	// syncMu protects the file during fsync. Take it before mu.
	syncMu sync.Mutex
	mu     sync.Mutex
	f      *os.File
	bw     *bufio.Writer
	path   string
	policy Policy
	// size includes bytes that are still in the buffer.
	size int64
	// dirty is true if there is data that was not fsynced yet.
	dirty bool
	// After the first disk error no more writes are accepted.
	err error

	hist *History
	// Time of the last command in the log.
	lastMs int64
	// copying is true while a full copy from the master is written. It gets no times.
	copying bool

	stop chan struct{}
	wg   sync.WaitGroup
}

// O_APPEND is not used because Windows then refuses to truncate the file.
func openForAppend(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// Open opens the log. keepBytes is how much old log data is kept after a rewrite.
func Open(path string, policy Policy, keepBytes int64) (*AOF, error) {
	hist, err := openHistory(path, keepBytes)
	if err != nil {
		return nil, err
	}
	f, err := openForAppend(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	a := &AOF{f: f, bw: bufio.NewWriterSize(f, 64<<10), path: path, policy: policy, size: st.Size(), hist: hist, stop: make(chan struct{})}
	if policy == EverySec {
		a.wg.Add(1)
		go a.syncLoop()
	}
	return a, nil
}

func (a *AOF) syncLoop() {
	defer a.wg.Done()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			_ = a.Sync()
		case <-a.stop:
			return
		}
	}
}

// Adds an encoded command to the buffer. ms is the current time.
func (a *AOF) Append(b []byte, ms int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	// The time only goes forward, even if somebody changes the clock of the computer.
	if ms > a.lastMs && !a.copying {
		a.lastMs = ms
		a.writeLocked(appendMark(nil, timeMark, ms))
	}
	a.writeLocked(b)
}

func (a *AOF) writeLocked(b []byte) {
	if a.err != nil {
		return
	}
	if _, err := a.bw.Write(b); err != nil {
		a.err = err
		return
	}
	a.size += int64(len(b))
	a.dirty = true
}

func (a *AOF) flushLocked() error {
	if a.err != nil {
		return a.err
	}
	if err := a.bw.Flush(); err != nil {
		a.err = err
	}
	return a.err
}

// Writes the buffer to the OS. This data survives a process crash but not a power cut.
func (a *AOF) Flush() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.flushLocked()
}

// Writes the buffer and calls fsync. fsync runs without holding mu, so other clients can keep
// appending.
func (a *AOF) Sync() error {
	a.syncMu.Lock()
	defer a.syncMu.Unlock()
	a.mu.Lock()
	err := a.flushLocked()
	f, dirty := a.f, a.dirty
	a.dirty = false
	a.mu.Unlock()
	if err != nil || !dirty {
		return err
	}
	if err := f.Sync(); err != nil {
		a.mu.Lock()
		a.err = err
		a.mu.Unlock()
		return err
	}
	return nil
}

// Called before replies are sent to the client.
func (a *AOF) AfterBatch() error {
	if a.policy == Always {
		return a.Sync()
	}
	return a.Flush()
}

func (a *AOF) Err() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.err
}

func (a *AOF) Size() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.size
}

func (a *AOF) History() *History { return a.hist }

// HistoryErr tells why the old log could not be kept during the last rewrite.
func (a *AOF) HistoryErr() error {
	a.hist.mu.RLock()
	defer a.hist.mu.RUnlock()
	return a.hist.err
}

// Segments returns all log files, oldest first. The size of the current one only counts data that
// can already be read.
func (a *AOF) Segments() []Segment {
	a.mu.Lock()
	defer a.mu.Unlock()
	_ = a.flushLocked()
	a.hist.mu.RLock()
	defer a.hist.mu.RUnlock()
	return append(slices.Clone(a.hist.old), Segment{Seq: a.hist.cur, Size: a.size - int64(a.bw.Buffered())})
}

type LoadResult struct {
	Commands int
	// File where unreadable data was saved, empty if there was none.
	SavedTail string
	// Number of bytes removed from the end of the file.
	TruncatedBytes int64
}

// Replays the file. Anything after the last complete command is cut off.
func (a *AOF) Load(apply func(args []string)) (LoadResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var res LoadResult
	rf, err := os.Open(a.path)
	if err != nil {
		return res, err
	}
	rd := resp.NewReader(rf)
	var good int64
	// Where an open MULTI starts, or -1 if none is open.
	txStart := int64(-1)
	corrupt := false
	for {
		first, err := rd.Peek(1)
		if err == io.EOF {
			break
		}
		// first points into the read buffer and is not valid after the next read.
		mark := err == nil && first[0] == '#'
		if err == nil && first[0] != '*' && !mark {
			corrupt = true
			break
		}
		args, n, err := rd.ReadCommand()
		if err != nil {
			var pe *resp.ProtocolError
			if errors.As(err, &pe) {
				corrupt = true
				break
			}
			if errors.Is(err, io.ErrUnexpectedEOF) || err == io.EOF {
				break
			}
			rf.Close()
			return res, err
		}
		if mark {
			if len(args) != 1 {
				corrupt = true
				break
			}
			ms, _, ok := parseMark(args[0])
			if !ok {
				corrupt = true
				break
			}
			a.lastMs = max(a.lastMs, ms)
			good += int64(n)
			continue
		}
		start := good
		good += int64(n)
		if len(args) > 0 {
			switch strings.ToUpper(args[0]) {
			case "MULTI":
				txStart = start
			case "EXEC":
				txStart = -1
			}
			apply(args)
			res.Commands++
		}
	}
	rf.Close()
	// A MULTI without EXEC was cut by a crash. Remove it, or later commands would be read as part of
	// it.
	if txStart >= 0 {
		good = txStart
	}
	if cut := a.size - good; cut > 0 {
		if corrupt {
			name, err := a.saveTail(good)
			if err != nil {
				return res, fmt.Errorf("saving corrupt AOF tail: %w", err)
			}
			res.SavedTail = name
		}
		if err := a.f.Truncate(good); err != nil {
			return res, fmt.Errorf("truncating corrupt AOF tail: %w", err)
		}
		a.size = good
		res.TruncatedBytes = cut
	}
	// New commands must be written right after the last good one.
	if _, err := a.f.Seek(good, io.SeekStart); err != nil {
		return res, err
	}
	return res, nil
}

// Copies unreadable data to a separate file before it is cut off.
func (a *AOF) saveTail(from int64) (string, error) {
	name := fmt.Sprintf("%s.corrupt-%d", a.path, time.Now().UnixNano())
	out, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return "", err
	}
	_, err = io.Copy(out, io.NewSectionReader(a.f, from, a.size-from))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	return name, err
}

// Writes a new, smaller file with only the current data and swaps it with the old one, which is kept
// as history. The caller must hold the server lock.
func (a *AOF) Rewrite(ms int64, fill func(emit func(args []string))) error {
	a.syncMu.Lock()
	defer a.syncMu.Unlock()
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.flushLocked(); err != nil {
		return err
	}
	tmp := a.path + ".rewrite"
	nf, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(nf, 64<<10)
	written := int64(0)
	var werr error
	var scratch []byte
	fill(func(args []string) {
		if werr != nil {
			return
		}
		scratch = resp.AppendCommand(scratch[:0], args)
		n, err := bw.Write(scratch)
		written += int64(n)
		werr = err
	})
	a.lastMs = max(a.lastMs, ms)
	if werr == nil {
		n, err := bw.Write(appendMark(nil, baseMark, a.lastMs))
		written += int64(n)
		werr = err
	}
	if werr == nil {
		werr = bw.Flush()
	}
	if werr == nil {
		werr = nf.Sync()
	}
	if cerr := nf.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		os.Remove(tmp)
		return werr
	}
	return a.swapLocked(tmp, written)
}

// Replaces the log with the file tmp. The caller holds syncMu and mu.
func (a *AOF) swapLocked(tmp string, size int64) error {
	// Windows cannot replace an open file, so close it first.
	a.f.Close()
	err := a.hist.swap(tmp, a.size)
	if err != nil {
		os.Remove(tmp)
	} else {
		syncDir(a.path)
		a.size, a.dirty = size, false
	}
	f, oerr := openForAppend(a.path)
	if oerr != nil {
		a.err = oerr
		return oerr
	}
	a.f = f
	a.bw = bufio.NewWriterSize(f, 64<<10)
	return err
}

// Reset starts an empty log. A replica does this before loading a full copy from the master, and
// calls CopyDone after it.
func (a *AOF) Reset() error {
	a.syncMu.Lock()
	defer a.syncMu.Unlock()
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.flushLocked(); err != nil {
		return err
	}
	tmp := a.path + ".rewrite"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err == nil {
		err = f.Close()
	}
	if err == nil {
		err = a.swapLocked(tmp, 0)
	}
	if err == nil {
		a.copying = true
	}
	return err
}

// CopyDone marks the end of a full copy. Everything after it is a normal change with a time.
func (a *AOF) CopyDone(ms int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.copying = false
	a.lastMs = max(a.lastMs, ms)
	a.writeLocked(appendMark(nil, baseMark, a.lastMs))
}

func (a *AOF) Close() error {
	select {
	case <-a.stop:
	default:
		close(a.stop)
	}
	a.wg.Wait()
	err := a.Sync()
	a.mu.Lock()
	defer a.mu.Unlock()
	if cerr := a.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// fsync the folder so the rename is also saved on disk.
func syncDir(path string) {
	if d, err := os.Open(filepath.Dir(path)); err == nil {
		_ = d.Sync()
		d.Close()
	}
}
