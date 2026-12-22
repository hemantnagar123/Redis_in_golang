package server

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"redis-from-scratch-go/internal/replication"
	"redis-from-scratch-go/internal/resp"
)

const (
	replKeepBuf    = 1 << 20
	replWriteChunk = 1 << 20
	// A replica with more unsent data than this is disconnected.
	replMaxPending   = 256 << 20
	replPingInterval = 10 * time.Second
	replReadTimeout  = 30 * time.Second
)

type replState struct {
	id       string
	backlog  *replication.Backlog
	replicas map[*replicaConn]struct{}
}

func newReplState(backlogSize int) *replState {
	b := make([]byte, 20)
	_, _ = rand.Read(b)
	return &replState{id: hex.EncodeToString(b), backlog: replication.NewBacklog(backlogSize), replicas: map[*replicaConn]struct{}{}}
}

func (r *replState) offset() int64 { return r.backlog.End() }

// Adds data to the backlog and to the queue of each replica.
func (r *replState) feed(s *Server, b []byte) {
	r.backlog.Append(b)
	for rc := range r.replicas {
		if !rc.enqueue(b) {
			s.log.Warn("replica output buffer overflow; dropping replica", "replica", rc.c.addr)
			s.dropReplica(rc)
		}
	}
}

// A replica connected to this master.
type replicaConn struct {
	c    *Client
	ack  atomic.Int64
	port string
	done chan struct{}
	once sync.Once

	mu   sync.Mutex
	buf  []byte
	wake chan struct{}
}

// Returns false if the replica is too far behind.
func (r *replicaConn) enqueue(b []byte) bool {
	r.mu.Lock()
	ok := len(r.buf)+len(b) <= replMaxPending
	if ok {
		r.buf = append(r.buf, b...)
	}
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
	return ok
}

// Returns all queued data and reuses the old buffer if it is not too big.
func (r *replicaConn) take(spare []byte) []byte {
	if cap(spare) > replKeepBuf {
		spare = nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.buf
	r.buf = spare[:0]
	return b
}

// Sends in parts, each with its own deadline, so a big snapshot does not time out.
func (r *replicaConn) send(b []byte) error {
	for len(b) > 0 {
		n := min(len(b), replWriteChunk)
		_ = r.c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		if _, err := r.c.conn.Write(b[:n]); err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func (s *Server) dropReplica(r *replicaConn) {
	delete(s.repl.replicas, r)
	r.once.Do(func() {
		close(r.done)
		r.c.close()
	})
}

// Sends the first reply and snapshot, then everything that is queued.
func (s *Server) replicaWriter(r *replicaConn, first ...[]byte) {
	defer s.wg.Done()
	fail := func() {
		s.mu.Lock()
		s.dropReplica(r)
		s.mu.Unlock()
	}
	for i, b := range first {
		if r.send(b) != nil {
			fail()
			return
		}
		first[i] = nil
	}
	var b []byte
	for {
		select {
		case <-r.wake:
			b = r.take(b)
			if r.send(b) != nil {
				fail()
				return
			}
		case <-r.done:
			return
		case <-s.stopCh:
			return
		}
	}
}

func (s *Server) snapshotBytes() []byte {
	var buf []byte
	s.st.Snapshot(func(args []string) { buf = resp.AppendCommand(buf, args) })
	return buf
}

// PSYNC id offset. Continues from the offset if the backlog still has it, otherwise sends a full
// copy of the data.
func cmdPsync(x *ctx) {
	s, c := x.s, x.c
	if s.isReplica {
		x.errMsg("ERR PSYNC is not supported by a replica")
		return
	}
	if c.replica != nil {
		return
	}
	reqID := x.args[1]
	reqOff, err := strconv.ParseInt(x.args[2], 10, 64)
	rc := &replicaConn{c: c, port: c.replPort, wake: make(chan struct{}, 1), done: make(chan struct{})}
	var first [][]byte
	if err == nil && reqID == s.repl.id && s.repl.backlog.Contains(reqOff) {
		first = [][]byte{[]byte("+CONTINUE " + s.repl.id + "\r\n"), s.repl.backlog.CopyFrom(reqOff)}
		s.stats.partialSyncs.Add(1)
	} else {
		snap := s.snapshotBytes()
		head := fmt.Sprintf("+FULLRESYNC %s %d\r\n$%d\r\n", s.repl.id, s.repl.offset(), len(snap))
		first = [][]byte{[]byte(head), snap}
		s.stats.fullSyncs.Add(1)
	}
	// Same lock as the snapshot above, so no write is missed or sent twice.
	s.repl.replicas[rc] = struct{}{}
	c.replica, c.silent = rc, true
	s.wg.Add(1)
	go s.replicaWriter(rc, first...)
}

func cmdReplconf(x *ctx) {
	c := x.c
	switch strings.ToLower(x.args[1]) {
	case "ack":
		if c.replica != nil && len(x.args) >= 3 {
			if n, ok := parseInt(x.args[2]); ok {
				c.replica.ack.Store(n)
			}
		}
	case "listening-port":
		c.replPort = truncate(x.args[2], 8)
		x.ok()
	default:
		x.ok()
	}
}

// WAIT n ms: wait until n replicas have received all writes so far.
func cmdWait(x *ctx) {
	s := x.s
	if s.isReplica {
		x.errMsg("ERR WAIT cannot be used with replica instances.")
		return
	}
	n, ok1 := parseInt(x.args[1])
	ms, ok2 := parseInt(x.args[2])
	if !ok1 || !ok2 || n < 0 || ms < 0 {
		x.notInt()
		return
	}
	target := s.repl.offset()
	if got := s.ackedReplicas(target); got >= int(n) {
		x.integer(int64(got))
		return
	}
	// Ask the replicas for their offset now instead of waiting for the next report.
	s.repl.feed(s, resp.EncodeCommand("REPLCONF", "GETACK", "*"))
	x.wait = &waitReq{numReplicas: int(n), timeout: millis(ms), target: target}
}

func (s *Server) ackedReplicas(target int64) int {
	n := 0
	for r := range s.repl.replicas {
		if r.ack.Load() >= target {
			n++
		}
	}
	return n
}

func (s *Server) waitForReplicas(x *ctx) []byte {
	closed, stop := x.c.watchClose()
	defer stop()
	var timeout <-chan time.Time
	if x.wait.timeout > 0 {
		t := time.NewTimer(x.wait.timeout)
		defer t.Stop()
		timeout = t.C
	}
	tick := time.NewTicker(2 * time.Millisecond)
	defer tick.Stop()
	expired := false
	for {
		s.mu.Lock()
		got := s.ackedReplicas(x.wait.target)
		s.mu.Unlock()
		if expired || got >= x.wait.numReplicas {
			return resp.AppendInt(nil, int64(got))
		}
		select {
		case <-tick.C:
		case <-timeout:
			expired = true
		case <-closed:
			x.c.closeAfter = true
			return nil
		case <-s.stopCh:
			x.c.closeAfter = true
			return nil
		}
	}
}

// Replicas treat a long silence as a dead master, so send a PING now and then.
func (s *Server) replPingLoop() {
	t := time.NewTicker(replPingInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			s.mu.Lock()
			if !s.isReplica && len(s.repl.replicas) > 0 {
				s.repl.feed(s, resp.EncodeCommand("PING"))
			}
			s.mu.Unlock()
		case <-s.stopCh:
			return
		}
	}
}

// Used when this server is a replica.
type replicaState struct {
	replID string
	offset int64
	linkUp bool
	conn   net.Conn
}

// Connects to the master and reconnects with a growing delay when the link breaks.
func (s *Server) replicaLoop() {
	host, port, _ := s.cfg.MasterHostPort()
	backoff := 250 * time.Millisecond
	for !s.closing.Load() {
		linked, err := s.syncWithMaster(net.JoinHostPort(host, port))
		if s.closing.Load() {
			return
		}
		if linked {
			backoff = 250 * time.Millisecond
		}
		s.log.Warn("replication link down", "master", host+":"+port, "err", err)
		select {
		case <-time.After(backoff):
		case <-s.stopCh:
			return
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

// One connection to the master: log in, get the missing data, then apply the live stream.
func (s *Server) syncWithMaster(addr string) (linked bool, err error) {
	d := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 15 * time.Second}
	conn, err := d.Dial("tcp", addr)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	s.mu.Lock()
	s.rs.conn = conn
	id, off := s.rs.replID, s.rs.offset
	if id == "" {
		id, off = "?", -1
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.rs.linkUp = false
		s.mu.Unlock()
	}()

	rd := resp.NewReader(conn)
	var wmu sync.Mutex
	send := func(args ...string) error {
		wmu.Lock()
		defer wmu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		_, err := conn.Write(resp.EncodeCommand(args...))
		return err
	}
	expect := func(what string) (resp.Value, error) {
		_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		v, err := rd.ReadValue()
		if err != nil {
			return v, fmt.Errorf("%s: %w", what, err)
		}
		if v.Kind == '-' {
			return v, fmt.Errorf("%s: master replied %s", what, v.Str)
		}
		return v, nil
	}
	if s.cfg.MasterAuth != "" {
		if err := send("AUTH", s.cfg.MasterAuth); err != nil {
			return linked, err
		}
		if _, err := expect("AUTH"); err != nil {
			return linked, err
		}
	}
	if err := send("PING"); err != nil {
		return linked, err
	}
	if _, err := expect("PING"); err != nil {
		return linked, err
	}
	if err := send("REPLCONF", "listening-port", strconv.Itoa(s.listenPort())); err != nil {
		return linked, err
	}
	if _, err := expect("REPLCONF"); err != nil {
		return linked, err
	}
	if err := send("PSYNC", id, strconv.FormatInt(off, 10)); err != nil {
		return linked, err
	}
	v, err := expect("PSYNC")
	if err != nil {
		return linked, err
	}
	f := strings.Fields(v.Str)
	switch {
	case len(f) == 3 && f[0] == "FULLRESYNC":
		moff, err := strconv.ParseInt(f[2], 10, 64)
		if err != nil {
			return linked, fmt.Errorf("bad FULLRESYNC offset")
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Minute))
		payload, err := rd.ReadPayload()
		if err != nil {
			return linked, fmt.Errorf("reading snapshot: %w", err)
		}
		if err := s.applySnapshot(payload, f[1], moff); err != nil {
			return linked, fmt.Errorf("applying snapshot: %w", err)
		}
		s.log.Info("full resync complete", "keys", s.dbSize(), "offset", moff)
	case len(f) >= 1 && f[0] == "CONTINUE":
		if len(f) == 2 {
			s.mu.Lock()
			s.rs.replID = f[1]
			s.mu.Unlock()
		}
		s.log.Info("partial resync accepted", "offset", off)
	default:
		return linked, fmt.Errorf("unexpected PSYNC reply %q", v.Str)
	}
	s.mu.Lock()
	s.rs.linkUp = true
	s.mu.Unlock()
	linked = true

	stop := make(chan struct{})
	defer close(stop)
	ack := func() {
		s.mu.Lock()
		o := s.rs.offset
		s.mu.Unlock()
		_ = send("REPLCONF", "ACK", strconv.FormatInt(o, 10))
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				ack()
			case <-stop:
				return
			case <-s.stopCh:
				return
			}
		}
	}()

	mc := s.newDetachedClient()
	// Bytes of a transaction that has not reached EXEC yet.
	var pending int64
	for {
		if rd.Buffered() == 0 {
			_ = s.afterBatch()
			_ = conn.SetReadDeadline(time.Now().Add(replReadTimeout))
		}
		args, n, err := rd.ReadCommand()
		if err != nil {
			return linked, err
		}
		if len(args) == 0 {
			continue
		}
		if len(args) == 3 && strings.EqualFold(args[0], "REPLCONF") && strings.EqualFold(args[1], "GETACK") {
			s.mu.Lock()
			s.rs.offset += int64(n)
			s.mu.Unlock()
			ack()
			continue
		}
		s.mu.Lock()
		x := &ctx{s: s, c: mc, args: args, noBlock: true}
		s.safeProcess(x)
		pending += int64(n)
		// Move the offset only after the full transaction, so a reconnect gets all of it again.
		if !mc.inTx {
			s.rs.offset += pending
			pending = 0
		}
		s.mu.Unlock()
	}
}

func (s *Server) applySnapshot(payload []byte, id string, off int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// If loading fails halfway, the next connection must ask for a full copy.
	s.rs.replID, s.rs.offset = "", 0
	s.st.Flush()
	if s.aof != nil {
		if err := s.aof.Reset(); err != nil {
			return err
		}
	}
	mc := s.newDetachedClient()
	rd := resp.NewReader(bytes.NewReader(payload))
	for {
		args, _, err := rd.ReadCommand()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if len(args) == 0 {
			continue
		}
		s.safeProcess(&ctx{s: s, c: mc, args: args, noBlock: true})
	}
	if s.aof != nil {
		s.aof.CopyDone(time.Now().UnixMilli())
	}
	s.rs.replID, s.rs.offset = id, off
	return nil
}

func (s *Server) dbSize() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.DBSize()
}

func (s *Server) listenPort() int {
	if s.ln != nil {
		if a, ok := s.ln.Addr().(*net.TCPAddr); ok {
			return a.Port
		}
	}
	return s.cfg.Port
}
