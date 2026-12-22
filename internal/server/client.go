package server

import (
	"bufio"
	"crypto/tls"
	"errors"
	"net"
	"runtime/debug"
	"sync"
	"time"

	"redis-from-scratch-go/internal/auth"
	"redis-from-scratch-go/internal/resp"
)

const (
	writeTimeout   = 30 * time.Second
	handshakeLimit = 10 * time.Second
	pushQueueLen   = 1024
	authFailDelay  = 100 * time.Millisecond
	preAuthArgs    = 16
	preAuthBytes   = 16 << 10
)

type Client struct {
	s    *Server
	id   int64
	conn net.Conn
	rd   *resp.Reader
	addr string

	wmu sync.Mutex
	bw  *bufio.Writer

	// These fields are used only by the client's own goroutine or with Server.mu held.
	user   *auth.User
	authed bool
	name   string
	inTx   bool
	// txErr is set when a command in MULTI was wrong. EXEC then fails.
	txErr bool
	// casDirty is set when a WATCHed key changed.
	casDirty bool
	txQueue  [][]string
	watching map[string]struct{}
	subs     map[string]struct{}
	// master is true for commands that come from the master or from the AOF.
	master  bool
	replica *replicaConn
	// After PSYNC the connection only carries the replication stream, so normal replies are off.
	silent   bool
	replPort string

	// wrote is true if this client changed data that is not saved to the AOF yet.
	wrote bool
	// after runs once the reply is in the output buffer.
	after      func()
	closeAfter bool
	pushq      chan []byte
	pushOnce   sync.Once
	done       chan struct{}
	closeOnce  sync.Once
}

// A client without a connection, used to run commands from the AOF or the master.
func (s *Server) newDetachedClient() *Client {
	return &Client{s: s, master: true, authed: true, user: s.acl.Default(), done: make(chan struct{})}
}

func (c *Client) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		if c.conn != nil {
			c.conn.Close()
		}
	})
}

// Adds a reply to the output buffer. The deadline stops a client that does not read from blocking
// us forever.
func (c *Client) write(b []byte) {
	if len(b) == 0 {
		return
	}
	c.wmu.Lock()
	if len(b) > c.bw.Available() {
		_ = c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	}
	_, err := c.bw.Write(b)
	c.wmu.Unlock()
	if err != nil {
		c.close()
	}
}

// True if n more bytes would force the buffer to be sent now.
func (c *Client) overflows(n int) bool {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return n > c.bw.Available()
}

func (c *Client) flush() {
	c.wmu.Lock()
	if c.bw.Buffered() > 0 {
		_ = c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		if err := c.bw.Flush(); err != nil {
			c.wmu.Unlock()
			c.close()
			return
		}
	}
	c.wmu.Unlock()
}

// Queues a pub/sub message. A subscriber that is too slow is disconnected so it cannot block
// publishers.
func (c *Client) push(b []byte) bool {
	select {
	case c.pushq <- b:
		return true
	default:
		c.s.log.Warn("disconnecting slow subscriber", "client", c.id)
		c.close()
		return false
	}
}

// Starts the goroutine that sends pub/sub messages to this client.
func (c *Client) startPusher() {
	c.pushOnce.Do(func() {
		c.pushq = make(chan []byte, pushQueueLen)
		c.s.wg.Add(1)
		go func() {
			defer c.s.wg.Done()
			for {
				select {
				case b := <-c.pushq:
					c.wmu.Lock()
					_ = c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
					_, err := c.bw.Write(b)
					if err == nil {
						err = c.bw.Flush()
					}
					c.wmu.Unlock()
					if err != nil {
						c.close()
						return
					}
				case <-c.done:
					return
				}
			}
		}()
	})
}

// Detects a client that disconnects while it waits in a blocking command.
func (c *Client) watchClose() (closed <-chan struct{}, stop func()) {
	ch := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := c.rd.Peek(1); err != nil {
			var ne net.Error
			if !(errors.As(err, &ne) && ne.Timeout()) {
				close(ch)
			}
		}
	}()
	return ch, func() {
		_ = c.conn.SetReadDeadline(time.Now())
		<-done
		_ = c.conn.SetReadDeadline(time.Time{})
	}
}

func (s *Server) registerClient(conn net.Conn) *Client {
	c := &Client{
		s: s, id: s.nextID.Add(1), conn: conn, rd: resp.NewReader(conn), addr: conn.RemoteAddr().String(),
		bw: bufio.NewWriterSize(conn, 16<<10), done: make(chan struct{}),
		user: s.acl.Default(), authed: !s.acl.RequiresAuth(),
	}
	if !c.authed {
		c.rd.SetLimits(preAuthArgs, preAuthBytes)
	}
	s.cmu.Lock()
	defer s.cmu.Unlock()
	if s.closing.Load() {
		conn.Close()
		return nil
	}
	if len(s.clients) >= s.cfg.MaxClients {
		s.stats.connsRejected.Add(1)
		_, _ = conn.Write(resp.AppendError(nil, "ERR max number of clients reached"))
		conn.Close()
		return nil
	}
	s.clients[c] = struct{}{}
	s.stats.connsTotal.Add(1)
	return c
}

func (s *Server) unregisterClient(c *Client) {
	c.close()
	s.cmu.Lock()
	delete(s.clients, c)
	s.cmu.Unlock()
	s.broker.unsubscribeAll(c)
	s.mu.Lock()
	c.resetTx(s)
	if c.replica != nil {
		s.dropReplica(c.replica)
	}
	s.mu.Unlock()
}

// Handles one client connection: read a command, run it, write the reply.
func (s *Server) serveConn(conn net.Conn) {
	defer s.wg.Done()
	if tc, ok := conn.(*tls.Conn); ok {
		_ = conn.SetDeadline(time.Now().Add(handshakeLimit))
		if err := tc.Handshake(); err != nil {
			conn.Close()
			return
		}
		_ = conn.SetDeadline(time.Time{})
	}
	c := s.registerClient(conn)
	if c == nil {
		return
	}
	defer s.unregisterClient(c)
	defer func() {
		// A panic in one connection must not stop the whole server.
		if r := recover(); r != nil {
			s.stats.panics.Add(1)
			s.log.Error("panic in connection handler", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	for {
		args, _, err := c.rd.ReadCommand()
		if err != nil {
			var pe *resp.ProtocolError
			if errors.As(err, &pe) {
				c.write(resp.AppendError(nil, "ERR "+pe.Error()))
				c.flush()
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		wasAuthed := c.authed
		reply := s.dispatch(c, args)
		if c.authed && !wasAuthed {
			c.rd.SetLimits(resp.MaxArrayLen, resp.MaxRequestBytes)
		}
		// Save to the AOF before any reply can leave the buffer.
		if c.wrote && c.overflows(len(reply)) && !s.commit(c) {
			return
		}
		if !c.silent {
			c.write(reply)
		}
		if c.after != nil {
			if !s.commit(c) {
				return
			}
			c.after()
			c.after = nil
		}
		if c.closeAfter {
			if s.commit(c) {
				c.flush()
			}
			return
		}
		// Send replies only when no more commands are waiting. This makes pipelining fast.
		if c.rd.Buffered() == 0 {
			if !s.commit(c) {
				return
			}
			c.flush()
		}
	}
}

// A client that waits in BLPOP, BRPOP or XREAD BLOCK.
type waiter struct {
	ch   chan struct{}
	keys []string
}

func (s *Server) registerWaiter(keys []string) *waiter {
	s.numBlocked++
	w := &waiter{ch: make(chan struct{}, 1), keys: keys}
	for _, k := range keys {
		s.blocked[k] = append(s.blocked[k], w)
	}
	return w
}

func (s *Server) unregisterWaiter(w *waiter) {
	s.numBlocked--
	for _, k := range w.keys {
		l := s.blocked[k]
		for i, x := range l {
			if x == w {
				l = append(l[:i:i], l[i+1:]...)
				break
			}
		}
		if len(l) == 0 {
			delete(s.blocked, k)
		} else {
			s.blocked[k] = l
		}
	}
}

// Wakes all clients waiting for key. Each one runs its command again and the first one gets the
// data.
func (s *Server) signalKey(key string) {
	for _, w := range s.blocked[key] {
		select {
		case w.ch <- struct{}{}:
		default:
		}
	}
}

// Runs one command. If it has to wait for data, it waits without holding the lock.
func (s *Server) dispatch(c *Client, args []string) []byte {
	var (
		w        *waiter
		timer    *time.Timer
		timerC   <-chan time.Time
		timedOut bool
	)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		s.mu.Lock()
		if w != nil {
			s.unregisterWaiter(w)
			w = nil
		}
		x := &ctx{s: s, c: c, args: args, timedOut: timedOut}
		s.safeProcess(x)
		if x.wait != nil {
			s.mu.Unlock()
			if s.commit(c) {
				c.flush()
			}
			return s.waitForReplicas(x)
		}
		if x.block != nil {
			// Still holding the lock here, so a push cannot happen between the check and the wait.
			w = s.registerWaiter(x.block.keys)
			s.mu.Unlock()
			if timer == nil && x.block.timeout > 0 {
				timer = time.NewTimer(x.block.timeout)
				timerC = timer.C
			}
			if s.commit(c) {
				c.flush()
			}
			closed, stop := c.watchClose()
			select {
			case <-w.ch:
			case <-timerC:
				timedOut = true
			case <-closed:
				stop()
				s.mu.Lock()
				s.unregisterWaiter(w)
				s.mu.Unlock()
				c.closeAfter = true
				return nil
			case <-s.stopCh:
				stop()
				s.mu.Lock()
				s.unregisterWaiter(w)
				s.mu.Unlock()
				c.closeAfter = true
				return nil
			}
			stop()
			continue
		}
		out := x.out
		c.after = x.after
		s.mu.Unlock()
		// The lock is already released, so only this client is slowed down.
		if x.delay > 0 {
			select {
			case <-time.After(x.delay):
			case <-s.stopCh:
			}
		}
		return out
	}
}
