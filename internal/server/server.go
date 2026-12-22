// Package server: Connects the protocol, the data store, the AOF, replication and auth.
package server

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"redis-from-scratch-go/internal/auth"
	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/persistence"
	"redis-from-scratch-go/internal/store"
)

type stats struct {
	commands, connsTotal, connsRejected, authFailures atomic.Int64
	panics, fullSyncs, partialSyncs, aofRewrites      atomic.Int64
}

type Server struct {
	cfg config.Config
	log *slog.Logger

	// Only one command runs at a time. mu protects everything below down to rs.
	mu  sync.Mutex
	st  *store.Store
	aof *persistence.AOF
	// AOF size after the last rewrite.
	aofBase   atomic.Int64
	loading   bool
	acl       *auth.ACL
	limit     *auth.Limiter
	isReplica bool

	blocked    map[string][]*waiter
	numBlocked int
	watchers   map[string]map[*Client]struct{}
	repl       *replState
	rs         replicaState
	broker     *broker

	cmu     sync.Mutex
	clients map[*Client]struct{}
	nextID  atomic.Int64

	ln        net.Listener
	tlsLn     net.Listener
	tlsCfg    *tls.Config
	metrics   *metricsServer
	ui        *webUI
	stopCh    chan struct{}
	closing   atomic.Bool
	aofFailed atomic.Bool
	wg        sync.WaitGroup
	once      sync.Once
	stats     stats
	started   time.Time
}

// Creates the server and loads the AOF. Start must be called to accept clients.
func New(cfg config.Config, logger *slog.Logger) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(discard{}, nil))
	}
	s := &Server{
		cfg:       cfg,
		log:       logger,
		st:        store.New(),
		acl:       auth.New(),
		limit:     auth.NewLimiter(cfg.MaxLoginFailures),
		isReplica: cfg.ReplicaOf != "",
		blocked:   make(map[string][]*waiter),
		watchers:  make(map[string]map[*Client]struct{}),
		broker:    newBroker(),
		clients:   make(map[*Client]struct{}),
		stopCh:    make(chan struct{}),
		started:   time.Now(),
	}
	s.repl = newReplState(int(cfg.ReplBacklogSize))
	s.st.SetReplica(s.isReplica)
	s.st.OnModify = s.markDirty

	if cfg.RequirePass != "" {
		s.acl.SetDefaultPassword(cfg.RequirePass)
	}
	for _, spec := range cfg.Users {
		name, pass, perm, err := auth.ParseUserSpec(spec)
		if err != nil {
			return nil, err
		}
		if err := s.acl.AddUser(name, pass, perm); err != nil {
			return nil, err
		}
	}

	if cfg.AppendOnly {
		pol, err := persistence.ParsePolicy(cfg.AppendFsync)
		if err != nil {
			return nil, err
		}
		a, err := persistence.Open(filepath.Join(cfg.Dir, cfg.AppendFilename), pol, cfg.HistorySize)
		if err != nil {
			return nil, fmt.Errorf("opening AOF: %w", err)
		}
		s.aof = a
		if err := s.loadAOF(); err != nil {
			a.Close()
			return nil, fmt.Errorf("loading AOF: %w", err)
		}
		s.aofBase.Store(a.Size())
	}
	// Set after loading, so nothing is evicted during the load.
	s.st.SetMaxMemory(cfg.MaxMemory)
	return s, nil
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

func (s *Server) loadAOF() error {
	rc := s.newDetachedClient()
	s.loading = true
	defer func() { s.loading = false }()
	res, err := s.aof.Load(func(args []string) {
		x := &ctx{s: s, c: rc, args: args, noBlock: true}
		s.safeProcess(x)
		s.st.DrainRemoved()
	})
	if err != nil {
		return err
	}
	rc.resetTx(s)
	s.log.Info("AOF loaded", "commands", res.Commands, "keys", s.st.DBSize())
	if res.TruncatedBytes > 0 {
		s.log.Warn("AOF had a torn/corrupt tail and was truncated to the last complete command",
			"dropped_bytes", res.TruncatedBytes, "saved_to", res.SavedTail)
	}
	return nil
}

// Opens the ports and starts the background loops.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.cfg.Addr())
	if err != nil {
		return err
	}
	if s.cfg.TLSEnabled() {
		cr := &certReloader{certFile: s.cfg.TLSCertFile, keyFile: s.cfg.TLSKeyFile, log: s.log}
		if _, err := cr.get(nil); err != nil {
			ln.Close()
			return fmt.Errorf("loading TLS key pair: %w", err)
		}
		s.tlsCfg = &tls.Config{GetCertificate: cr.get, MinVersion: tls.VersionTLS12}
		if s.cfg.TLSPort > 0 {
			tln, err := net.Listen("tcp", net.JoinHostPort(s.cfg.Bind, strconv.Itoa(s.cfg.TLSPort)))
			if err != nil {
				ln.Close()
				return err
			}
			s.tlsLn = tls.NewListener(tln, s.tlsCfg)
		} else {
			ln = tls.NewListener(ln, s.tlsCfg)
		}
	}
	s.ln = ln
	s.goBackground(func() { s.acceptLoop(s.ln) })
	if s.tlsLn != nil {
		s.goBackground(func() { s.acceptLoop(s.tlsLn) })
	}
	s.goBackground(s.expireLoop)
	s.goBackground(s.rewriteLoop)
	s.goBackground(s.replPingLoop)
	if s.isReplica {
		s.goBackground(s.replicaLoop)
	}
	if s.cfg.MetricsAddr != "" {
		if err := s.startMetrics(); err != nil {
			s.Close()
			return err
		}
	}
	if s.cfg.UIAddr != "" {
		if err := s.startUI(); err != nil {
			s.Close()
			return err
		}
		s.log.Info("web page ready", "url", s.ui.url)
	}
	s.log.Info("ready", "addr", ln.Addr().String(), "tls_addr", s.TLSAddr(), "tls", s.cfg.TLSEnabled(),
		"auth", s.acl.RequiresAuth(), "aof", s.aof != nil, "replicaof", s.cfg.ReplicaOf)
	return nil
}

func (s *Server) Addr() string { return s.ln.Addr().String() }

func (s *Server) TLSAddr() string {
	if s.tlsLn == nil {
		return ""
	}
	return s.tlsLn.Addr().String()
}

func (s *Server) goBackground(fn func()) {
	s.wg.Add(1)
	go func() { defer s.wg.Done(); fn() }()
}

func (s *Server) acceptLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if s.closing.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			s.log.Error("accept failed", "err", err)
			return
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetKeepAlive(true)
			_ = tc.SetKeepAlivePeriod(30 * time.Second)
		}
		s.wg.Add(1)
		go s.serveConn(conn)
	}
}

// Deletes expired keys that nobody reads anymore.
func (s *Server) expireLoop() {
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			s.mu.Lock()
			if s.st.ActiveExpire(20, 16) > 0 {
				s.feed(s.removedCommands())
			}
			s.mu.Unlock()
			_ = s.afterBatch()
		case <-s.stopCh:
			return
		}
	}
}

// Rewrites the AOF when it has grown too much.
func (s *Server) rewriteLoop() {
	if s.aof == nil {
		return
	}
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			size := s.aof.Size()
			base := max(s.aofBase.Load(), 1)
			if s.cfg.AOFRewritePercent > 0 && size >= s.cfg.AOFRewriteMinSize && size*100 >= base*int64(100+s.cfg.AOFRewritePercent) {
				s.mu.Lock()
				err := s.rewriteAOFLocked()
				s.mu.Unlock()
				if err != nil {
					s.log.Error("AOF rewrite failed", "err", err)
				}
			}
		case <-s.stopCh:
			return
		}
	}
}

// The caller must hold s.mu. All clients wait while this runs.
func (s *Server) rewriteAOFLocked() error {
	if s.aof == nil {
		return errors.New("ERR the append only file is disabled")
	}
	before := s.aof.Size()
	if err := s.aof.Rewrite(time.Now().UnixMilli(), s.st.Snapshot); err != nil {
		return err
	}
	if err := s.aof.HistoryErr(); err != nil {
		s.log.Warn("the old log was not kept, so rewind cannot go back before now", "err", err)
	}
	s.aofBase.Store(s.aof.Size())
	s.stats.aofRewrites.Add(1)
	s.log.Info("AOF rewritten", "before_bytes", before, "after_bytes", s.aofBase.Load())
	return nil
}

// Writes new AOF data to disk.
func (s *Server) afterBatch() error {
	if s.aof == nil {
		return nil
	}
	err := s.aof.AfterBatch()
	if err != nil && !s.aofFailed.Swap(true) {
		s.log.Error("AOF write failed; rejecting writes", "err", err)
	}
	return err
}

// Saves this client's writes before it gets a reply. On a disk error the connection is closed, so
// the client never sees OK for a lost write.
func (s *Server) commit(c *Client) bool {
	if err := s.afterBatch(); err != nil && c.wrote {
		c.close()
		return false
	}
	c.wrote = false
	return true
}

// Stops accepting clients, closes connections and saves the AOF.
func (s *Server) Close() error {
	var err error
	s.once.Do(func() {
		s.closing.Store(true)
		close(s.stopCh)
		if s.ln != nil {
			s.ln.Close()
		}
		if s.tlsLn != nil {
			s.tlsLn.Close()
		}
		if s.ui != nil {
			s.ui.close()
		}
		if s.metrics != nil {
			s.metrics.close()
		}
		s.mu.Lock()
		if s.rs.conn != nil {
			s.rs.conn.Close()
		}
		s.mu.Unlock()
		s.cmu.Lock()
		for c := range s.clients {
			c.close()
		}
		s.cmu.Unlock()
		done := make(chan struct{})
		go func() { s.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			s.log.Warn("shutdown timed out waiting for connections")
		}
		if s.aof != nil {
			err = s.aof.Close()
		}
	})
	return err
}
