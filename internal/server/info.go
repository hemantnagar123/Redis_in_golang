package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"
)

func (s *Server) clientCount() int {
	s.cmu.Lock()
	defer s.cmu.Unlock()
	return len(s.clients)
}

// Builds the INFO reply.
func (s *Server) infoText(section string) string {
	section = strings.ToLower(section)
	want := func(n string) bool {
		return section == "" || section == "all" || section == "everything" || section == n
	}
	var b strings.Builder
	st := s.st.Stats()
	if want("server") {
		fmt.Fprintf(&b, "# Server\r\nredis_mode:standalone\r\nuptime_in_seconds:%d\r\ntcp_port:%d\r\ntls:%v\r\nauth_required:%v\r\n\r\n",
			int(time.Since(s.started).Seconds()), s.listenPort(), s.cfg.TLSEnabled(), s.acl.RequiresAuth())
	}
	if want("clients") {
		fmt.Fprintf(&b, "# Clients\r\nconnected_clients:%d\r\nmaxclients:%d\r\nblocked_clients:%d\r\n\r\n",
			s.clientCount(), s.cfg.MaxClients, s.numBlocked)
	}
	if want("memory") {
		fmt.Fprintf(&b, "# Memory\r\nused_memory:%d\r\nmaxmemory:%d\r\nmaxmemory_policy:allkeys-lru\r\n\r\n", st.UsedMemory, st.MaxMemory)
	}
	if want("persistence") {
		size := int64(0)
		if s.aof != nil {
			size = s.aof.Size()
		}
		fmt.Fprintf(&b, "# Persistence\r\naof_enabled:%v\r\naof_fsync:%s\r\naof_current_size:%d\r\naof_rewrites:%d\r\n\r\n",
			s.aof != nil, s.cfg.AppendFsync, size, s.stats.aofRewrites.Load())
	}
	if want("stats") {
		fmt.Fprintf(&b, "# Stats\r\ntotal_connections_received:%d\r\nrejected_connections:%d\r\ntotal_commands_processed:%d\r\nexpired_keys:%d\r\nevicted_keys:%d\r\nauth_failures:%d\r\nrecovered_panics:%d\r\nsync_full:%d\r\nsync_partial_ok:%d\r\n\r\n",
			s.stats.connsTotal.Load(), s.stats.connsRejected.Load(), s.stats.commands.Load(), st.Expired, st.Evicted,
			s.stats.authFailures.Load(), s.stats.panics.Load(), s.stats.fullSyncs.Load(), s.stats.partialSyncs.Load())
	}
	if want("replication") {
		if s.isReplica {
			host, port, _ := s.cfg.MasterHostPort()
			link := "down"
			if s.rs.linkUp {
				link = "up"
			}
			fmt.Fprintf(&b, "# Replication\r\nrole:slave\r\nmaster_host:%s\r\nmaster_port:%s\r\nmaster_link_status:%s\r\nmaster_replid:%s\r\nslave_repl_offset:%d\r\nslave_read_only:1\r\n\r\n",
				host, port, link, s.rs.replID, s.rs.offset)
		} else {
			fmt.Fprintf(&b, "# Replication\r\nrole:master\r\nconnected_slaves:%d\r\nmaster_replid:%s\r\nmaster_repl_offset:%d\r\nrepl_backlog_size:%d\r\nrepl_backlog_histlen:%d\r\n",
				len(s.repl.replicas), s.repl.id, s.repl.offset(), s.repl.backlog.Size(), s.repl.backlog.Len())
			var lines []string
			for r := range s.repl.replicas {
				lines = append(lines, fmt.Sprintf("%s,port=%s,offset=%d,lag=%d", r.c.addr, r.port, r.ack.Load(), s.repl.offset()-r.ack.Load()))
			}
			sort.Strings(lines)
			for i, l := range lines {
				fmt.Fprintf(&b, "slave%d:%s\r\n", i, l)
			}
			b.WriteString("\r\n")
		}
	}
	if want("keyspace") {
		b.WriteString("# Keyspace\r\n")
		if st.Keys > 0 {
			fmt.Fprintf(&b, "db0:keys=%d,expires=%d\r\n", st.Keys, st.KeysWithTTL)
		}
	}
	return b.String()
}

func cmdInfo(x *ctx) {
	sec := ""
	if len(x.args) > 1 {
		sec = x.args[1]
	}
	x.bulk(x.s.infoText(sec))
}

type metricsServer struct {
	srv  *http.Server
	addr string
}

func (m *metricsServer) close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = m.srv.Shutdown(ctx)
}

// Serves /metrics (Prometheus format) and /healthz over HTTP.
func (s *Server) startMetrics() error {
	ln, err := net.Listen("tcp", s.cfg.MetricsAddr)
	if err != nil {
		return fmt.Errorf("metrics listener: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		st := s.st.Stats()
		slaves := len(s.repl.replicas)
		blocked := s.numBlocked
		off := s.repl.offset()
		s.mu.Unlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		m := func(name, typ, help string, v any) {
			fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s %v\n", name, help, name, typ, name, v)
		}
		m("redisgo_commands_total", "counter", "Commands processed.", s.stats.commands.Load())
		m("redisgo_connections_total", "counter", "Connections accepted.", s.stats.connsTotal.Load())
		m("redisgo_connections_rejected_total", "counter", "Connections refused (maxclients).", s.stats.connsRejected.Load())
		m("redisgo_auth_failures_total", "counter", "Failed AUTH attempts.", s.stats.authFailures.Load())
		m("redisgo_recovered_panics_total", "counter", "Panics caught and isolated.", s.stats.panics.Load())
		m("redisgo_expired_keys_total", "counter", "Keys removed by expiry.", st.Expired)
		m("redisgo_evicted_keys_total", "counter", "Keys evicted by maxmemory.", st.Evicted)
		m("redisgo_connected_clients", "gauge", "Open client connections.", s.clientCount())
		m("redisgo_blocked_clients", "gauge", "Clients in a blocking command.", blocked)
		m("redisgo_keys", "gauge", "Keys in the database.", st.Keys)
		m("redisgo_used_memory_bytes", "gauge", "Accounted data size.", st.UsedMemory)
		m("redisgo_connected_replicas", "gauge", "Attached replicas.", slaves)
		m("redisgo_replication_offset", "gauge", "Master replication offset.", off)
		if s.aof != nil {
			m("redisgo_aof_size_bytes", "gauge", "Current AOF size.", s.aof.Size())
		}
	})
	s.metrics = &metricsServer{srv: &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}, addr: ln.Addr().String()}
	s.goBackground(func() { _ = s.metrics.srv.Serve(ln) })
	return nil
}

func (s *Server) MetricsAddr() string {
	if s.metrics == nil {
		return ""
	}
	return s.metrics.addr
}
