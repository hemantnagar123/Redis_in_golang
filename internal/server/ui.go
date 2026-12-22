package server

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"redis-from-scratch-go/internal/resp"
)

// The files of the web page are part of the binary.
//
//go:embed ui
var uiFiles embed.FS

const (
	uiMaxSessions = 64
	uiSessionIdle = 12 * time.Hour
	uiMaxBody     = 1 << 20
	uiMaxKeys     = 300
	uiMaxScan     = 50000
	uiMaxRows     = 200
	uiMaxText     = 8 << 10
	uiMaxReply    = 64 << 10
)

// These commands need a real connection, so they do not work from the web page.
var uiBlocked = map[string]bool{
	"AUTH": true, "QUIT": true, "PSYNC": true, "REPLCONF": true, "WAIT": true, "SUBSCRIBE": true, "UNSUBSCRIBE": true,
}

// webUI serves the web page and its API.
type webUI struct {
	s    *Server
	srv  *http.Server
	addr string
	url  string

	// nil if the disk log is off.
	rewind *rewind

	mu       sync.Mutex
	sessions map[string]*uiSession
}

// uiSession is one logged in browser. It has its own client, so MULTI and WATCH work.
type uiSession struct {
	c    *Client
	last time.Time
}

func (s *Server) startUI() error {
	ln, err := net.Listen("tcp", s.cfg.UIAddr)
	if err != nil {
		return fmt.Errorf("web page listener: %w", err)
	}
	files, err := fs.Sub(uiFiles, "ui")
	if err != nil {
		ln.Close()
		return err
	}
	u := &webUI{s: s, addr: ln.Addr().String(), sessions: make(map[string]*uiSession)}
	u.url = "http://" + u.addr
	if s.tlsCfg != nil {
		u.url = "https://" + u.addr
		ln = tls.NewListener(ln, s.tlsCfg)
	}
	if s.aof != nil {
		u.rewind = newRewind(s)
	}
	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.FS(files)))
	mux.HandleFunc("/api/login", u.login)
	mux.HandleFunc("/api/logout", u.auth(u.logout))
	mux.HandleFunc("/api/stats", u.auth(u.stats))
	mux.HandleFunc("/api/keys", u.auth(u.keys))
	mux.HandleFunc("/api/key", u.auth(u.key))
	mux.HandleFunc("/api/command", u.auth(u.command))
	mux.HandleFunc("/api/history", u.auth(u.past(u.history)))
	mux.HandleFunc("/api/log", u.auth(u.past(u.log)))
	mux.HandleFunc("/api/then", u.auth(u.past(u.then)))
	mux.HandleFunc("/api/change", u.auth(u.past(u.change)))
	mux.HandleFunc("/api/restore", u.auth(u.restore))
	u.srv = &http.Server{Handler: u.guard(mux), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute,
		ErrorLog: slog.NewLogLogger(s.log.Handler(), slog.LevelDebug)}
	s.ui = u
	s.goBackground(func() { _ = u.srv.Serve(ln) })
	return nil
}

func (u *webUI) close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = u.srv.Shutdown(ctx)
}

// UIAddr returns the address of the web page, or "" if it is off.
func (s *Server) UIAddr() string {
	if s.ui == nil {
		return ""
	}
	return s.ui.addr
}

// guard sets security headers. Without a password it also refuses unknown host names, because
// another website could point its own domain at this computer and then read the data.
func (u *webUI) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		if !u.s.acl.RequiresAuth() && !isLocalName(r.Host) {
			http.Error(w, "open this page with localhost or an IP address", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isLocalName(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	return host == "localhost" || net.ParseIP(strings.Trim(host, "[]")) != nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func apiError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	if r.Method != http.MethodPost {
		apiError(w, http.StatusMethodNotAllowed, "use POST")
		return false
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, uiMaxBody)).Decode(v); err != nil {
		apiError(w, http.StatusBadRequest, "bad request body")
		return false
	}
	return true
}

func (u *webUI) login(w http.ResponseWriter, r *http.Request) {
	var in struct{ User, Password string }
	if !readJSON(w, r, &in) {
		return
	}
	s := u.s
	user := s.acl.Default()
	if in.User == "" {
		in.User = user.Name
	}
	if s.acl.RequiresAuth() || in.User != user.Name {
		// The page tries an empty login when it opens. No user has an empty password, so this is not a
		// guess and does not count.
		if in.Password == "" {
			apiError(w, http.StatusUnauthorized, "Please enter a password.")
			return
		}
		got, wait := s.login(r.RemoteAddr, in.User, in.Password)
		if got == nil {
			select {
			case <-time.After(authFailDelay):
			case <-r.Context().Done():
			}
			if wait > 0 {
				w.Header().Set("Retry-After", strconv.Itoa(int(wait/time.Second)+1))
				msg := tooManyLogins(wait)
				apiError(w, http.StatusTooManyRequests, strings.ToUpper(msg[:1])+msg[1:]+".")
				return
			}
			apiError(w, http.StatusUnauthorized, "Wrong user name or password.")
			return
		}
		user = got
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		apiError(w, http.StatusInternalServerError, "could not create a session")
		return
	}
	token := hex.EncodeToString(b)
	c := &Client{s: s, id: s.nextID.Add(1), addr: r.RemoteAddr, user: user, authed: true, done: make(chan struct{})}
	if !u.add(token, &uiSession{c: c, last: time.Now()}) {
		apiError(w, http.StatusServiceUnavailable, "Too many open sessions. Try again later.")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"token": token, "user": user.Name, "readOnly": user.ReadOnly()})
}

// add stores a session. If the list is full, sessions that were idle for a long time are removed,
// and without a password the oldest one is replaced.
func (u *webUI) add(token string, ses *uiSession) bool {
	u.mu.Lock()
	var gone []*uiSession
	oldest := ""
	for t, x := range u.sessions {
		if time.Since(x.last) > uiSessionIdle {
			gone = append(gone, x)
			delete(u.sessions, t)
		} else if oldest == "" || x.last.Before(u.sessions[oldest].last) {
			oldest = t
		}
	}
	if len(u.sessions) >= uiMaxSessions && !u.s.acl.RequiresAuth() {
		gone = append(gone, u.sessions[oldest])
		delete(u.sessions, oldest)
	}
	ok := len(u.sessions) < uiMaxSessions
	if ok {
		u.sessions[token] = ses
	}
	u.mu.Unlock()
	for _, x := range gone {
		u.drop(x)
	}
	return ok
}

// drop removes the WATCHed keys and the open transaction of a session.
func (u *webUI) drop(x *uiSession) {
	u.s.mu.Lock()
	x.c.resetTx(u.s)
	u.s.mu.Unlock()
}

func bearer(r *http.Request) string {
	t, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return t
}

// auth finds the session from the token. The token is in a header, so other websites cannot send it.
func (u *webUI) auth(fn func(http.ResponseWriter, *http.Request, *uiSession)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		ses := u.sessions[bearer(r)]
		if ses != nil {
			ses.last = time.Now()
		}
		u.mu.Unlock()
		if ses == nil {
			apiError(w, http.StatusUnauthorized, "Please log in.")
			return
		}
		fn(w, r, ses)
	}
}

func (u *webUI) logout(w http.ResponseWriter, r *http.Request, ses *uiSession) {
	u.mu.Lock()
	delete(u.sessions, bearer(r))
	u.mu.Unlock()
	u.drop(ses)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (u *webUI) keys(w http.ResponseWriter, r *http.Request, _ *uiSession) {
	s := u.s
	s.mu.Lock()
	list, more := s.st.Browse(r.URL.Query().Get("match"), uiMaxKeys, uiMaxScan)
	total := s.st.DBSize()
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"keys": list, "more": more, "total": total})
}

func (u *webUI) key(w http.ResponseWriter, r *http.Request, _ *uiSession) {
	s := u.s
	s.mu.Lock()
	d, ok := s.st.Inspect(r.URL.Query().Get("name"), uiMaxRows, uiMaxText)
	s.mu.Unlock()
	if !ok {
		apiError(w, http.StatusNotFound, "This key no longer exists.")
		return
	}
	writeJSON(w, http.StatusOK, d)
}

type uiReplica struct {
	Addr string `json:"addr"`
	Lag  int64  `json:"lag"`
}

func (u *webUI) stats(w http.ResponseWriter, _ *http.Request, _ *uiSession) {
	s := u.s
	s.mu.Lock()
	st := s.st.Stats()
	replicas := []uiReplica{}
	for r := range s.repl.replicas {
		host, _, _ := net.SplitHostPort(r.c.addr)
		replicas = append(replicas, uiReplica{Addr: net.JoinHostPort(host, r.port), Lag: s.repl.offset() - r.ack.Load()})
	}
	out := map[string]any{
		"addr": s.Addr(), "uptime": int(time.Since(s.started).Seconds()), "isReplica": s.isReplica,
		"keys": st.Keys, "keysWithTTL": st.KeysWithTTL, "memory": st.UsedMemory, "maxMemory": st.MaxMemory,
		"expired": st.Expired, "evicted": st.Evicted, "blocked": s.numBlocked, "replicas": replicas,
		"offset": s.repl.offset(), "master": s.cfg.ReplicaOf, "linkUp": s.rs.linkUp,
	}
	if s.isReplica {
		out["offset"] = s.rs.offset
	}
	s.mu.Unlock()
	out["commands"] = s.stats.commands.Load()
	out["clients"] = s.clientCount()
	out["aof"] = s.aof != nil
	out["fsync"] = s.cfg.AppendFsync
	out["aofRewrites"] = s.stats.aofRewrites.Load()
	if s.aof != nil {
		out["aofSize"] = s.aof.Size()
		out["aofFailed"] = s.aof.Err() != nil
	}
	writeJSON(w, http.StatusOK, out)
}

// uiTrace tells the page what happened inside the server while a command ran.
type uiTrace struct {
	Command   string   `json:"command"`
	Reply     string   `json:"reply"`
	IsError   bool     `json:"isError"`
	Queued    bool     `json:"queued"`
	Ran       bool     `json:"ran"`
	Args      int      `json:"args"`
	WireBytes int      `json:"wireBytes"`
	Write     bool     `json:"write"`
	User      string   `json:"user"`
	Func      string   `json:"func"`
	File      string   `json:"file"`
	Nanos     int64    `json:"nanos"`
	Logged    []string `json:"logged"`
	LogBytes  int      `json:"logBytes"`
	AOF       bool     `json:"aof"`
	Fsync     string   `json:"fsync"`
	IsReplica bool     `json:"isReplica"`
	Replicas  int      `json:"replicas"`
	OffsetOld int64    `json:"offsetOld"`
	OffsetNew int64    `json:"offsetNew"`
}

// command runs one command. The page sends a typed line, or a list of arguments.
func (u *webUI) command(w http.ResponseWriter, r *http.Request, ses *uiSession) {
	var in struct {
		Line string
		Args []string
	}
	if !readJSON(w, r, &in) {
		return
	}
	args := in.Args
	if len(args) == 0 {
		var err error
		if args, err = splitLine(in.Line); err != nil {
			apiError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if len(args) == 0 {
		apiError(w, http.StatusBadRequest, "Type a command first.")
		return
	}
	s, c := u.s, ses.c
	name := strings.ToUpper(args[0])
	if uiBlocked[name] {
		apiError(w, http.StatusBadRequest, name+" needs its own connection. Use redis-cli for it.")
		return
	}
	t := uiTrace{Command: name, Args: len(args), WireBytes: len(resp.EncodeCommand(args...)), User: c.user.Name,
		AOF: s.aof != nil, Fsync: s.cfg.AppendFsync, IsReplica: s.isReplica, Logged: []string{}}
	if spec := commands[name]; spec != nil {
		t.Write = spec.flags&fWrite != 0
		t.Func, t.File = handlerName(spec.fn)
	}

	s.mu.Lock()
	x := &ctx{s: s, c: c, args: args, noBlock: true}
	t.OffsetOld, t.Replicas = s.repl.offset(), len(s.repl.replicas)
	s.safeProcess(x)
	t.OffsetNew = s.repl.offset()
	c.wrote = false
	s.mu.Unlock()

	if err := s.afterBatch(); err != nil && len(x.logged) > 0 {
		apiError(w, http.StatusInternalServerError, "The write could not be saved to disk.")
		return
	}
	t.Ran, t.Nanos = x.ran, x.took.Nanoseconds()
	t.Queued = string(x.out) == "+QUEUED\r\n"
	for _, cmd := range x.logged {
		t.LogBytes += len(resp.EncodeCommand(cmd...))
		if len(t.Logged) < 20 {
			t.Logged = append(t.Logged, truncate(joinArgs(cmd), 200))
		}
	}
	v, err := resp.NewReader(strings.NewReader(string(x.out))).ReadValue()
	if err != nil {
		apiError(w, http.StatusInternalServerError, "could not read the reply")
		return
	}
	t.IsError = v.Kind == '-'
	var b strings.Builder
	formatReply(&b, v, "")
	t.Reply = truncate(strings.TrimSuffix(b.String(), "\n"), uiMaxReply)
	writeJSON(w, http.StatusOK, t)
}

// handlerName returns the Go function that runs a command, and its file and line.
func handlerName(fn cmdFunc) (name, file string) {
	f := runtime.FuncForPC(reflect.ValueOf(fn).Pointer())
	if f == nil {
		return "", ""
	}
	path, line := f.FileLine(f.Entry())
	if i := strings.LastIndex(path, "internal/"); i >= 0 {
		path = path[i:]
	}
	name = f.Name()[strings.LastIndex(f.Name(), ".")+1:]
	if strings.Contains(f.Name(), ".init.") {
		name = "small function in init()"
	}
	return name, fmt.Sprintf("%s:%d", path, line)
}

// joinArgs shows a command as text. Arguments with spaces or special characters are quoted.
func joinArgs(args []string) string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = a
		if q := strconv.Quote(a); a == "" || strings.ContainsRune(a, ' ') || q != `"`+a+`"` {
			out[i] = q
		}
	}
	return strings.Join(out, " ")
}

// formatReply prints a reply the same way as redis-cli.
func formatReply(b *strings.Builder, v resp.Value, indent string) {
	switch {
	case v.Null:
		b.WriteString("(nil)\n")
	case v.Kind == '+':
		b.WriteString(v.Str + "\n")
	case v.Kind == '-':
		b.WriteString("(error) " + v.Str + "\n")
	case v.Kind == ':':
		fmt.Fprintf(b, "(integer) %d\n", v.Int)
	case v.Kind == '$' && strings.Contains(v.Str, "\r\n"):
		b.WriteString(v.Str + "\n")
	case v.Kind == '$':
		b.WriteString(strconv.Quote(v.Str) + "\n")
	case len(v.Arr) == 0:
		b.WriteString("(empty array)\n")
	default:
		width := len(strconv.Itoa(len(v.Arr)))
		for i, e := range v.Arr {
			if i > 0 {
				b.WriteString(indent)
			}
			fmt.Fprintf(b, "%*d) ", width, i+1)
			formatReply(b, e, indent+strings.Repeat(" ", width+2))
			if b.Len() > uiMaxReply {
				return
			}
		}
	}
}

// splitLine splits a typed line into arguments. "..." may contain \n, \t, \" and \\.
func splitLine(line string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inArg, quote := false, byte(0)
	for i := 0; i < len(line); i++ {
		ch := line[i]
		switch {
		case quote == '"' && ch == '\\' && i+1 < len(line):
			i++
			switch line[i] {
			case 'n':
				cur.WriteByte('\n')
			case 't':
				cur.WriteByte('\t')
			case 'r':
				cur.WriteByte('\r')
			default:
				cur.WriteByte(line[i])
			}
		case quote != 0 && ch == quote:
			quote = 0
		case quote != 0:
			cur.WriteByte(ch)
		case ch == '"' || ch == '\'':
			quote, inArg = ch, true
		case ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r':
			if inArg {
				args = append(args, cur.String())
				cur.Reset()
				inArg = false
			}
		default:
			cur.WriteByte(ch)
			inArg = true
		}
	}
	if quote != 0 {
		return nil, errors.New("A quote is not closed.")
	}
	if inArg {
		args = append(args, cur.String())
	}
	return args, nil
}
