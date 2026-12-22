package server

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/resp"
)

func withUI(c *config.Config) { c.UIAddr = "127.0.0.1:0" }

// web is a small HTTP client for the API of the web page.
type web struct {
	t     *testing.T
	s     *Server
	token string
}

func (w *web) call(path string, body any) (int, map[string]any) {
	w.t.Helper()
	req, _ := http.NewRequest("GET", "http://"+w.s.UIAddr()+path, nil)
	if body != nil {
		b, _ := json.Marshal(body)
		req, _ = http.NewRequest("POST", "http://"+w.s.UIAddr()+path, bytes.NewReader(b))
	}
	if w.token != "" {
		req.Header.Set("Authorization", "Bearer "+w.token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		w.t.Fatal(err)
	}
	defer res.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out
}

func (w *web) login(user, pass string) int {
	w.t.Helper()
	code, out := w.call("/api/login", map[string]string{"user": user, "password": pass})
	w.token, _ = out["token"].(string)
	return code
}

func (w *web) run(line string) map[string]any {
	w.t.Helper()
	code, out := w.call("/api/command", map[string]string{"line": line})
	if code != 200 {
		w.t.Fatalf("%s: status %d %v", line, code, out)
	}
	return out
}

func TestWebCommandShowsWhatHappened(t *testing.T) {
	s := startServer(t, aofCfg(t.TempDir()), withUI)
	w := &web{t: t, s: s}
	w.login("", "")
	out := w.run(`SET greeting "hello world" EX 60`)
	logged := fmt.Sprint(out["logged"])
	if out["reply"] != "OK" || out["func"] != "cmdSet" || !strings.Contains(logged, `"hello world" PXAT `) {
		t.Fatalf("%v", out)
	}
	if !strings.HasPrefix(fmt.Sprint(out["file"]), "internal/server/commands_keys.go:") {
		t.Fatalf("file %v", out["file"])
	}
	if got := dial(t, s).str("GET", "greeting"); got != "hello world" {
		t.Fatalf("TCP client sees %q", got)
	}
	if out := w.run("GET greeting"); out["reply"] != `"hello world"` || len(out["logged"].([]any)) != 0 {
		t.Fatalf("%v", out)
	}
	if out := w.run("GET"); out["isError"] != true || out["ran"] != false {
		t.Fatalf("%v", out)
	}
	if out := w.run("BLPOP nothing 0"); out["reply"] != "(nil)" {
		t.Fatalf("a blocking command must not wait here: %v", out)
	}
	for _, bad := range []string{"PSYNC ? -1", "subscribe c", "WAIT 1 0", "QUIT", `GET "x`, "  "} {
		if code, _ := w.call("/api/command", map[string]string{"line": bad}); code != 400 {
			t.Fatalf("%q: status %d, want 400", bad, code)
		}
	}
}

func TestWebTransactionKeepsItsState(t *testing.T) {
	s := startServer(t, withUI)
	w := &web{t: t, s: s}
	w.login("", "")
	w.run("WATCH a")
	w.run("MULTI")
	if out := w.run("INCR a"); out["queued"] != true {
		t.Fatalf("%v", out)
	}
	if code, out := w.call("/api/keys", nil); code != 200 || out["total"] != 0.0 {
		t.Fatalf("the key list must not be queued: %v", out)
	}
	dial(t, s).do("SET", "a", "5")
	if out := w.run("EXEC"); out["reply"] != "(nil)" {
		t.Fatalf("EXEC should fail after a WATCHed key changed: %v", out)
	}
	w.run("WATCH a")
	w.call("/api/logout", map[string]string{})
	s.mu.Lock()
	n := len(s.watchers)
	s.mu.Unlock()
	if n != 0 {
		t.Fatal("logout must remove the WATCHed keys")
	}
}

func TestWebNeedsLogin(t *testing.T) {
	s := startServer(t, withUI, func(c *config.Config) { c.RequirePass = "pw"; c.Users = []string{"bob:bobpw:ro"} })
	w := &web{t: t, s: s}
	for _, path := range []string{"/api/stats", "/api/keys", "/api/key?name=a", "/api/command", "/api/logout",
		"/api/history", "/api/log", "/api/then?pos=start", "/api/change?pos=start", "/api/restore"} {
		if code, _ := w.call(path, nil); code != 401 {
			t.Fatalf("%s without login: %d", path, code)
		}
	}
	if w.login("", "") != 401 || w.login("default", "bad") != 401 || w.login("nobody", "pw") != 401 {
		t.Fatal("wrong password was accepted")
	}
	if w.login("bob", "bobpw") != 200 {
		t.Fatal("login failed")
	}
	if out := w.run("SET a 1"); !strings.Contains(fmt.Sprint(out["reply"]), "NOPERM") {
		t.Fatalf("a read-only user could write: %v", out)
	}
	if w.login("default", "pw") != 200 || w.run("SET a 1")["reply"] != "OK" {
		t.Fatal("the default user should be able to write")
	}
	old := w.token
	w.call("/api/logout", map[string]string{})
	w.token = old
	if code, _ := w.call("/api/stats", nil); code != 401 {
		t.Fatal("the token still works after logout")
	}
}

// With a certificate the page must not answer over plain HTTP, or passwords could be read on the way.
func TestWebUsesTLS(t *testing.T) {
	cert, key := selfSigned(t)
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	for _, tlsPort := range []int{0, port} {
		s := startServer(t, withUI, func(c *config.Config) {
			c.RequirePass, c.TLSCertFile, c.TLSKeyFile, c.TLSPort = "pw", cert, key, tlsPort
		})
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
		defer client.CloseIdleConnections()
		res, err := client.Post(s.ui.url+"/api/login", "application/json", strings.NewReader(`{"password":"pw"}`))
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 200 || res.TLS == nil {
			t.Fatalf("login over HTTPS: %d", res.StatusCode)
		}
		w := &web{t: t, s: s}
		if code := w.login("", "pw"); code != 400 || w.token != "" {
			t.Fatalf("login over plain HTTP: %d", code)
		}
	}
}

// Without a password a foreign host name must be refused, or other websites could read the data.
func TestWebRefusesForeignHostWithoutPassword(t *testing.T) {
	s := startServer(t, withUI)
	for host, want := range map[string]int{"evil.example": 403, "localhost:1": 200, "127.0.0.1": 200, "[::1]:8": 200} {
		req, _ := http.NewRequest("POST", "http://"+s.UIAddr()+"/api/login", strings.NewReader("{}"))
		req.Host = host
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("%s: %d, want %d", host, res.StatusCode, want)
		}
	}
	cfg := config.Default()
	for addr, ok := range map[string]bool{"127.0.0.1:8080": true, ":8080": false, "0.0.0.0:8080": false, "8080": false} {
		cfg.UIAddr = addr
		if (cfg.Validate() == nil) != ok {
			t.Fatalf("%s: %v", addr, cfg.Validate())
		}
	}
}

func TestWebKeyList(t *testing.T) {
	s := startServer(t, withUI)
	c := dial(t, s)
	w := &web{t: t, s: s}
	w.login("", "")
	c.do("RPUSH", "list", "a", "b")
	c.do("ZADD", "zset", "1.5", "m")
	c.do("XADD", "stream", "1-1", "f", "v")
	c.do("SET", "<b>&?=x", "odd name")
	c.do("SET", "gone", "x", "PX", "1")
	time.Sleep(10 * time.Millisecond)
	_, out := w.call("/api/keys", nil)
	if n := len(out["keys"].([]any)); n != 4 {
		t.Fatalf("%d keys: %v", n, out)
	}
	for name, want := range map[string]string{"list": "[[0 a] [1 b]]", "zset": "[[m 1.5]]", "stream": "[[1-1 f v]]"} {
		if _, out := w.call("/api/key?name="+name, nil); fmt.Sprint(out["rows"]) != want {
			t.Fatalf("%s: %v", name, out)
		}
	}
	if _, out := w.call("/api/key?name="+url.QueryEscape("<b>&?=x"), nil); out["text"] != "odd name" {
		t.Fatalf("%v", out)
	}
	c.do("XGROUP", "CREATE", "stream", "g", "0")
	c.do("XADD", "stream", "2-1", "f", "v")
	c.do("XREADGROUP", "GROUP", "g", "ana", "COUNT", "1", "STREAMS", "stream", ">")
	_, out = w.call("/api/key?name=stream", nil)
	g := out["groups"].([]any)[0].(map[string]any)
	job := g["jobs"].([]any)[0].(map[string]any)
	if g["name"] != "g" || g["waiting"] != 1.0 || g["pending"] != 1.0 || job["id"] != "1-1" || job["consumer"] != "ana" || job["tries"] != 1.0 {
		t.Fatalf("%v", g)
	}
	if code, _ := w.call("/api/key?name=gone", nil); code != 404 {
		t.Fatalf("expired key: %d", code)
	}
	if code, out := w.call("/api/stats", nil); code != 200 || out["keys"] == nil {
		t.Fatalf("%v", out)
	}
}

func TestWebSessionsAreLimited(t *testing.T) {
	s := startServer(t, withUI)
	for i := 0; i < uiMaxSessions+5; i++ {
		if (&web{t: t, s: s}).login("", "") != 200 {
			t.Fatal("login failed")
		}
	}
	s.ui.mu.Lock()
	defer s.ui.mu.Unlock()
	if n := len(s.ui.sessions); n != uiMaxSessions {
		t.Fatalf("%d sessions", n)
	}
}

func TestSplitLineAndReplyText(t *testing.T) {
	got, err := splitLine(`SET "a b" 'c "d"' x\y "line\n\"q\"" ""`)
	if want := []string{"SET", "a b", `c "d"`, `x\y`, "line\n\"q\"", ""}; err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%q %v", got, err)
	}
	var b strings.Builder
	formatReply(&b, resp.Value{Kind: '*', Arr: []resp.Value{{Kind: ':', Int: 1},
		{Kind: '*', Arr: []resp.Value{{Kind: '$', Str: "x"}, {Kind: '$', Null: true}}}}}, "")
	if want := "1) (integer) 1\n2) 1) \"x\"\n   2) (nil)\n"; b.String() != want {
		t.Fatalf("%q", b.String())
	}
}
