package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redis-from-scratch-go/internal/config"
	"redis-from-scratch-go/internal/resp"
)

func startReplica(t *testing.T, m *Server, mut ...func(*config.Config)) *Server {
	t.Helper()
	host, port, _ := net.SplitHostPort(m.Addr())
	all := append([]func(*config.Config){func(c *config.Config) { c.ReplicaOf = host + " " + port }}, mut...)
	return startServer(t, all...)
}

func waitLinked(t *testing.T, r *Server) {
	t.Helper()
	eventually(t, 5*time.Second, "replica link up", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.rs.linkUp
	})
}

func TestFullResyncThenLiveStream(t *testing.T) {
	m := startServer(t)
	mc := dial(t, m)
	mc.mustOK("SET", "pre", "1")
	mc.do("RPUSH", "list", "a", "b")
	mc.do("SET", "ttl", "v", "PX", "60000")
	mc.do("XADD", "s", "5-1", "f", "v")

	r := startReplica(t, m)
	waitLinked(t, r)
	rc := dial(t, r)

	if got := rc.str("GET", "pre"); got != "1" {
		t.Fatalf("snapshot not applied: pre=%q", got)
	}
	if got := strings.Join(rc.strs("LRANGE", "list", "0", "-1"), ","); got != "a,b" {
		t.Fatalf("list: %s", got)
	}
	if ms := rc.do("PTTL", "ttl").Int; ms <= 0 || ms > 60000 {
		t.Fatalf("TTL not replicated: %d", ms)
	}
	if rc.do("XLEN", "s").Int != 1 {
		t.Fatal("stream not replicated")
	}

	mc.mustOK("SET", "live", "2")
	eventually(t, 3*time.Second, "live write on replica", func() bool { return rc.str("GET", "live") == "2" })

	if v := rc.do("SET", "x", "y"); !strings.HasPrefix(v.Str, "READONLY") {
		t.Fatalf("replica accepted a write: %+v", v)
	}
	if !strings.Contains(rc.str("INFO", "replication"), "role:slave") {
		t.Fatal("INFO role")
	}
}

func TestWaitAcknowledgesReplicaApplied(t *testing.T) {
	m := startServer(t)
	r := startReplica(t, m)
	waitLinked(t, r)
	mc, rc := dial(t, m), dial(t, r)
	eventually(t, 3*time.Second, "replica registered", func() bool {
		return infoField(mc.str("INFO", "replication"), "connected_slaves") == "1"
	})
	for i := 0; i < 200; i++ {
		mc.do("SET", fmt.Sprint("k", i), fmt.Sprint(i))
	}
	if n := mc.do("WAIT", "1", "3000").Int; n != 1 {
		t.Fatalf("WAIT returned %d, want 1", n)
	}
	if rc.str("GET", "k199") != "199" {
		t.Fatal("WAIT returned before the replica applied the writes")
	}
	if v := rc.do("WAIT", "1", "10"); v.Kind != '-' {
		t.Fatal("WAIT on a replica must error")
	}
}

// Eight clients write to the same keys. Master and replica must end up equal.
func TestReplicaConvergesUnderConcurrentWriters(t *testing.T) {
	m := startServer(t)
	r := startReplica(t, m)
	waitLinked(t, r)
	mc, rc := dial(t, m), dial(t, r)
	eventually(t, 3*time.Second, "replica registered", func() bool {
		return infoField(mc.str("INFO", "replication"), "connected_slaves") == "1"
	})
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			c := dial(t, m)
			for i := 0; i < 300; i++ {
				key := fmt.Sprint("k", i%20)
				switch i % 3 {
				case 0:
					c.do("SET", key, fmt.Sprint(w, "-", i))
				case 1:
					c.do("RPUSH", "l"+key, fmt.Sprint(w, "-", i))
				default:
					c.do("INCR", "n"+key)
				}
			}
		}(w)
	}
	wg.Wait()
	mc.do("WAIT", "1", "5000")
	for i := 0; i < 20; i++ {
		for _, k := range []string{fmt.Sprint("k", i), fmt.Sprint("nk", i)} {
			if a, b := mc.str("GET", k), rc.str("GET", k); a != b {
				t.Fatalf("diverged on %s: master=%q replica=%q", k, a, b)
			}
		}
		lk := fmt.Sprint("lk", i)
		if a, b := strings.Join(mc.strs("LRANGE", lk, "0", "-1"), ","), strings.Join(rc.strs("LRANGE", lk, "0", "-1"), ","); a != b {
			t.Fatalf("list %s diverged", lk)
		}
	}
}

func TestPartialResyncAfterLinkDrop(t *testing.T) {
	m := startServer(t)
	mc := dial(t, m)
	mc.do("SET", "a", "1")
	r := startReplica(t, m)
	waitLinked(t, r)
	rc := dial(t, r)
	eventually(t, 3*time.Second, "initial sync", func() bool { return rc.str("GET", "a") == "1" })
	fullBefore := m.stats.fullSyncs.Load()

	m.mu.Lock()
	for rep := range m.repl.replicas {
		m.dropReplica(rep)
	}
	m.mu.Unlock()
	mc.do("SET", "during-outage", "yes")

	eventually(t, 8*time.Second, "replica to reconnect and catch up", func() bool { return rc.str("GET", "during-outage") == "yes" })
	if m.stats.partialSyncs.Load() < 1 {
		t.Fatal("reconnect should have used a partial resync from the backlog")
	}
	if m.stats.fullSyncs.Load() != fullBefore {
		t.Fatal("a short outage must not trigger another full resync")
	}
}

// The backlog is only 256 bytes, so the replica cannot continue from its old offset.
func TestBacklogOverflowForcesFullResync(t *testing.T) {
	m := startServer(t, func(c *config.Config) { c.ReplBacklogSize = 256 })
	mc := dial(t, m)
	r := startReplica(t, m)
	waitLinked(t, r)
	rc := dial(t, r)
	mc.do("SET", "a", "1")
	eventually(t, 3*time.Second, "sync", func() bool { return rc.str("GET", "a") == "1" })
	fullBefore := m.stats.fullSyncs.Load()
	m.mu.Lock()
	for rep := range m.repl.replicas {
		m.dropReplica(rep)
	}
	m.mu.Unlock()
	for i := 0; i < 50; i++ {
		mc.do("SET", fmt.Sprint("big", i), strings.Repeat("x", 40))
	}
	eventually(t, 8*time.Second, "full resync", func() bool { return m.stats.fullSyncs.Load() > fullBefore })
	eventually(t, 5*time.Second, "data after full resync", func() bool { return rc.str("GET", "big49") == strings.Repeat("x", 40) })
}

func TestExpiryAndEvictionPropagateToReplica(t *testing.T) {
	m := startServer(t, func(c *config.Config) { c.MaxMemory = 8 << 10 })
	r := startReplica(t, m)
	waitLinked(t, r)
	mc, rc := dial(t, m), dial(t, r)
	mc.do("SET", "temp", "v", "PX", "100")
	eventually(t, 3*time.Second, "replica to see temp", func() bool { return rc.do("EXISTS", "temp").Int == 1 || rc.do("DBSIZE").Int > 0 })
	val := strings.Repeat("v", 2000)
	for i := 0; i < 10; i++ {
		mc.do("SET", fmt.Sprint("k", i), val)
	}
	eventually(t, 5*time.Second, "replica DBSIZE to equal master DBSIZE", func() bool {
		return rc.do("DBSIZE").Int == mc.do("DBSIZE").Int && mc.do("DBSIZE").Int < 10
	})
}

func TestReplicaWithAuth(t *testing.T) {
	m := startServer(t, func(c *config.Config) { c.RequirePass = "s3cret" })
	mc := dial(t, m)
	mc.mustOK("AUTH", "s3cret")
	mc.do("SET", "a", "1")
	r := startReplica(t, m, func(c *config.Config) { c.MasterAuth = "s3cret"; c.RequirePass = "s3cret" })
	waitLinked(t, r)
	rc := dial(t, r)
	rc.mustOK("AUTH", "s3cret")
	eventually(t, 3*time.Second, "sync over authenticated link", func() bool { return rc.str("GET", "a") == "1" })
}

func TestAuthRequired(t *testing.T) {
	s := startServer(t, func(c *config.Config) {
		c.RequirePass = "hunter2"
		c.Users = []string{"viewer:view-pass:ro", "ops:ops:pass:rw"}
	})
	c := dial(t, s)
	if v := c.do("PING"); !strings.HasPrefix(v.Str, "NOAUTH") {
		t.Fatalf("unauthenticated command must be rejected: %+v", v)
	}
	if v := c.do("SET", "a", "b"); !strings.HasPrefix(v.Str, "NOAUTH") {
		t.Fatalf("%+v", v)
	}
	if v := c.do("AUTH", "wrong"); !strings.HasPrefix(v.Str, "WRONGPASS") {
		t.Fatalf("%+v", v)
	}
	c.mustOK("AUTH", "hunter2")
	c.mustOK("SET", "k", "v")
	if c.str("ACL", "WHOAMI") != "default" {
		t.Fatal("whoami")
	}

	ro := dial(t, s)
	ro.mustOK("AUTH", "viewer", "view-pass")
	if ro.str("GET", "k") != "v" {
		t.Fatal("read-only user cannot read")
	}
	for _, cmd := range [][]string{{"SET", "x", "1"}, {"DEL", "k"}, {"PUBLISH", "c", "m"}, {"BGREWRITEAOF"}, {"EXPIRE", "k", "5"}} {
		if v := ro.do(cmd...); !strings.HasPrefix(v.Str, "NOPERM") {
			t.Fatalf("read-only user ran %v: %+v", cmd, v)
		}
	}
	if ro.str("ACL", "WHOAMI") != "viewer" {
		t.Fatal("whoami")
	}
	if v := ro.do("AUTH", "viewer", "nope"); !strings.HasPrefix(v.Str, "WRONGPASS") {
		t.Fatal("wrong password for named user")
	}

	rw := dial(t, s)
	rw.mustOK("AUTH", "ops", "ops:pass")
	rw.mustOK("SET", "from-ops", "1")
}

func TestAuthFailuresAreSlowedAndCounted(t *testing.T) {
	s := startServer(t, func(c *config.Config) { c.RequirePass = "pw" })
	c := dial(t, s)
	start := time.Now()
	for i := 0; i < 5; i++ {
		c.do("AUTH", "guess")
	}
	if d := time.Since(start); d < 400*time.Millisecond {
		t.Fatalf("5 failed attempts took only %v: no brute-force slowdown", d)
	}
	if s.stats.authFailures.Load() != 5 {
		t.Fatal("failures not counted")
	}
}

// After too many wrong passwords the address must wait, on every connection and on the web page too.
// Clients that are already logged in are not affected.
func TestTooManyWrongPasswords(t *testing.T) {
	s := startServer(t, withUI, func(c *config.Config) { c.RequirePass = "pw"; c.MaxLoginFailures = 4 })
	good := dial(t, s)
	good.mustOK("AUTH", "pw")
	w := &web{t: t, s: s}
	for i := 0; i < 20; i++ {
		if code := w.login("", ""); code != 401 {
			t.Fatalf("opening the page counts as a wrong password: %d", code)
		}
	}
	if w.login("default", "bad") != 401 || w.login("nobody", "bad") != 401 {
		t.Fatal("wrong password was accepted")
	}
	var wg sync.WaitGroup
	var checked atomic.Int64
	for i := 0; i < 10; i++ {
		c := dial(t, s)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if v := c.do("AUTH", "bad"); strings.HasPrefix(v.Str, "WRONGPASS") {
				checked.Add(1)
			} else if !strings.HasPrefix(v.Str, "ERR too many wrong passwords") {
				t.Errorf("%+v", v)
			}
		}()
	}
	wg.Wait()
	if checked.Load() != 2 || s.stats.authFailures.Load() != 4 {
		t.Fatalf("%d checked, %d counted", checked.Load(), s.stats.authFailures.Load())
	}
	late := dial(t, s)
	late.wantErr("ERR too many wrong passwords", "AUTH", "pw")
	late.wantErr("NOAUTH", "GET", "a")
	if code, out := w.call("/api/login", map[string]string{"user": "default", "password": "pw"}); code != 429 || !strings.Contains(fmt.Sprint(out["error"]), "Too many") {
		t.Fatalf("%d %v", code, out)
	}
	good.mustOK("SET", "a", "1")
}

func TestAuthWithoutPasswordConfiguredErrors(t *testing.T) {
	s := startServer(t)
	c := dial(t, s)
	if v := c.do("AUTH", "x"); v.Kind != '-' {
		t.Fatalf("AUTH on an open server should error like Redis: %+v", v)
	}
}

func TestPasswordFromFlagActuallyEnforced(t *testing.T) {
	cfg, err := config.Parse([]string{"--requirepass", "flagpass", "--port", "0", "--appendonly=false"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := startWith(t, cfg)
	if v := dial(t, s).do("GET", "k"); !strings.HasPrefix(v.Str, "NOAUTH") {
		t.Fatalf("--requirepass has no effect: %+v", v)
	}
	cfg2, _ := config.Parse([]string{"--port", "0", "--appendonly=false"}, func(k string) string {
		if k == "REDIS_PASSWORD" {
			return "envpass"
		}
		return ""
	})
	s2 := startWith(t, cfg2)
	c := dial(t, s2)
	c.mustOK("AUTH", "envpass")
}

func TestProtectedModeRefusesOpenPublicBind(t *testing.T) {
	cfg := config.Default()
	cfg.Bind = "0.0.0.0"
	cfg.Dir = t.TempDir()
	if _, err := New(cfg, nil); err == nil || !strings.Contains(err.Error(), "refusing") {
		t.Fatalf("expected protected-mode refusal, got %v", err)
	}
	cfg.RequirePass = "x"
	cfg.Port = 0
	cfg.AppendOnly = false
	s, err := New(cfg, nil)
	if err != nil {
		t.Fatalf("with a password it must start: %v", err)
	}
	s.Close()
}

func selfSigned(t *testing.T) (certFile, keyFile string) { t.Helper(); return selfSignedSerial(t, 1) }

func selfSignedSerial(t *testing.T, serial int64) (certFile, keyFile string) {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kb, _ := x509.MarshalECPrivateKey(key)
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem")
	os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb}), 0o600)
	return
}

func TestTLS(t *testing.T) {
	cert, key := selfSigned(t)
	s := startServer(t, func(c *config.Config) { c.TLSCertFile, c.TLSKeyFile = cert, key })
	conn, err := tls.Dial("tcp", s.Addr(), &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write(resp.EncodeCommand("PING"))
	v, err := resp.NewReader(conn).ReadValue()
	if err != nil || v.Str != "PONG" {
		t.Fatalf("TLS PING: %+v %v", v, err)
	}
	pc, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	pc.Write(resp.EncodeCommand("PING"))
	pc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if v, err := resp.NewReader(pc).ReadValue(); err == nil && v.Str == "PONG" {
		t.Fatal("plaintext PING succeeded on a TLS listener")
	}
}

func TestTLSCertificateHotReload(t *testing.T) {
	old := certCheckInterval
	certCheckInterval = 0
	t.Cleanup(func() { certCheckInterval = old })
	certA, keyA := selfSigned(t)
	s := startServer(t, func(c *config.Config) { c.TLSCertFile, c.TLSKeyFile = certA, keyA })
	serial := func() int64 {
		conn, err := tls.Dial("tcp", s.Addr(), &tls.Config{InsecureSkipVerify: true})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		return conn.ConnectionState().PeerCertificates[0].SerialNumber.Int64()
	}
	if serial() != 1 {
		t.Fatal("unexpected initial cert")
	}
	certB, keyB := selfSignedSerial(t, 2)
	copyFile(t, certB, certA)
	copyFile(t, keyB, keyA)
	future := time.Now().Add(2 * time.Second)
	os.Chtimes(certA, future, future)
	os.Chtimes(keyA, future, future)
	if got := serial(); got != 2 {
		t.Fatalf("renewed certificate not picked up without a restart (serial %d)", got)
	}
	os.WriteFile(certA, []byte("garbage"), 0o600)
	later := time.Now().Add(4 * time.Second)
	os.Chtimes(certA, later, later)
	if got := serial(); got != 2 {
		t.Fatalf("a broken reload must keep the previous cert (serial %d)", got)
	}
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	b, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestSeparateTLSPortKeepsPlaintextForReplication(t *testing.T) {
	cert, key := selfSigned(t)
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	tlsPort := l.Addr().(*net.TCPAddr).Port
	l.Close()
	m := startServer(t, func(c *config.Config) { c.TLSCertFile, c.TLSKeyFile, c.TLSPort = cert, key, tlsPort })
	if m.TLSAddr() == "" {
		t.Fatal("no TLS listener")
	}
	conn, err := tls.Dial("tcp", m.TLSAddr(), &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write(resp.EncodeCommand("PING"))
	if v, err := resp.NewReader(conn).ReadValue(); err != nil || v.Str != "PONG" {
		t.Fatalf("TLS port: %+v %v", v, err)
	}
	mc := dial(t, m)
	mc.mustOK("SET", "a", "1")
	r := startReplica(t, m)
	waitLinked(t, r)
	eventually(t, 3*time.Second, "replica sync", func() bool { return dial(t, r).str("GET", "a") == "1" })
}

func TestClientKillReplicaForcesPartialResync(t *testing.T) {
	m := startServer(t, func(c *config.Config) { c.Users = []string{"viewer:v:ro"}; c.RequirePass = "pw" })
	mc := dial(t, m)
	mc.mustOK("AUTH", "pw")
	r := startReplica(t, m, func(c *config.Config) { c.MasterAuth = "pw" })
	waitLinked(t, r)
	eventually(t, 3*time.Second, "replica registered", func() bool {
		return infoField(mc.str("INFO", "replication"), "connected_slaves") == "1"
	})
	ro := dial(t, m)
	ro.mustOK("AUTH", "viewer", "v")
	if v := ro.do("CLIENT", "KILL", "TYPE", "replica"); !strings.HasPrefix(v.Str, "NOPERM") {
		t.Fatalf("read-only user must not kill clients: %+v", v)
	}
	if n := mc.do("CLIENT", "KILL", "TYPE", "replica").Int; n != 1 {
		t.Fatalf("killed %d", n)
	}
	eventually(t, 8*time.Second, "partial resync", func() bool {
		return infoField(mc.str("INFO", "stats"), "sync_partial_ok") == "1"
	})
}

func TestReplicaReconnectBackoffResetsAfterHealthySession(t *testing.T) {
	m := startServer(t)
	mc := dial(t, m)
	r := startReplica(t, m)
	waitLinked(t, r)
	linked := func() bool { return infoField(mc.str("INFO", "replication"), "connected_slaves") == "1" }
	eventually(t, 3*time.Second, "initial link", linked)
	for i := 0; i < 7; i++ {
		mc.do("CLIENT", "KILL", "TYPE", "replica")
		eventually(t, 2*time.Second, fmt.Sprintf("reconnect #%d within 2s", i+1), func() bool {
			return linked() && mc.str("INFO", "stats") != ""
		})
		time.Sleep(50 * time.Millisecond)
	}
}
