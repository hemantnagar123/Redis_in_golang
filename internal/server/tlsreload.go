package server

import (
	"crypto/tls"
	"log/slog"
	"os"
	"sync"
	"time"
)

// How often the certificate files are checked for changes.
var certCheckInterval = 30 * time.Second

// Loads a renewed TLS certificate without a restart. If loading fails, the old one stays in use.
type certReloader struct {
	certFile, keyFile string
	log               *slog.Logger

	mu       sync.Mutex
	cert     *tls.Certificate
	certMod  time.Time
	keyMod   time.Time
	lastStat time.Time
}

func (r *certReloader) get(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cert != nil && time.Since(r.lastStat) < certCheckInterval {
		return r.cert, nil
	}
	r.lastStat = time.Now()
	cfi, cerr := os.Stat(r.certFile)
	kfi, kerr := os.Stat(r.keyFile)
	if cerr == nil && kerr == nil && r.cert != nil && cfi.ModTime().Equal(r.certMod) && kfi.ModTime().Equal(r.keyMod) {
		return r.cert, nil
	}
	c, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		if r.cert != nil {
			r.log.Error("TLS certificate reload failed; continuing with the previous certificate", "err", err)
			return r.cert, nil
		}
		return nil, err
	}
	if r.cert != nil {
		r.log.Info("TLS certificate reloaded")
	}
	r.cert = &c
	if cerr == nil {
		r.certMod = cfi.ModTime()
	}
	if kerr == nil {
		r.keyMod = kfi.ModTime()
	}
	return r.cert, nil
}
