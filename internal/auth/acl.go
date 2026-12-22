// Package auth: Users, passwords and read-only / read-write permissions.
package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"strings"
	"sync"
)

type Perm uint8

const (
	ReadWrite Perm = iota
	ReadOnly
)

const DefaultUser = "default"

type User struct {
	Name string
	// NoPass means the user can connect without a password.
	NoPass bool
	Perm   Perm
	// Only SHA-256 hashes are kept, not the plain passwords.
	hashes [][sha256.Size]byte
}

func (u *User) ReadOnly() bool { return u.Perm == ReadOnly }

type ACL struct {
	mu    sync.RWMutex
	users map[string]*User
}

// Starts with one user, "default", with full access and no password.
func New() *ACL {
	return &ACL{users: map[string]*User{DefaultUser: {Name: DefaultUser, NoPass: true}}}
}

func (a *ACL) SetDefaultPassword(pass string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	u := a.users[DefaultUser]
	u.NoPass = pass == ""
	u.hashes = nil
	if pass != "" {
		u.hashes = [][sha256.Size]byte{sha256.Sum256([]byte(pass))}
	}
}

func (a *ACL) AddUser(name, pass string, perm Perm) error {
	if name == "" || pass == "" {
		return fmt.Errorf("user name and password must be non-empty")
	}
	if name == DefaultUser {
		return fmt.Errorf("the %q user is configured with --requirepass", DefaultUser)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.users[name] = &User{Name: name, Perm: perm, hashes: [][sha256.Size]byte{sha256.Sum256([]byte(pass))}}
	return nil
}

// Reads "name:password:rw" or "name:password:ro". The password may contain colons.
func ParseUserSpec(spec string) (name, pass string, perm Perm, err error) {
	i := strings.LastIndex(spec, ":")
	if i < 0 {
		return "", "", 0, fmt.Errorf("invalid --user: want name:password:rw|ro")
	}
	rest := spec[:i]
	j := strings.Index(rest, ":")
	if j <= 0 || j == len(rest)-1 {
		return "", "", 0, fmt.Errorf("invalid --user: want name:password:rw|ro")
	}
	switch strings.ToLower(spec[i+1:]) {
	case "rw":
		perm = ReadWrite
	case "ro":
		perm = ReadOnly
	default:
		return "", "", 0, fmt.Errorf("invalid --user: permission must be rw or ro")
	}
	return rest[:j], rest[j+1:], perm, nil
}

// True if clients must send AUTH before other commands.
func (a *ACL) RequiresAuth() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return !a.users[DefaultUser].NoPass
}

func (a *ACL) Default() *User {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.users[DefaultUser]
}

// Uses a constant-time compare so response time does not leak the password.
func (a *ACL) Authenticate(name, pass string) (*User, bool) {
	sum := sha256.Sum256([]byte(pass))
	a.mu.RLock()
	defer a.mu.RUnlock()
	u, found := a.users[name]
	if !found {
		var zero [sha256.Size]byte
		subtle.ConstantTimeCompare(sum[:], zero[:])
		return nil, false
	}
	if u.NoPass {
		return u, true
	}
	ok := 0
	for _, h := range u.hashes {
		ok |= subtle.ConstantTimeCompare(sum[:], h[:])
	}
	if ok == 1 {
		return u, true
	}
	return nil, false
}
