package auth

import "testing"

func TestDefaultUserOpenUntilPasswordSet(t *testing.T) {
	a := New()
	if a.RequiresAuth() {
		t.Fatal("fresh ACL must not require auth")
	}
	a.SetDefaultPassword("pw")
	if !a.RequiresAuth() {
		t.Fatal("password must be enforced")
	}
	if _, ok := a.Authenticate("default", "pw"); !ok {
		t.Fatal("correct password rejected")
	}
	for _, bad := range []string{"", "p", "pw ", "PW", "pww"} {
		if _, ok := a.Authenticate("default", bad); ok {
			t.Fatalf("accepted %q", bad)
		}
	}
	if _, ok := a.Authenticate("ghost", "pw"); ok {
		t.Fatal("unknown user accepted")
	}
}

func TestUsersAndPermissions(t *testing.T) {
	a := New()
	if err := a.AddUser("viewer", "v", ReadOnly); err != nil {
		t.Fatal(err)
	}
	u, ok := a.Authenticate("viewer", "v")
	if !ok || !u.ReadOnly() {
		t.Fatal("viewer")
	}
	if a.AddUser("default", "x", ReadWrite) == nil || a.AddUser("", "x", ReadWrite) == nil || a.AddUser("u", "", ReadWrite) == nil {
		t.Fatal("invalid users must be rejected")
	}
}

func TestParseUserSpec(t *testing.T) {
	cases := []struct {
		in, name, pass string
		perm           Perm
		bad            bool
	}{
		{"alice:s3cret:rw", "alice", "s3cret", ReadWrite, false},
		{"bob:p:a:ss:RO", "bob", "p:a:ss", ReadOnly, false},
		{"nopass", "", "", 0, true},
		{"x:y:admin", "", "", 0, true},
		{":pw:rw", "", "", 0, true},
		{"u::rw", "", "", 0, true},
	}
	for _, c := range cases {
		n, p, perm, err := ParseUserSpec(c.in)
		if c.bad {
			if err == nil {
				t.Errorf("%q should fail", c.in)
			} else if len(err.Error()) > 0 && contains(err.Error(), c.in) {
				t.Errorf("error leaks the secret: %v", err)
			}
			continue
		}
		if err != nil || n != c.name || p != c.pass || perm != c.perm {
			t.Errorf("%q -> %q %q %v %v", c.in, n, p, perm, err)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
