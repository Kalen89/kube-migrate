package filesystem

import "testing"

func TestContainsUnsupportedXattr(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		want bool
	}{
		{"empty", nil, false},
		{"selinux-only", []byte("security.selinux\x00"), false},
		{"user-xattr", []byte("user.custom\x00"), true},
		{"selinux-and-user", []byte("security.selinux\x00user.custom\x00"), true},
		{"capability", []byte("security.capability\x00"), true},
		{"posix-acl", []byte("system.posix_acl_access\x00"), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := containsUnsupportedXattr(tc.raw); got != tc.want {
				t.Fatalf("containsUnsupportedXattr(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}
