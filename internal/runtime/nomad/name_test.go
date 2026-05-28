package nomad

import (
	"strings"
	"testing"
)

func TestSanitizeJobID(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"empty stays empty", "", ""},
		{"all lowercase", "abc", "abc"},
		{"upper to lower", "ABC", "abc"},
		{"slashes become hyphens", "foo/bar/baz", "foo-bar-baz"},
		{"dots become hyphens", "claude-le-pon7.1", "claude-le-pon7-1"},
		{"trim leading and trailing hyphens", "--foo--", "foo"},
		{"non-empty all-special returns unknown", "!!!", "unknown"},
		{"truncates to 63 chars", strings.Repeat("a", 80), strings.Repeat("a", 63)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := SanitizeJobID(tc.in); got != tc.want {
				t.Errorf("SanitizeJobID(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestSanitizeMetaValue(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"empty becomes unknown", "", "unknown"},
		{"keeps alphanumeric and label chars", "agent-1_v.2", "agent-1_v.2"},
		{"replaces invalid chars", "agent@host", "agent-host"},
		{"trims leading non-alphanumeric", ".-agent", "agent"},
		{"trims trailing non-alphanumeric", "agent-.", "agent"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := SanitizeMetaValue(tc.in); got != tc.want {
				t.Errorf("SanitizeMetaValue(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
