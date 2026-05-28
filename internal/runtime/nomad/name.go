package nomad

import (
	"strings"
	"unicode"
)

// tmuxSession is the tmux session name inside each alloc (one session per
// allocation, mirroring the per-pod convention in the K8s provider).
const tmuxSession = "main"

// SanitizeJobID converts a session name to a Nomad job identifier. Nomad
// accepts a broader character set than K8s, but we use the K8s-style subset
// (lowercase + hyphens, max 63 chars) so the same session name produces
// equivalent identifiers across the K8s and Nomad providers.
func SanitizeJobID(name string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(name) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	s := strings.TrimLeft(b.String(), "-")
	if len(s) > 63 {
		s = s[:63]
	}
	s = strings.TrimRight(s, "-")
	if s == "" && name != "" {
		return "unknown"
	}
	return s
}

// SanitizeMetaValue converts a value to a Nomad meta value. Nomad meta keys
// must be valid HCL identifiers; values are stored as strings without further
// validation. We keep the K8s-style sanitization so cross-provider tools (the
// dashboard, gc list, telemetry) can index by a single canonical label.
func SanitizeMetaValue(value string) string {
	var b strings.Builder
	for _, r := range value {
		if isMetaChar(r) {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	s := strings.TrimLeftFunc(b.String(), func(r rune) bool {
		return !isAlphanumeric(r)
	})
	if len(s) > 63 {
		s = s[:63]
	}
	s = strings.TrimRightFunc(s, func(r rune) bool {
		return !isAlphanumeric(r)
	})
	if s == "" {
		return "unknown"
	}
	return s
}

func isAlphanumeric(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r)
}

func isMetaChar(r rune) bool {
	return isAlphanumeric(r) || r == '-' || r == '_' || r == '.'
}
