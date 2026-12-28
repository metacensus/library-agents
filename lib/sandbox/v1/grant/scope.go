package grant

import (
	"regexp"
	"strings"
)

// segmentChars is one segment of a key.
const segmentChars = `[A-Za-z0-9_~-][A-Za-z0-9._~-]*`

var segment = regexp.MustCompile(`^` + segmentChars + `$`)

// Match holds where key falls inside scope, a pattern over keys
// (spec/sandbox/v1/data-toolset.md#ontology, which says how the grammar
// changes); a malformed scope matches none.
func Match(scope, key string) bool {
	return Contains(scope, key) && !strings.ContainsAny(key, "*")
}

// Contains holds where every key inner matches, outer matches; false where
// either is malformed.
func Contains(outer, inner string) bool {
	o, ok := parse(outer)
	if !ok {
		return false
	}
	i, ok := parse(inner)
	if !ok {
		return false
	}
	for n, seg := range o {
		switch {
		case seg == "**":
			return len(i) > n
		case n >= len(i), i[n] == "**":
			return false
		case seg != "*" && seg != i[n]:
			return false
		}
	}
	return len(i) == len(o)
}

// Valid holds where pattern is well formed, as Match and Contains parse it.
func Valid(pattern string) bool {
	_, ok := parse(pattern)
	return ok
}

// parse is pattern's segments: each a key's own segment or "*", and "**"
// only last; ok is false where pattern is malformed.
func parse(pattern string) ([]string, bool) {
	segs := strings.Split(pattern, "/")
	for n, seg := range segs {
		if !segment.MatchString(seg) && seg != "*" && (seg != "**" || n != len(segs)-1) {
			return nil, false
		}
	}
	return segs, true
}
