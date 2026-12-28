package grant

import "testing"

// malformed are patterns of no key: Match and Contains hold none of them.
var malformed = []string{"", "a//b", "p-*.pdf", "**/x", "a/../b", "a/**/b", ".hidden/*", "a/"}

func TestMatch(t *testing.T) {
	tests := []struct {
		name, scope, key string
		want             bool
	}{
		{name: "success - a literal matches itself", scope: "schemas/s-3.json", key: "schemas/s-3.json", want: true},
		{name: "success - a literal matches no other key", scope: "schemas/s-3.json", key: "schemas/s-4.json"},
		{name: "success - a literal matches no key below it", scope: "schemas", key: "schemas/s-3.json"},
		{name: "success - * matches one segment", scope: "papers/*", key: "papers/p-17.pdf", want: true},
		{name: "success - * matches no two segments", scope: "papers/*", key: "papers/a/b.pdf"},
		{name: "success - * matches no missing segment", scope: "papers/*", key: "papers"},
		{name: "success - ** matches one segment", scope: "runs/op-1/**", key: "runs/op-1/out.csv", want: true},
		{name: "success - ** matches many segments", scope: "runs/op-1/**", key: "runs/op-1/a/b/c.csv", want: true},
		{name: "success - ** matches no missing segment", scope: "runs/op-1/**", key: "runs/op-1"},
		{name: "success - ** matches nothing beside its prefix", scope: "runs/op-1/**", key: "runs/op-2/out.csv"},
		{name: "success - a key holding a wildcard is no key", scope: "papers/*", key: "papers/*"},
		{name: "success - an empty key is no key", scope: "**", key: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Match(tt.scope, tt.key); got != tt.want {
				t.Errorf("Match(%q, %q) = %v, want %v", tt.scope, tt.key, got, tt.want)
			}
		})
	}
	for _, scope := range malformed {
		t.Run("success - malformed "+scope+" matches nothing", func(t *testing.T) {
			for _, key := range []string{"a/b", "p-1.pdf", "x", "a/x/b", ".hidden/a"} {
				if Match(scope, key) {
					t.Errorf("Match(%q, %q) holds", scope, key)
				}
			}
		})
	}
}

func TestContains(t *testing.T) {
	tests := []struct {
		name, outer, inner string
		want               bool
	}{
		{name: "success - a pattern contains itself", outer: "a/*/c", inner: "a/*/c", want: true},
		{name: "success - * is inside **", outer: "a/**", inner: "a/*", want: true},
		{name: "success - ** is not inside *", outer: "a/*", inner: "a/**"},
		{name: "success - a literal is inside *", outer: "a/*", inner: "a/b", want: true},
		{name: "success - * is not inside a literal", outer: "a/b", inner: "a/*"},
		{name: "success - ** is inside **", outer: "a/**", inner: "a/b/**", want: true},
		{name: "success - a longer pattern is not inside a shorter one", outer: "a/*", inner: "a/b/c"},
		{name: "success - a shorter pattern is not inside a longer one", outer: "a/b/*", inner: "a/b"},
		{name: "success - ** holds nothing outside its prefix", outer: "a/**", inner: "b/**"},
		{name: "success - ** at the root holds any pattern", outer: "**", inner: "a/*/b", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Contains(tt.outer, tt.inner); got != tt.want {
				t.Errorf("Contains(%q, %q) = %v, want %v", tt.outer, tt.inner, got, tt.want)
			}
		})
	}
	for _, p := range malformed {
		t.Run("success - malformed "+p+" contains and is contained by nothing", func(t *testing.T) {
			if Contains("**", p) || Contains(p, "a/b") || Contains(p, p) {
				t.Errorf("Contains holds over %q", p)
			}
		})
	}
}

func TestValid(t *testing.T) {
	for _, p := range []string{"a", "papers/*", "runs/op-1/**", "**", "a/*/c", "~x/b.pdf"} {
		if !Valid(p) {
			t.Errorf("Valid(%q) = false, want true", p)
		}
	}
	for _, p := range malformed {
		if Valid(p) {
			t.Errorf("Valid(%q) = true, want false", p)
		}
	}
}
