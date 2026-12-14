//go:build integration

package e2e

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

func TestFilesystem_ServesAnAgentsReads(t *testing.T) {
	t.Parallel()
	line := strings.Repeat("x", 39)
	files := strings.Join([]string{
		"mkdir -p r/dir",
		"cd r",
		`printf 'one\ntwo\nthree' > lines`,
		"yes " + line + " | head -n 1000 > long",
		`{ head -c 40000 /dev/zero | tr '\0' x; printf '\nnext\n'; } > lone`,
		": > empty",
		`printf 'a\0b\n' > nul`,
		`printf 'a\377b\n' > bad`,
	}, " && ")
	read := func(path string) harness.Reply { return harness.Call("read").With("path", path) }

	tests := []struct {
		name       string
		call       harness.Reply
		wantOutput string
		wantError  bool
	}{
		{
			name:       "success - a file reads whole, against the persisted cwd",
			call:       read("lines"),
			wantOutput: "one\ntwo\nthree\n[lines 1-3 of 3]",
		},
		{
			name:       "success - a run short of the end names the call reading on, by absolute path",
			call:       read("lines").With("offset", 2).With("limit", 1),
			wantOutput: "two\n" + `[lines 2-2 of 3; next: read(path: "/workspace/r/lines", offset: 3, limit: 1)]`,
		},
		{
			name:       "success - an absolute path reads as given",
			call:       read("/workspace/r/lines").With("offset", 3),
			wantOutput: "three\n[lines 3-3 of 3]",
		},
		{
			name:       "success - lines past the ceiling are cut whole",
			call:       read("long"),
			wantOutput: strings.Repeat(line+"\n", 819) + `[lines 1-819 of 1000; cut at 32 KiB; next: read(path: "/workspace/r/long", offset: 820)]`,
		},
		{
			name:       "success - a lone line past the ceiling is cut, and marked",
			call:       read("lone"),
			wantOutput: strings.Repeat("x", 32<<10) + "\n" + `[lines 1-1 of 2; line 1 cut at 32 KiB; next: read(path: "/workspace/r/lone", offset: 2)]`,
		},
		{
			name:       "success - an empty file reads empty",
			call:       read("empty"),
			wantOutput: "[empty]",
		},
		{
			name:       "error - a missing path is not found",
			call:       read("missing"),
			wantOutput: "/workspace/r/missing does not exist; list or search for it",
			wantError:  true,
		},
		{
			name:       "error - a directory is refused",
			call:       read("dir"),
			wantOutput: "/workspace/r/dir is a directory; list it",
			wantError:  true,
		},
		{
			name:       "error - a file with a NUL is not text",
			call:       read("nul"),
			wantOutput: "/workspace/r/nul is not text; inspect it with run",
			wantError:  true,
		},
		{
			name:       "error - a file that is not UTF-8 is not text",
			call:       read("bad"),
			wantOutput: "/workspace/r/bad is not text; inspect it with run",
			wantError:  true,
		},
		{
			name:       "error - an offset past the last line is out of range",
			call:       read("lines").With("offset", 4),
			wantOutput: "offset 4 is past line 3, the last of /workspace/r/lines",
			wantError:  true,
		},
	}
	replies := []harness.Reply{harness.Sh(files)}
	for _, tt := range tests {
		replies = append(replies, tt.call)
	}
	outputs := harness.New(t).Agent(append(replies, harness.Done())...).ToolOutputs()
	if len(outputs) != len(replies) {
		t.Fatalf("the agent answered %d calls, not %d: %v", len(outputs), len(replies), outputs)
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := outputs[i+1]; got.GetOutput() != tt.wantOutput || got.GetError() != tt.wantError {
				t.Errorf("got %q, error %v; want %q, error %v", got.GetOutput(), got.GetError(), tt.wantOutput, tt.wantError)
			}
		})
	}
}

func TestFilesystem_ServesAnAgentsListsAndSearches(t *testing.T) {
	t.Parallel()
	files := strings.Join([]string{
		"mkdir -p t/src/sub t/.git/objects t/node_modules/m/node_modules/n hits big/many",
		"seq -f 'big/many/file-%05g.txt' 3000 | xargs touch",
		"yes foo | head -n 1000 | tee hits/h2 hits/h3 > hits/h1",
		"cd t",
		`printf 'foo one\nfo two\nthree\nFOO four\n' > a.go`,
		`printf 'x\n' > B`,
		`printf 'a.b\naxb\n' > a-b`,
		`printf 'foo\0bin\n' > bin`,
		"echo foo | tee src/sub/c.go .git/objects/o node_modules/m/i.js node_modules/m/node_modules/n/j.js",
		"ln -s a.go link",
		`{ printf foo; head -c 600 /dev/zero | tr '\0' x; echo; } > long`,
	}, " && ")
	list := func() harness.Reply { return harness.Call("list") }
	search := func(pattern string) harness.Reply { return harness.Call("search").With("pattern", pattern) }
	notEntered := "not entered: .git, node_modules, .venv, __pycache__"
	var many strings.Builder
	for i := 1; i <= 1365; i++ {
		fmt.Fprintf(&many, "f 0 many/file-%05d.txt\n", i)
	}

	tests := []struct {
		name       string
		call       harness.Reply
		wantOutput string
		wantError  bool
	}{
		{
			name:       "success - a directory's entries come in byte order, each its type, size and path, a link with its target",
			call:       list(),
			wantOutput: "d _ .git\nf 2 B\nf 8 a-b\nf 30 a.go\nf 8 bin\nl 4 link -> a.go\nf 604 long\nd _ node_modules\nd _ src\n[9 entries]",
		},
		{
			name: "success - depth enters every directory but the prune set, which the status line names",
			call: list().With("depth", 3),
			wantOutput: "d _ .git\nf 2 B\nf 8 a-b\nf 30 a.go\nf 8 bin\nl 4 link -> a.go\nf 604 long\nd _ node_modules\nd _ src\nd _ src/sub\nf 4 src/sub/c.go\n" +
				"[11 entries; " + notEntered + "]",
		},
		{
			name:       "success - glob matches an entry's name at any depth",
			call:       list().With("depth", 3).With("glob", "*.go"),
			wantOutput: "f 30 a.go\nf 4 src/sub/c.go\n[2 entries; " + notEntered + "]",
		},
		{
			name:       "success - a path in the prune set is entered, but none below it",
			call:       list().With("path", "node_modules").With("depth", 3),
			wantOutput: "d _ m\nf 4 m/i.js\nd _ m/node_modules\n[3 entries; " + notEntered + "]",
		},
		{
			name:       "success - a file lists as its own entry",
			call:       list().With("path", "a.go"),
			wantOutput: "f 30 a.go\n[1 entry]",
		},
		{
			name: "success - past the ceiling, entries are cut whole, the total kept, and a narrower call named",
			call: list().With("path", "/workspace/big").With("depth", 2).With("glob", "file-*"),
			wantOutput: many.String() +
				`[1365 of 3000 entries; cut at 32 KiB; narrower: list(path: "/workspace/big", depth: 1, glob: "file-*"); ` + notEntered + "]",
		},
		{
			name:       "error - a missing path is not found",
			call:       list().With("path", "missing"),
			wantOutput: "/workspace/t/missing does not exist; list or search for it",
			wantError:  true,
		},
		{
			name: "success - matches come by path in byte order, their text cut at 512 bytes, skipping binary files and the prune set",
			call: search("^foo"),
			wantOutput: "/workspace/t/a.go:1:foo one\n/workspace/t/long:1:foo" + strings.Repeat("x", 509) +
				"\n/workspace/t/src/sub/c.go:1:foo\n[3 matches in 3 files under /workspace/t]",
		},
		{
			name:       "success - a pattern is PCRE",
			call:       search(`fo+(?=\s)`).With("path", "a.go"),
			wantOutput: "/workspace/t/a.go:1:foo one\n/workspace/t/a.go:2:fo two\n[2 matches in 1 file under /workspace/t/a.go]",
		},
		{
			name:       "success - a literal pattern matches as text",
			call:       search("a.b").With("literal", true),
			wantOutput: "/workspace/t/a-b:1:a.b\n[1 match in 1 file under /workspace/t]",
		},
		{
			name: "success - context shows the lines around each match, in line order",
			call: search("foo").With("path", "a.go").With("ignore_case", true).With("context", 1),
			wantOutput: "/workspace/t/a.go:1:foo one\n/workspace/t/a.go-2-fo two\n/workspace/t/a.go-3-three\n/workspace/t/a.go:4:FOO four\n" +
				"[2 matches in 1 file under /workspace/t/a.go]",
		},
		{
			name:       "success - glob matches a file's name",
			call:       search("foo").With("glob", "*.go"),
			wantOutput: "/workspace/t/a.go:1:foo one\n/workspace/t/src/sub/c.go:1:foo\n[2 matches in 2 files under /workspace/t]",
		},
		{
			name:       "success - a path in the prune set is searched, but none below it",
			call:       search("foo").With("path", "node_modules"),
			wantOutput: "/workspace/t/node_modules/m/i.js:1:foo\n[1 match in 1 file under /workspace/t/node_modules]",
		},
		{
			name:       "success - no match is an empty result",
			call:       search("absent"),
			wantOutput: "[0 matches in 0 files under /workspace/t]",
		},
		{
			name: "success - past the ceiling, counts per file replace the lines, and a narrower call is named",
			call: search("foo").With("path", "/workspace/hits"),
			wantOutput: "1000 /workspace/hits/h1\n1000 /workspace/hits/h2\n1000 /workspace/hits/h3\n" +
				`[3000 matches in 3 files under /workspace/hits; counts per file in place of lines past 32 KiB; narrower: search(pattern: "foo", path: "/workspace/hits/h1")]`,
		},
		{
			name:       "error - a pattern that is not PCRE is refused",
			call:       search("("),
			wantOutput: "the pattern is not valid PCRE, so /workspace/t was not searched; fix it, or set literal",
			wantError:  true,
		},
	}
	replies := []harness.Reply{harness.Sh(files)}
	for _, tt := range tests {
		replies = append(replies, tt.call)
	}
	outputs := harness.New(t).Agent(append(replies, harness.Done())...).ToolOutputs()
	if len(outputs) != len(replies) {
		t.Fatalf("the agent answered %d calls, not %d: %v", len(outputs), len(replies), outputs)
	}
	dirSize := regexp.MustCompile(`(?m)^d \d+ `) // a directory's size varies by filesystem
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := outputs[i+1]
			if output := dirSize.ReplaceAllString(got.GetOutput(), "d _ "); output != tt.wantOutput || got.GetError() != tt.wantError {
				t.Errorf("got %q, error %v; want %q, error %v", output, got.GetError(), tt.wantOutput, tt.wantError)
			}
		})
	}
}
