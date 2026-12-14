//go:build integration

package e2e

import (
	"strings"
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

func TestFilesystem_ServesAnAgentsWritesAndEdits(t *testing.T) {
	t.Parallel()
	files := strings.Join([]string{
		"mkdir -p w/dir",
		"cd w",
		`printf 'a\n' > mode`,
		"chmod 754 mode",
		`printf '1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n' > code`,
		`printf 'x\na\nx x\n' > xs`,
		`printf 'a\nif x {\n\treturn\n}\n' > tabs`,
		`printf 'a\0b\n' > nul`,
		// Past execd's 1 MiB buffer and its 4 MiB request, MARK on line 1500001.
		`{ yes x | head -c 3000000; printf 'MARK\n'; yes y | head -c 3000000; } > big`,
	}, " && ")
	write := func(path, content string) harness.Reply {
		return harness.Call("write").With("path", path).With("content", content)
	}
	edit := func(path, old, new string) harness.Reply {
		return harness.Call("edit").With("path", path).With("old", old).With("new", new)
	}
	diff := func(path, hunks string) string {
		return "--- /workspace/w/" + path + "\n+++ /workspace/w/" + path + "\n" + hunks
	}

	tests := []struct {
		name string
		call harness.Reply
		// wantOutput is the output, or what a run printed before its status line.
		wantOutput string
		wantError  bool
	}{
		{
			name:       "success - write creates a file and its parents, against the persisted cwd",
			call:       write("new/dir/f", "hello\n"),
			wantOutput: "[created /workspace/w/new/dir/f; 6 bytes]",
		},
		{
			name:       "success - write replaces a file",
			call:       write("mode", "x\n"),
			wantOutput: "[replaced /workspace/w/mode; 2 bytes]",
		},
		{
			name:       "success - write takes empty content",
			call:       write("empty", ""),
			wantOutput: "[created /workspace/w/empty; 0 bytes]",
		},
		{
			name:       "error - write refuses a directory",
			call:       write("dir", "x"),
			wantOutput: "/workspace/w/dir is a directory; list it",
			wantError:  true,
		},
		{
			name:       "success - what write wrote is on disk, the replaced file keeping its mode",
			call:       harness.Sh("cat new/dir/f mode; stat -c %a mode; wc -c < empty"),
			wantOutput: "hello\nx\n754\n0\n",
		},
		{
			name:       "success - edit replaces a unique match, returning a unified diff",
			call:       edit("code", "5\n", "five\n"),
			wantOutput: diff("code", "@@ -2,7 +2,7 @@\n 2\n 3\n 4\n-5\n+five\n 6\n 7\n 8\n[1 replaced]"),
		},
		{
			name:       "error - edit refuses several matches without all, naming their lines",
			call:       edit("xs", "x", "y"),
			wantOutput: "old is in /workspace/w/xs 3 times, at lines 1, 3; add context to old to pick one, or set all",
			wantError:  true,
		},
		{
			name:       "error - edit refuses no match, naming where old is ignoring whitespace",
			call:       edit("tabs", "if x {\n  return\n}", "z"),
			wantOutput: "old is not in /workspace/w/tabs, but is at line 2 ignoring whitespace; read it and quote old exactly",
			wantError:  true,
		},
		{
			name:       "success - the refused edits left their files unchanged",
			call:       harness.Sh("cat xs tabs"),
			wantOutput: "x\na\nx x\na\nif x {\n\treturn\n}\n",
		},
		{
			name:       "success - edit with all replaces every match",
			call:       edit("xs", "x", "y").With("all", true),
			wantOutput: diff("xs", "@@ -1,3 +1,3 @@\n-x\n+y\n a\n-x x\n+y y\n[3 replaced]"),
		},
		{
			name:       "error - edit refuses no match",
			call:       edit("xs", "x", "y"),
			wantOutput: "old is not in /workspace/w/xs; read it and quote old exactly",
			wantError:  true,
		},
		{
			name:       "error - edit refuses an empty old",
			call:       edit("code", "", "x"),
			wantOutput: "old is empty; quote the text to replace, or write the whole file",
			wantError:  true,
		},
		{
			name:       "error - edit refuses old equal to new",
			call:       edit("code", "1", "1"),
			wantOutput: "old equals new; put the replacement in new",
			wantError:  true,
		},
		{
			name:       "error - edit refuses a file that is not text",
			call:       edit("nul", "a", "b"),
			wantOutput: "/workspace/w/nul is not text; inspect it with run",
			wantError:  true,
		},
		{
			name:       "error - edit refuses a missing path",
			call:       edit("missing", "a", "b"),
			wantOutput: "/workspace/w/missing does not exist; list or search for it",
			wantError:  true,
		},
		{
			name:       "success - edit reads and writes a file past execd's buffer and request",
			call:       edit("big", "MARK\n", "DONE\n"),
			wantOutput: diff("big", "@@ -1499998,7 +1499998,7 @@\n x\n x\n x\n-MARK\n+DONE\n y\n y\n y\n[1 replaced]"),
		},
		{
			name:       "success - what edit wrote is on disk",
			call:       harness.Sh("cat code xs; sed -n 1500001p big; wc -c < big"),
			wantOutput: "1\n2\n3\n4\nfive\n6\n7\n8\n9\n10\ny\na\ny y\nDONE\n6000005\n",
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
			got := outputs[i+1]
			output := got.GetOutput()
			if printed, status := harness.Cut(got); strings.HasPrefix(status, "[exited ") {
				output = printed
			}
			if output != tt.wantOutput || got.GetError() != tt.wantError {
				t.Errorf("got %q, error %v; want %q, error %v", output, got.GetError(), tt.wantOutput, tt.wantError)
			}
		})
	}
}
