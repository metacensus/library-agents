package sandbox

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/bound"
)

func TestSearch_Args(t *testing.T) {
	exclude := []string{"--exclude-dir=.git", "--exclude-dir=node_modules", "--exclude-dir=.venv", "--exclude-dir=__pycache__"}
	tests := []struct {
		name string
		args *pb.SearchArgs
		want []string
	}{
		{name: "success - unset is PCRE over every file, without context", args: &pb.SearchArgs{Pattern: "a+"}, want: []string{"a+", "*", "0", "32769", "512", "-P"}},
		{
			name: "success - literal, ignore_case, glob and context pass to grep",
			args: &pb.SearchArgs{Pattern: "a.b", Glob: "*.go", Literal: true, IgnoreCase: true, Context: 2},
			want: []string{"a.b", "*.go", "2", "32769", "512", "-Fi"},
		},
		{name: "success - ignore_case alone is PCRE", args: &pb.SearchArgs{Pattern: "a", IgnoreCase: true}, want: []string{"a", "*", "0", "32769", "512", "-Pi"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, want := (search{tt.args}).args(), append(tt.want, exclude...); !slices.Equal(got, want) {
				t.Errorf("got %q, want %q", got, want)
			}
		})
	}
}

func TestSearch_Result(t *testing.T) {
	match := "/w/d/a.go:1:" + strings.Repeat("x", 27) + "\n" // 40 bytes
	tests := []struct {
		name string
		args *pb.SearchArgs
		// printed is what searchFiles printed after the path; head cuts the
		// counts and the lines each to bound.TextCeiling+1 bytes.
		printed     string
		want        *pb.SearchResult
		wantErrType string
		wantMessage string
	}{
		{
			name:        "error - counts that are no numbers fail unretried",
			args:        &pb.SearchArgs{Pattern: "x"},
			printed:     "3\x00\x00",
			wantErrType: "CODE_INTERNAL",
			wantMessage: `search counted "3" matches in "" files; call again`,
		},
		{
			name:    "success - no match is an empty result",
			args:    &pb.SearchArgs{Pattern: "x"},
			printed: "0\x000\x00",
			want:    searchResult("[0 matches in 0 files under /w/d]", 0, 0, false),
		},
		{
			name:    "success - one match comes back, counted as one",
			args:    &pb.SearchArgs{Pattern: "x"},
			printed: "1\x001\x001 /w/d/a.go\n\x00/w/d/a.go:3:x\n",
			want:    searchResult("/w/d/a.go:3:x\n[1 match in 1 file under /w/d]", 1, 1, false),
		},
		{
			name:    "success - matches come back with their context, counted",
			args:    &pb.SearchArgs{Pattern: "x", Context: 1},
			printed: "3\x002\x002 /w/d/a.go\n1 /w/d/b.go\n\x00/w/d/a.go:1:x\n/w/d/a.go-2-y\n/w/d/a.go:3:x\n/w/d/b.go:7:x\n",
			want:    searchResult("/w/d/a.go:1:x\n/w/d/a.go-2-y\n/w/d/a.go:3:x\n/w/d/b.go:7:x\n[3 matches in 2 files under /w/d]", 3, 2, false),
		},
		{
			name:    "success - lines past the ceiling give counts per file, naming a search of the first",
			args:    &pb.SearchArgs{Pattern: "x", Glob: "*.go", Literal: true, IgnoreCase: true, Context: 2},
			printed: "1000\x002\x00999 /w/d/a.go\n1 /w/d/b.go\n\x00" + strings.Repeat(match, 1000)[:bound.TextCeiling+1],
			want: searchResult("999 /w/d/a.go\n1 /w/d/b.go\n"+`[1000 matches in 2 files under /w/d; counts per file in place of lines past 32 KiB; `+
				`narrower: search(pattern: "x", path: "/w/d/a.go", literal: true, ignore_case: true, context: 2)]`, 1000, 2, true),
		},
		{
			name: "success - counts past the ceiling are cut whole too",
			args: &pb.SearchArgs{Pattern: "x"},
			printed: "2000\x002000\x00" + strings.Repeat("1 /w/d/"+strings.Repeat("f", 32)+"\n", 2000)[:bound.TextCeiling+1] + "\x00" +
				strings.Repeat(match, 2000)[:bound.TextCeiling+1],
			want: searchResult(strings.Repeat("1 /w/d/"+strings.Repeat("f", 32)+"\n", 819)+`[2000 matches in 2000 files under /w/d; `+
				`counts per file in place of lines past 32 KiB; cut at 32 KiB; narrower: search(pattern: "x", path: "/w/d/`+strings.Repeat("f", 32)+`")]`,
				2000, 2000, true),
		},
		{
			name:    "success - one file's lines past the ceiling ask for a narrower pattern",
			args:    &pb.SearchArgs{Pattern: "x"},
			printed: "1000\x001\x001000 /w/d/a.go\n\x00" + strings.Repeat(match, 1000)[:bound.TextCeiling+1],
			want:    searchResult("1000 /w/d/a.go\n[1000 matches in 1 file under /w/d; counts per file in place of lines past 32 KiB; narrow the pattern]", 1000, 1, true),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := (search{tt.args}).result("/w/d", []byte(tt.printed))
			if tt.wantErrType != "" {
				assertRefused(t, err, tt.wantErrType, tt.wantMessage)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func searchResult(output string, matches, files uint32, truncated bool) *pb.SearchResult {
	return &pb.SearchResult{Output: output, Matches: matches, Files: files, Truncated: truncated}
}
