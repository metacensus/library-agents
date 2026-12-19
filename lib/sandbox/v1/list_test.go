package sandbox

import (
	"math"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/bound"
)

func TestList_Args(t *testing.T) {
	prune := []string{"-name", ".git", "-o", "-name", "node_modules", "-o", "-name", ".venv", "-o", "-name", "__pycache__"}
	tests := []struct {
		name string
		args *pb.ListArgs
		want []string
	}{
		{name: "success - unset lists one level, every name", args: &pb.ListArgs{}, want: []string{"1", "32769", "*"}},
		{name: "success - depth and glob pass as given", args: &pb.ListArgs{Depth: 3, Glob: "*.go"}, want: []string{"3", "32769", "*.go"}},
		{name: "success - a depth past find's is find's largest", args: &pb.ListArgs{Depth: math.MaxUint32}, want: []string{"2147483647", "32769", "*"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, want := newList(tt.args).args(), append(tt.want, prune...); !slices.Equal(got, want) {
				t.Errorf("got %q, want %q", got, want)
			}
		})
	}
}

func TestList_Result(t *testing.T) {
	entry := "f 0 " + strings.Repeat("x", 35) + "\n" // 40 bytes
	tests := []struct {
		name string
		args *pb.ListArgs
		// printed is what listEntries printed after the path; head cuts its
		// text to bound.TextCeiling+1 bytes.
		printed     string
		want        *pb.ListResult
		wantErrType string
		wantMessage string
	}{
		{
			name:        "error - a count that is no number fails unretried",
			args:        &pb.ListArgs{},
			printed:     "\x00",
			wantErrType: "CODE_INTERNAL",
			wantMessage: `list counted "" entries; call again`,
		},
		{
			name:    "success - every entry comes back, counted",
			args:    &pb.ListArgs{},
			printed: "2\x00d 4096 src\nl 4 link -> a.go\n",
			want:    listResult("d 4096 src\nl 4 link -> a.go\n[2 entries]", 2, false),
		},
		{
			name:    "success - one entry is counted as one",
			args:    &pb.ListArgs{},
			printed: "1\x00f 3 a.go\n",
			want:    listResult("f 3 a.go\n[1 entry]", 1, false),
		},
		{
			name:    "success - no entries list empty",
			args:    &pb.ListArgs{},
			printed: "0\x00",
			want:    listResult("[0 entries]", 0, false),
		},
		{
			name:    "success - below one level, the status line names the prune set",
			args:    &pb.ListArgs{Depth: 2},
			printed: "1\x00f 3 src/a.go\n",
			want:    listResult("f 3 src/a.go\n[1 entry; not entered: .git, node_modules, .venv, __pycache__]", 1, false),
		},
		{
			name:    "success - one level past the ceiling is cut whole, the total kept, and narrowed with glob",
			args:    &pb.ListArgs{},
			printed: "1000\x00" + strings.Repeat(entry, 1000)[:bound.TextCeiling+1],
			want:    listResult(strings.Repeat(entry, 819)+"[819 of 1000 entries; cut at 32 KiB; narrow with glob]", 1000, true),
		},
		{
			name:    "success - levels past the ceiling name the call a level shallower, with the glob",
			args:    &pb.ListArgs{Depth: 3, Glob: "*.go"},
			printed: "1000\x00" + strings.Repeat(entry, 1000)[:bound.TextCeiling+1],
			want: listResult(strings.Repeat(entry, 819)+`[819 of 1000 entries; cut at 32 KiB; narrower: list(path: "/w/d", depth: 2, glob: "*.go"); `+
				"not entered: .git, node_modules, .venv, __pycache__]", 1000, true),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := newList(tt.args).result("/w/d", []byte(tt.printed))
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

func listResult(output string, entries uint32, truncated bool) *pb.ListResult {
	return &pb.ListResult{Output: output, Path: "/w/d", Entries: entries, Truncated: truncated}
}
