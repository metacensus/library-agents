package sandbox

import (
	"math"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/bound"
)

func TestRead_Program(t *testing.T) {
	tests := []struct {
		name string
		args *pb.ReadArgs
		want string
	}{
		{name: "success - unset reads from line 1 to the end", args: &pb.ReadArgs{}, want: "1,$p"},
		{name: "success - offset is the first line", args: &pb.ReadArgs{Offset: 5}, want: "5,$p"},
		{name: "success - a limit quits on the line past the run", args: &pb.ReadArgs{Offset: 5, Limit: 10}, want: "5,14p;15q"},
		{
			name: "success - the largest offset and limit do not overflow",
			args: &pb.ReadArgs{Offset: math.MaxUint32, Limit: math.MaxUint32},
			want: "4294967295,8589934589p;8589934590q",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := newRead(tt.args).program(); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRead_Result(t *testing.T) {
	line := strings.Repeat("x", 39) + "\n"
	lone := "a" + strings.Repeat("é", bound.TextCeiling) // its cut falls inside an é
	tests := []struct {
		name string
		args *pb.ReadArgs
		// printed is what readText printed after the path; head cuts its text
		// to bound.TextCeiling+1 bytes.
		printed     string
		want        *pb.ReadResult
		wantErrType string
		wantMessage string
	}{
		{
			name:        "error - a count that is no number fails unretried",
			args:        &pb.ReadArgs{},
			printed:     "\x00",
			wantErrType: "CODE_INTERNAL",
			wantMessage: `read counted "" lines; call again`,
		},
		{
			name:        "error - an offset past the last line is out of range",
			args:        &pb.ReadArgs{Offset: 4},
			printed:     "3\x00",
			wantErrType: "CODE_OUT_OF_RANGE",
			wantMessage: "offset 4 is past line 3, the last of /w/f",
		},
		{
			name:        "error - an offset past an empty file's first line is out of range",
			args:        &pb.ReadArgs{Offset: 2},
			printed:     "0\x00",
			wantErrType: "CODE_OUT_OF_RANGE",
			wantMessage: "offset 2 is past line 0, the last of /w/f",
		},
		{
			name:    "success - every line comes back, the last unended",
			args:    &pb.ReadArgs{},
			printed: "3\x00one\ntwo\nthree",
			want:    readResult("one\ntwo\nthree\n[lines 1-3 of 3]", 1, 3, 3, false),
		},
		{
			name:    "success - an empty file reads empty",
			args:    &pb.ReadArgs{},
			printed: "0\x00",
			want:    readResult("[empty]", 0, 0, 0, false),
		},
		{
			name:    "success - a run short of the end names the call reading on, with its limit",
			args:    &pb.ReadArgs{Offset: 2, Limit: 1},
			printed: "3\x00two\n",
			want:    readResult("two\n"+`[lines 2-2 of 3; next: read(path: "/w/f", offset: 3, limit: 1)]`, 2, 2, 3, false),
		},
		{
			name:    "success - lines past the ceiling are cut whole",
			args:    &pb.ReadArgs{},
			printed: "1000\x00" + strings.Repeat(line, 1000)[:bound.TextCeiling+1],
			want: readResult(strings.Repeat(line, 819)+`[lines 1-819 of 1000; cut at 32 KiB; next: read(path: "/w/f", offset: 820)]`,
				1, 819, 1000, true),
		},
		{
			name:    "success - a line filling the ceiling comes back whole",
			args:    &pb.ReadArgs{},
			printed: "2\x00" + strings.Repeat("x", bound.TextCeiling) + "\n",
			want: readResult(strings.Repeat("x", bound.TextCeiling)+"\n"+`[lines 1-1 of 2; cut at 32 KiB; next: read(path: "/w/f", offset: 2)]`,
				1, 1, 2, true),
		},
		{
			name:    "success - a lone line past the ceiling is cut on a rune, and marked",
			args:    &pb.ReadArgs{Offset: 2},
			printed: "3\x00" + lone[:bound.TextCeiling+1],
			want: readResult(lone[:bound.TextCeiling-1]+"\n"+`[lines 2-2 of 3; line 2 cut at 32 KiB; next: read(path: "/w/f", offset: 3)]`,
				2, 2, 3, true),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := newRead(tt.args).result("/w/f", []byte(tt.printed))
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

func readResult(output string, first, last, total uint32, truncated bool) *pb.ReadResult {
	return &pb.ReadResult{Output: output, Path: "/w/f", Lines: &pb.Lines{First: first, Last: last, Total: total}, Truncated: truncated, Kind: pb.ReadKind_READ_KIND_TEXT}
}
