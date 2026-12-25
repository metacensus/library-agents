package sandbox

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

var errRecordLost = errors.New("record lost")

func TestNewEdit(t *testing.T) {
	tests := []struct {
		name        string
		args        *pb.EditArgs
		wantErrType string
		wantMessage string
	}{
		{
			name:        "error - an empty old changes nothing",
			args:        &pb.EditArgs{New: proto.String("b")},
			wantErrType: "CODE_INVALID_ARGUMENT",
			wantMessage: "old is empty; quote the text to replace, or write the whole file",
		},
		{
			name:        "error - old equal to new changes nothing",
			args:        &pb.EditArgs{Old: "a", New: proto.String("a")},
			wantErrType: "CODE_INVALID_ARGUMENT",
			wantMessage: "old equals new; put the replacement in new",
		},
		{name: "success - an empty new deletes old", args: &pb.EditArgs{Old: "a", New: proto.String("")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newEdit(tt.args)
			if tt.wantErrType != "" {
				assertRefused(t, err, tt.wantErrType, tt.wantMessage)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEdit_Apply(t *testing.T) {
	const header = "--- /w/f\n+++ /w/f\n"
	lines := strings.Repeat("x\n", 10000)
	var listed []string
	for line := range 5645 {
		listed = append(listed, strconv.Itoa(line+1))
	}
	tests := []struct {
		name        string
		args        *pb.EditArgs
		text        string
		wantOutput  string
		wantAfter   string
		wantErrType string
		wantMessage string
	}{
		{
			name:        "error - a file with a NUL is not text",
			args:        &pb.EditArgs{Old: "a", New: proto.String("b")},
			text:        "a\x00\n",
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "/w/f is not text; inspect it with run",
		},
		{
			name:        "error - a file that is not UTF-8 is not text",
			args:        &pb.EditArgs{Old: "a", New: proto.String("b")},
			text:        "a\xff\n",
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "/w/f is not text; inspect it with run",
		},
		{
			name:        "error - no match is refused",
			args:        &pb.EditArgs{Old: "z", New: proto.String("b")},
			text:        "a\n",
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "old is not in /w/f; read it and quote old exactly",
		},
		{
			name:        "error - no match names the lines old is at ignoring whitespace",
			args:        &pb.EditArgs{Old: "if x {\n  return\n}", New: proto.String("b")},
			text:        "a\nif x {\n\treturn\n}\nb\nif  x {\n\treturn }\n",
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "old is not in /w/f, but is at lines 2, 6 ignoring whitespace; read it and quote old exactly",
		},
		{
			name:        "error - several matches without all name their lines",
			args:        &pb.EditArgs{Old: "x", New: proto.String("y")},
			text:        "x\na\nx x\n",
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "old is in /w/f 3 times, at lines 1, 3; add context to old to pick one, or set all",
		},
		{
			name:        "error - several matches on one line name it",
			args:        &pb.EditArgs{Old: "x", New: proto.String("y")},
			text:        "x x\n",
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "old is in /w/f 2 times, at line 1; add context to old to pick one, or set all",
		},
		{
			name:        "error - lines past the text ceiling are cut from the list",
			args:        &pb.EditArgs{Old: "x", New: proto.String("y")},
			text:        lines,
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "old is in /w/f 10000 times, at lines " + strings.Join(listed, ", ") + ", …; add context to old to pick one, or set all",
		},
		{
			name:       "success - a unique match is replaced, its diff holding three lines of context",
			args:       &pb.EditArgs{Old: "5\n", New: proto.String("five\n")},
			text:       "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n",
			wantOutput: header + "@@ -2,7 +2,7 @@\n 2\n 3\n 4\n-5\n+five\n 6\n 7\n 8\n[1 replaced]",
			wantAfter:  "1\n2\n3\n4\nfive\n6\n7\n8\n9\n10\n",
		},
		{
			name:       "success - all replaces matches far apart, a hunk each",
			args:       &pb.EditArgs{Old: "x", New: proto.String("y"), All: true},
			text:       "a\nx\nc\nd\ne\nf\ng\nh\ni\nj\nk\nl\nm\nx\no\n",
			wantOutput: header + "@@ -1,5 +1,5 @@\n a\n-x\n+y\n c\n d\n e\n@@ -11,5 +11,5 @@\n k\n l\n m\n-x\n+y\n o\n[2 replaced]",
			wantAfter:  "a\ny\nc\nd\ne\nf\ng\nh\ni\nj\nk\nl\nm\ny\no\n",
		},
		{
			name:       "success - all joins matches sharing or abutting a line",
			args:       &pb.EditArgs{Old: "x", New: proto.String("yy"), All: true},
			text:       "a\nx x\nx\nb\n",
			wantOutput: header + "@@ -1,4 +1,4 @@\n a\n-x x\n-x\n+yy yy\n+yy\n b\n[3 replaced]",
			wantAfter:  "a\nyy yy\nyy\nb\n",
		},
		{
			name:       "success - a last line without a newline is marked",
			args:       &pb.EditArgs{Old: "b", New: proto.String("c")},
			text:       "a\nb",
			wantOutput: header + "@@ -1,2 +1,2 @@\n a\n-b\n\\ No newline at end of file\n+c\n\\ No newline at end of file\n[1 replaced]",
			wantAfter:  "a\nc",
		},
		{
			name:       "success - an empty new deletes a line",
			args:       &pb.EditArgs{Old: "b\n", New: proto.String("")},
			text:       "a\nb\nc\n",
			wantOutput: header + "@@ -1,3 +1,2 @@\n a\n-b\n c\n[1 replaced]",
			wantAfter:  "a\nc\n",
		},
		{
			name:       "success - an emptied file's side starts at line 0",
			args:       &pb.EditArgs{Old: "a\n", New: proto.String("")},
			text:       "a\n",
			wantOutput: header + "@@ -1,1 +0,0 @@\n-a\n[1 replaced]",
		},
		{
			name:       "success - a replacement ending its run mid-line joins the next line",
			args:       &pb.EditArgs{Old: "a\n", New: proto.String("x")},
			text:       "a\nb\nc\n",
			wantOutput: header + "@@ -1,3 +1,2 @@\n-a\n-b\n+xb\n c\n[1 replaced]",
			wantAfter:  "xb\nc\n",
		},
		{
			name:       "success - an empty new after a line's start joins the next line",
			args:       &pb.EditArgs{Old: "b\n", New: proto.String("")},
			text:       "ab\ncd\nef\n",
			wantOutput: header + "@@ -1,3 +1,2 @@\n-ab\n-cd\n+acd\n ef\n[1 replaced]",
			wantAfter:  "acd\nef\n",
		},
		{
			name: "success - a diff past the text ceiling is cut whole, naming the read of what it hid",
			args: &pb.EditArgs{Old: "x", New: proto.String("y"), All: true},
			text: strings.Repeat("x\n", 6000),
			wantOutput: header + "@@ -1,6000 +1,6000 @@\n" + strings.Repeat("-x\n", 6000) + strings.Repeat("+y\n", 4909) +
				`[6000 replaced; diff cut at 32 KiB; next: read(path: "/w/f", offset: 4910)]`,
			wantAfter: strings.Repeat("y\n", 6000),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, err := newEdit(tt.args)
			if err != nil {
				t.Fatal(err)
			}
			got, after, err := e.apply("/w/f", []byte(tt.text))
			if tt.wantErrType != "" {
				assertRefused(t, err, tt.wantErrType, tt.wantMessage)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.GetOutput() != tt.wantOutput || got.GetPath() != "/w/f" || string(after) != tt.wantAfter {
				t.Errorf("got %q at %s, then %q; want %q, then %q", got.GetOutput(), got.GetPath(), after, tt.wantOutput, tt.wantAfter)
			}
		})
	}
}

func TestHiddenLine(t *testing.T) {
	const diff = "--- /w/f\n+++ /w/f\n@@ -1,3 +1,3 @@\n a\n-b\n+c\n d\n@@ -10,1 +10,2 @@\n-x\n+y\n+z\n"
	tests := []struct {
		name string
		kept string // the diff's head the cut kept
		want int
	}{
		{name: "success - a cut at a hunk's head hides its first new line", kept: "--- /w/f\n+++ /w/f\n@@ -1,3 +1,3 @@\n", want: 1},
		{name: "success - a cut after a removed line hides the added one", kept: "--- /w/f\n+++ /w/f\n@@ -1,3 +1,3 @@\n a\n-b\n", want: 2},
		{name: "success - a cut between hunks hides the next hunk's first new line", kept: diff[:strings.Index(diff, "@@ -10")], want: 10},
		{name: "success - a cut inside a later hunk counts from its head", kept: diff[:strings.Index(diff, "+z")], want: 11},
		{name: "success - a cut hiding no new line hides none", kept: diff, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := hiddenLine([]byte(diff), len(tt.kept)); got != tt.want {
				t.Errorf("got %d, want %d", got, tt.want)
			}
		})
	}
}

func TestActivities_Edit(t *testing.T) {
	tests := []struct {
		name        string
		args        *pb.EditArgs
		recorded    bool // an earlier attempt recorded a result, having written its file
		wantErrType string
	}{
		{
			name:        "error - an empty old is refused before the file is reached",
			args:        &pb.EditArgs{Path: "f", New: proto.String("b")},
			wantErrType: "CODE_INVALID_ARGUMENT",
		},
		{
			name:     "success - a retry finding the file at the hash its first attempt recorded reports that attempt's result",
			args:     &pb.EditArgs{Path: "f", Old: "a", New: proto.String("b")},
			recorded: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, path := &Activities{address: "unix:/nonexistent/execd.sock"}, filepath.Join(workspace(t), "f")
			want := &pb.EditResult{Output: "diff\n[1 replaced]", Path: path, Replaced: 1}
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			if tt.recorded {
				a = newExecd(t)
				fill(t, path, "b\n")
				env.SetHeartbeatDetails(written{Result: want, Hash: hash([]byte("b\n"))})
			}
			env.RegisterActivity(a.Edit)
			val, err := env.ExecuteActivity(a.Edit, &pb.EditInput{Args: tt.args})
			if tt.wantErrType != "" {
				assertFailsUnretried(t, err, tt.wantErrType)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var got pb.EditResult
			if err := val.Get(&got); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(&got, want) || contents(t, path) != "b\n" {
				t.Errorf("got %v, the file %q; want %v, the file unchanged", &got, contents(t, path), want)
			}
		})
	}
}

func TestActivities_Recorded(t *testing.T) {
	tests := []struct {
		name     string
		recorded bool   // an earlier attempt recorded a result and the hash of "b\n"
		held     string // the file's text; none when empty
	}{
		{name: "success - with no record there is none to report, nor to beat", held: "b\n"},
		{name: "success - a file elsewhere reports none, the beats carrying the record it inherits", recorded: true, held: "c\n"},
		{name: "success - a file gone reports none", recorded: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, path := &Activities{address: "unix:/nonexistent/execd.sock"}, filepath.Join(workspace(t), "f")
			if tt.held != "" {
				fill(t, path, tt.held)
			}
			record := written{Result: &pb.EditResult{Output: "diff\n[1 replaced]", Path: path, Replaced: 1}, Hash: hash([]byte("b\n"))}
			var details any
			if tt.recorded {
				a, details = newExecd(t), record
			}
			beats := &heartbeats{}
			val, err := asActivity(t, details, func(ctx context.Context) (*pb.EditResult, error) { return a.recorded(ctx, beats) })
			if err != nil {
				t.Fatal(err)
			}
			if val.HasValue() {
				t.Errorf("got %v, want none", val)
			}
			if !tt.recorded {
				if len(beats.details) != 0 {
					t.Errorf("beats carry %v, want none", beats.details)
				}
				return
			}
			if len(beats.details) != 1 {
				t.Fatalf("beats carry %v, want the inherited record", beats.details)
			}
			if w, ok := beats.details[0].(written); !ok || !proto.Equal(w.Result, record.Result) || w.Hash != record.Hash {
				t.Errorf("beats carry %v, want %v", w, record)
			}
		})
	}
}

func TestActivities_Commit(t *testing.T) {
	const before, after = "a\n", "b\n"
	tests := []struct {
		name         string
		held         string // the file's text when commit begins
		recordErr    error
		wantHeld     string
		wantErrType  string
		wantRecorded bool
	}{
		{
			name:      "error - a record the server does not take writes nothing",
			held:      before,
			recordErr: errRecordLost,
			wantHeld:  before,
		},
		{
			name:         "error - a file changed since its read is refused, unwritten",
			held:         "c\n",
			wantHeld:     "c\n",
			wantErrType:  "CODE_FAILED_PRECONDITION",
			wantRecorded: true,
		},
		{
			name:         "success - the result is recorded before the file is written in place",
			held:         before,
			wantHeld:     after,
			wantRecorded: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, path := newExecd(t), filepath.Join(workspace(t), "f")
			fill(t, path, tt.held)
			if err := os.Chmod(path, 0o754); err != nil {
				t.Fatal(err)
			}
			result := &pb.EditResult{Output: "diff\n[1 replaced]", Path: path, Replaced: 1}
			var recorded []any
			var heldAtRecord string
			beats := &heartbeats{send: func(_ context.Context, details ...any) error {
				recorded, heldAtRecord = details, contents(t, path)
				return tt.recordErr
			}}
			_, err := asActivity(t, nil, func(ctx context.Context) error {
				return a.commit(ctx, beats, result, []byte(before), []byte(after))
			})
			switch {
			case tt.recordErr != nil:
				if err == nil || !strings.Contains(err.Error(), tt.recordErr.Error()) {
					t.Errorf("want %v, got %v", tt.recordErr, err)
				}
			case tt.wantErrType != "":
				assertFailsUnretried(t, err, tt.wantErrType)
			case err != nil:
				t.Fatal(err)
			}
			if got := contents(t, path); got != tt.wantHeld {
				t.Errorf("the file holds %q, want %q", got, tt.wantHeld)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode().Perm() != 0o754 {
				t.Errorf("the file's mode is %v, want 0754", info.Mode())
			}
			if !tt.wantRecorded {
				return
			}
			if len(recorded) != 1 {
				t.Fatalf("recorded %v, want one record", recorded)
			}
			if w, ok := recorded[0].(written); !ok || !proto.Equal(w.Result, result) || w.Hash != hash([]byte(after)) || heldAtRecord != tt.held {
				t.Errorf("recorded %v over %q; want the result and %s's hash over %q", recorded, heldAtRecord, after, tt.held)
			}
		})
	}
}

func TestHeartbeats_Keep(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sent := make(chan []any)
	h := &heartbeats{send: func(ctx context.Context, details ...any) error {
		select {
		case sent <- details:
		case <-ctx.Done():
		}
		return nil
	}}
	go h.keep(ctx, time.Millisecond)
	if details := <-sent; len(details) != 0 {
		t.Fatalf("before a record, beat %v; want no details", details)
	}
	go func() { _ = h.record(ctx, "r") }() //nolint:errcheck // the test reads the beats record sends, not its return
	for beats := 0; beats < 3; {
		switch details := <-sent; {
		case len(details) == 1 && details[0] == "r":
			beats++
		case beats > 0:
			t.Fatalf("after the record, beat %v", details)
		}
	}
}

// asActivity runs f as a test environment's activity, as a retry of an
// attempt that heartbeated details unless nil.
func asActivity(t *testing.T, details, f any) (converter.EncodedValue, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	if details != nil {
		env.SetHeartbeatDetails(details)
	}
	env.RegisterActivityWithOptions(f, activity.RegisterOptions{Name: "f"})
	return env.ExecuteActivity("f")
}

func fill(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

func contents(t *testing.T, path string) string {
	t.Helper()
	text, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return string(text)
}
