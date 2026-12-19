package sandbox

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	execd "github.com/metacensus/library-agents/lib/execd/v1"
)

func exited(code int32) *execdv1.State {
	return &execdv1.State{Status: execdv1.Status_STATUS_EXITED, Exit: code}
}

func running() *execdv1.State { return &execdv1.State{Status: execdv1.Status_STATUS_RUNNING} }

func stopped(signal string) *execdv1.State {
	return &execdv1.State{Status: execdv1.Status_STATUS_SIGNALED, Signal: signal, Reason: execdv1.Reason_REASON_STOP}
}

func lost() *execdv1.State { return &execdv1.State{Status: execdv1.Status_STATUS_LOST} }

func ranFor(d time.Duration) *execdv1.Process {
	p := runningFor(d)
	p.Ended = timestamppb.New(time.Unix(0, 0))
	return p
}

func runningFor(d time.Duration) *execdv1.Process {
	return &execdv1.Process{Process: "P", Started: timestamppb.New(time.Unix(0, 0).Add(-d))}
}

// caller is the workflow id the activity test environment gives each activity.
const caller = "default-test-workflow-id"

var testInfo = activity.Info{
	WorkflowExecution: workflow.Execution{ID: "agent-1", RunID: "run-1"},
	ActivityID:        "7",
	StartedTime:       time.Unix(0, 0),
	Deadline:          time.Unix(0, 0).Add(10 * time.Minute),
}

func TestNewRun(t *testing.T) {
	tests := []struct {
		name        string
		persisted   string
		args        *pb.RunArgs
		wantCwd     string
		wantWait    time.Duration
		wantTimeout time.Duration
		wantLabel   string
		wantEnv     map[string]string
		wantStdin   execdv1.Stdin
	}{
		{
			name:        "success - unset, the persisted cwd, a 30s wait and a 1h timeout",
			persisted:   "/w",
			args:        &pb.RunArgs{Command: "make"},
			wantCwd:     "/w",
			wantWait:    30 * time.Second,
			wantTimeout: time.Hour,
		},
		{
			name:      "success - a relative cwd resolves against the persisted cwd",
			persisted: "/w",
			args:      &pb.RunArgs{Command: "make", Cwd: "app/../lib"},
			wantCwd:   "/w/lib",
			wantWait:  30 * time.Second,
		},
		{
			name:      "success - an absolute cwd ignores the persisted cwd",
			persisted: "/w",
			args:      &pb.RunArgs{Command: "make", Cwd: "/tmp"},
			wantCwd:   "/tmp",
			wantWait:  30 * time.Second,
		},
		{
			name:     "success - a relative cwd stays relative to the workspace root while none persists",
			args:     &pb.RunArgs{Command: "make", Cwd: "app"},
			wantCwd:  "app",
			wantWait: 30 * time.Second,
		},
		{
			name:     "success - wait 0 waits for nothing",
			args:     &pb.RunArgs{Command: "make", Wait: proto.Uint32(0)},
			wantWait: 0,
		},
		{
			name:     "success - background waits for nothing, whatever the wait",
			args:     &pb.RunArgs{Command: "make", Wait: proto.Uint32(5), Background: true},
			wantWait: 0,
		},
		{
			name:     "success - a wait past the deadline less the reply margin is cut to it",
			args:     &pb.RunArgs{Command: "make", Wait: proto.Uint32(3600)},
			wantWait: 9*time.Minute + 50*time.Second,
		},
		{
			name:        "success - a timeout is in seconds",
			args:        &pb.RunArgs{Command: "make", Timeout: 60},
			wantWait:    30 * time.Second,
			wantTimeout: time.Minute,
		},
		{
			name:        "success - a timeout past 1h is 1h",
			args:        &pb.RunArgs{Command: "make", Timeout: 7200},
			wantWait:    30 * time.Second,
			wantTimeout: time.Hour,
		},
		{
			name:     "success - env passes through",
			args:     &pb.RunArgs{Command: "make", Env: map[string]string{"GOFLAGS": "-v"}},
			wantWait: 30 * time.Second,
			wantEnv:  map[string]string{"GOFLAGS": "-v"},
		},
		{
			name:      "success - the label is the command cut to 1 KiB on a rune boundary",
			args:      &pb.RunArgs{Command: strings.Repeat("a", maxLabel-1) + "é"},
			wantWait:  30 * time.Second,
			wantLabel: strings.Repeat("a", maxLabel-1),
		},
		{
			name:      "success - interactive holds stdin open on a pipe",
			args:      &pb.RunArgs{Command: "python3", Interactive: true},
			wantWait:  30 * time.Second,
			wantStdin: execdv1.Stdin_STDIN_PIPE,
		},
		{
			name:      "success - tty, interactive too, is a terminal whose TERM is dumb",
			args:      &pb.RunArgs{Command: "python3", Interactive: true, Tty: true},
			wantWait:  30 * time.Second,
			wantEnv:   map[string]string{"TERM": "dumb"},
			wantStdin: execdv1.Stdin_STDIN_PTY,
		},
		{
			name:      "success - tty adds TERM to a copy of env",
			args:      &pb.RunArgs{Command: "python3", Tty: true, Env: map[string]string{"GOFLAGS": "-v"}},
			wantWait:  30 * time.Second,
			wantEnv:   map[string]string{"TERM": "dumb", "GOFLAGS": "-v"},
			wantStdin: execdv1.Stdin_STDIN_PTY,
		},
		{
			name:      "success - tty keeps a TERM env names",
			args:      &pb.RunArgs{Command: "python3", Tty: true, Env: map[string]string{"TERM": "xterm"}},
			wantWait:  30 * time.Second,
			wantEnv:   map[string]string{"TERM": "xterm"},
			wantStdin: execdv1.Stdin_STDIN_PTY,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := maps.Clone(tt.args.GetEnv())
			got := newRun(testInfo, &pb.RunInput{Args: tt.args, Cwd: tt.persisted})
			want := &execdv1.SpawnRequest{
				Key:     "agent-1/run-1/7",
				Holder:  "agent-1",
				Argv:    []string{"bash", "-c", wrapper, "bash", tt.args.GetCommand()},
				Cwd:     tt.wantCwd,
				Env:     tt.wantEnv,
				Stdin:   tt.wantStdin,
				Timeout: durationpb.New(cmp.Or(tt.wantTimeout, time.Hour)),
				Label:   cmp.Or(tt.wantLabel, tt.args.GetCommand()),
			}
			if !proto.Equal(got.spawn, want) || got.wait != tt.wantWait {
				t.Errorf("got %v waiting %v, want %v waiting %v", got.spawn, got.wait, want, tt.wantWait)
			}
			if !maps.Equal(tt.args.GetEnv(), env) {
				t.Errorf("env became %v, want it left %v", tt.args.GetEnv(), env)
			}
		})
	}
}

func TestStrip(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "success - CSI goes, through its final byte",
			in:   "\x1b[31mred\x1b[0m \x1b[2K\x1b[?25lok",
			want: "red ok",
		},
		{
			name: "success - a control string goes through BEL or ST, a hyperlink's text kept",
			in:   "\x1b]0;title\a\x1b]8;;https://x\x1b\\link\x1b]8;;\x1b\\ \x1bPq\x1b\\ok",
			want: "link ok",
		},
		{
			name: "success - a control string ends at another escape",
			in:   "\x1b]0;title\x1b[31mred",
			want: "red",
		},
		{
			name: "success - the other escapes go",
			in:   "\x1b(Ba\x1b7b\x1b=c\x1b8",
			want: "abc",
		},
		{
			name: "success - a malformed escape ends before its first stray byte",
			in:   "\x1b[1\nok\x1b\x01",
			want: "\nok\x01",
		},
		{
			name: "success - a control string a line breaks loses only its introducer",
			in:   "\x1b]0;ti\r\ntle\a ok",
			want: "0;ti\r\ntle\a ok",
		},
		{
			name: "success - a remainder at the start stays, as do CR, backspace and BEL",
			in:   "31mred\r\na\b_\a",
			want: "31mred\r\na\b_\a",
		},
		{
			name: "success - a CSI cut at the end is dropped",
			in:   "ok\x1b[3",
			want: "ok",
		},
		{
			name: "success - a control string cut at the end is dropped",
			in:   "ok\x1b]0;ti",
			want: "ok",
		},
		{
			name: "success - an escape cut after its ESC is dropped",
			in:   "ok\x1b",
			want: "ok",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := string(strip([]byte(tt.in))); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestCapture_Text(t *testing.T) {
	tests := []struct {
		name    string
		capture *capture
		want    string
	}{
		{
			name:    "success - head and tail strip apart, the escape an elision cuts dropped and its remainder kept",
			capture: &capture{head: []byte("\x1b[1ma\x1b[3"), tail: []byte("1mb\x1b[0m"), elided: 5},
			want:    "a\n[5 bytes elided]\n1mb\n[line]",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.capture.text("[line]"); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestElide(t *testing.T) {
	head, tail := strings.Repeat("h", headSize), strings.Repeat("t", tailSize)
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "success - text within the ceiling comes back as is", in: head + tail, want: head + tail},
		{name: "success - text past the ceiling keeps its head and tail, the bytes between marked", in: head + "middle" + tail,
			want: head + "\n[6 bytes elided]\n" + tail + "\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Elide(tt.in); got != tt.want {
				t.Errorf("got %d bytes ending %q, want %d ending %q", len(got), got[max(0, len(got)-40):], len(tt.want), tt.want[len(tt.want)-40:])
			}
		})
	}
}

func TestCommit(t *testing.T) {
	tests := []struct {
		name          string
		final         string
		wantPersisted string
		wantCwdPart   string
	}{
		{
			name:          "success - an exit with an epilogue commits its cwd",
			final:         "/w/app",
			wantPersisted: "/w/app",
			wantCwdPart:   "cwd /w/app",
		},
		{
			name:          "success - a final cwd not UTF-8 commits nothing",
			final:         "/w/\xff",
			wantPersisted: "/w",
			wantCwdPart:   "cwd unchanged: cwd not UTF-8",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			persisted, cwdPart := commit(&pb.RunInput{Args: &pb.RunArgs{}, Cwd: "/w"}, exited(0), tt.final, true)
			if persisted != tt.wantPersisted || cwdPart != tt.wantCwdPart {
				t.Errorf("got %q, %q; want %q, %q", persisted, cwdPart, tt.wantPersisted, tt.wantCwdPart)
			}
		})
	}
}

func TestStatusLine(t *testing.T) {
	tests := []struct {
		name    string
		process *execdv1.Process
		capture *capture
		cwdPart string
		want    string
	}{
		{
			name:    "success - an exit names its code, rounding elapsed to 0.1s",
			process: ranFor(1234 * time.Millisecond),
			capture: &capture{state: exited(0)},
			cwdPart: "cwd /workspace/app",
			want:    "[exited 0 after 1.2s; cwd /workspace/app]",
		},
		{
			name:    "success - a cwd left unchanged says why",
			process: ranFor(300 * time.Millisecond),
			capture: &capture{state: exited(1)},
			cwdPart: "cwd unchanged: cwd given",
			want:    "[exited 1 after 300ms; cwd unchanged: cwd given]",
		},
		{
			name:    "success - a running process names the call that continues",
			process: runningFor(30 * time.Second),
			capture: &capture{state: running()},
			cwdPart: "cwd unchanged: running",
			want:    `[running for 30s; cwd unchanged: running; next: output(process: "P")]`,
		},
		{
			name:    "success - a running process leaves out the stop it survived",
			process: runningFor(8 * time.Second),
			capture: &capture{state: &execdv1.State{Status: execdv1.Status_STATUS_RUNNING, Reason: execdv1.Reason_REASON_STOP}},
			want:    `[running for 8s; next: output(process: "P")]`,
		},
		{
			name:    "success - a signal names its reason",
			process: ranFor(time.Hour),
			capture: &capture{state: &execdv1.State{Status: execdv1.Status_STATUS_SIGNALED, Signal: "SIGKILL", Reason: execdv1.Reason_REASON_TIMEOUT}},
			cwdPart: "cwd unchanged: signaled",
			want:    "[signaled SIGKILL by timeout after 1h0m0s; cwd unchanged: signaled]",
		},
		{
			name:    "success - an ended process with bytes elided names the call that reads them",
			process: ranFor(4100 * time.Millisecond),
			capture: &capture{state: exited(0), since: 8192, elided: 67232},
			cwdPart: "cwd /workspace",
			want:    `[exited 0 after 4.1s; cwd /workspace; 67232 bytes elided; next: output(process: "P", since: 8192)]`,
		},
		{
			name:    "success - a running process execd no longer holds has no elapsed time",
			process: &execdv1.Process{Process: "P"},
			capture: &capture{state: running()},
			want:    `[running; next: output(process: "P")]`,
		},
		{
			name:    "success - an ended process execd no longer holds has no elapsed time, and no cwd part leaves it out",
			process: &execdv1.Process{Process: "P"},
			capture: &capture{state: exited(0)},
			want:    "[exited 0]",
		},
		{
			name:    "success - a lost process has no elapsed time",
			process: &execdv1.Process{Process: "P"},
			capture: &capture{state: lost()},
			cwdPart: "cwd unchanged: lost",
			want:    "[lost; cwd unchanged: lost]",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := statusLine(tt.process, tt.capture, time.Unix(0, 0), tt.cwdPart); got != tt.want {
				t.Errorf("got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestNewOutput(t *testing.T) {
	tests := []struct {
		name        string
		args        *pb.OutputArgs
		want        output
		wantErrType string
	}{
		{
			name:        "error - since with tail is refused",
			args:        &pb.OutputArgs{Since: proto.Int64(0), Tail: 2},
			wantErrType: "CODE_INVALID_ARGUMENT",
		},
		{
			name: "success - unset, the agent's cursor and no wait",
			args: &pb.OutputArgs{},
			want: output{from: 100},
		},
		{
			name: "success - since, 0 too, replaces the agent's cursor",
			args: &pb.OutputArgs{Since: proto.Int64(0)},
			want: output{},
		},
		{
			name: "success - tail passes through",
			args: &pb.OutputArgs{Tail: 2},
			want: output{from: 100, tail: 2},
		},
		{
			name: "success - a wait is in seconds",
			args: &pb.OutputArgs{Wait: 10},
			want: output{from: 100, wait: 10 * time.Second},
		},
		{
			name: "success - a wait past the deadline less the reply margin is cut to it",
			args: &pb.OutputArgs{Wait: 3600},
			want: output{from: 100, wait: 9*time.Minute + 50*time.Second},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := newOutput(testInfo, &pb.OutputInput{Args: tt.args, Since: 100})
			if tt.wantErrType != "" {
				assertFailsUnretried(t, err, tt.wantErrType)
				return
			}
			if err != nil || got != tt.want {
				t.Errorf("got %+v, %v; want %+v", got, err, tt.want)
			}
		})
	}
}

func TestNewSend(t *testing.T) {
	tests := []struct {
		name     string
		args     *pb.SendArgs
		wantWait time.Duration
	}{
		{
			name: "success - unset, an empty write and no wait",
			args: &pb.SendArgs{Process: "P"},
		},
		{
			name: "success - input is written as given, no newline added",
			args: &pb.SendArgs{Process: "P", Input: "a"},
		},
		{
			name: "success - eof closes stdin after input",
			args: &pb.SendArgs{Process: "P", Input: "a\n", Eof: true},
		},
		{
			name:     "success - a wait is in seconds",
			args:     &pb.SendArgs{Process: "P", Wait: 10},
			wantWait: 10 * time.Second,
		},
		{
			name:     "success - a wait past the deadline less the reply margin is cut to it",
			args:     &pb.SendArgs{Process: "P", Wait: 3600},
			wantWait: 9*time.Minute + 50*time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := newSend(testInfo, &pb.SendInput{Args: tt.args, Since: 100})
			want := &execdv1.WriteRequest{Process: "P", Key: "agent-1/run-1/7", Bytes: []byte(tt.args.GetInput()), Eof: tt.args.GetEof()}
			if !proto.Equal(got.write, want) || got.wait != tt.wantWait {
				t.Errorf("got %v waiting %v, want %v waiting %v", got.write, got.wait, want, tt.wantWait)
			}
		})
	}
}

func TestNewStop(t *testing.T) {
	tests := []struct {
		name        string
		signal      string
		want        string
		wantErrType string
	}{
		{name: "error - an unknown signal is refused", signal: "hup", wantErrType: "CODE_INVALID_ARGUMENT"},
		{name: "success - empty is term", want: "SIGTERM"},
		{name: "success - interrupt", signal: "interrupt", want: "SIGINT"},
		{name: "success - term", signal: "term", want: "SIGTERM"},
		{name: "success - kill", signal: "kill", want: "SIGKILL"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := newStop(&pb.StopArgs{Signal: tt.signal})
			if tt.wantErrType != "" {
				assertFailsUnretried(t, err, tt.wantErrType)
				return
			}
			if err != nil || got != tt.want {
				t.Errorf("got %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}

var elapsedPattern = regexp.MustCompile(`(after|for) \d[\d.hms]*`)

func masked(s, process string) string {
	return elapsedPattern.ReplaceAllString(strings.ReplaceAll(s, process, "P"), "$1 T")
}

func TestActivities_Run(t *testing.T) {
	tests := []struct {
		name      string
		args      *pb.RunArgs
		persisted string // the workspace W when empty
		held      string // a command an earlier attempt spawned and heartbeated
		restarted bool   // execd, between that attempt and this one
		// wantOutput and wantCwd write the workspace as W, the process as P and elapsed as T.
		wantOutput    string
		wantState     *execdv1.State
		wantCwd       string
		wantTruncated bool
		wantLog       string // what the command left in W/x.log
	}{
		{
			name:       "success - a process running when the wait passes comes back as a handle",
			args:       &pb.RunArgs{Command: "cd sub && sleep 2", Wait: proto.Uint32(1)},
			wantOutput: `[running for T; cwd unchanged: running; next: output(process: "P")]`,
			wantState:  running(),
			wantCwd:    "W",
		},
		{
			name:       "success - background returns at once",
			args:       &pb.RunArgs{Command: "sleep 1", Background: true},
			wantOutput: `[running for T; cwd unchanged: running; next: output(process: "P")]`,
			wantState:  running(),
			wantCwd:    "W",
		},
		{
			name:       "success - a timeout kills the process",
			args:       &pb.RunArgs{Command: "cd sub && sleep 5", Timeout: 1},
			wantOutput: "[signaled SIGKILL by timeout after T; cwd unchanged: signaled]",
			wantState:  &execdv1.State{Status: execdv1.Status_STATUS_SIGNALED, Signal: "SIGKILL", Reason: execdv1.Reason_REASON_TIMEOUT},
			wantCwd:    "W",
		},
		{
			name:       "success - a given cwd starts the command and commits nothing",
			args:       &pb.RunArgs{Command: "pwd", Cwd: "sub"},
			wantOutput: "W/sub\n[exited 0 after T; cwd unchanged: cwd given]",
			wantState:  exited(0),
			wantCwd:    "W",
		},
		{
			name:       "success - env reaches the command",
			args:       &pb.RunArgs{Command: "echo $FOO", Env: map[string]string{"FOO": "bar"}},
			wantOutput: "bar\n[exited 0 after T; cwd W]",
			wantState:  exited(0),
			wantCwd:    "W",
		},
		{
			name:       "success - stdin is /dev/null",
			args:       &pb.RunArgs{Command: "cat"},
			wantOutput: "[exited 0 after T; cwd W]",
			wantState:  exited(0),
			wantCwd:    "W",
		},
		{
			name:       "success - interactive holds stdin open, so a read waits on it",
			args:       &pb.RunArgs{Command: "read -t 2 x; true", Wait: proto.Uint32(1), Interactive: true},
			wantOutput: `[running for T; cwd unchanged: running; next: output(process: "P")]`,
			wantState:  running(),
			wantCwd:    "W",
		},
		{
			name:       "success - tty gives stdin and stdout a terminal whose TERM is dumb",
			args:       &pb.RunArgs{Command: "[ -t 0 ] && [ -t 1 ] && echo $TERM", Tty: true},
			wantOutput: "dumb\r\n[exited 0 after T; cwd W]",
			wantState:  exited(0),
			wantCwd:    "W",
		},
		{
			name:       "success - escapes a terminal prints are stripped",
			args:       &pb.RunArgs{Command: `printf '\033[31mred\033[0m \033]0;t\007ok\n'`, Tty: true},
			wantOutput: "red ok\r\n[exited 0 after T; cwd W]",
			wantState:  exited(0),
			wantCwd:    "W",
		},
		{
			name:       "success - an exit commits the final cwd, after an external command too",
			args:       &pb.RunArgs{Command: "cd sub && ls"},
			wantOutput: "[exited 0 after T; cwd W/sub]",
			wantState:  exited(0),
			wantCwd:    "W/sub",
		},
		{
			name:       "success - a command that replaces the shell leaves no epilogue and commits nothing",
			args:       &pb.RunArgs{Command: "cd sub && exec true"},
			wantOutput: "[exited 0 after T; cwd unchanged: no epilogue]",
			wantState:  exited(0),
			wantCwd:    "W",
		},
		{
			name:       "success - a command that redirects stdout to a file leaves the epilogue out of it",
			args:       &pb.RunArgs{Command: "exec >x.log 2>&1; echo hi"},
			wantOutput: "[exited 0 after T; cwd unchanged: no epilogue]",
			wantState:  exited(0),
			wantCwd:    "W",
			wantLog:    "hi\n",
		},
		{
			name:       "success - stdout and stderr come back merged",
			args:       &pb.RunArgs{Command: "echo out; echo err >&2"},
			wantOutput: "out\nerr\n[exited 0 after T; cwd W]",
			wantState:  exited(0),
			wantCwd:    "W",
		},
		{
			name:      "success - output past the cap keeps its head and tail around a marker",
			args:      &pb.RunArgs{Command: "head -c 100000 /dev/zero | tr '\\0' a"},
			persisted: "/",
			// The last 14 bytes read for the tail were the epilogue's.
			wantOutput: strings.Repeat("a", 8192) + "\n[67246 bytes elided]\n" + strings.Repeat("a", 24562) + "\n" +
				`[exited 0 after T; cwd /; 67246 bytes elided; next: output(process: "P", since: 8192)]`,
			wantState:     exited(0),
			wantCwd:       "/",
			wantTruncated: true,
		},
		{
			name:       "success - a retry follows the process its earlier attempt heartbeated, spawning none",
			args:       &pb.RunArgs{Command: "echo again"},
			held:       "sleep 1; echo held",
			wantOutput: "held\n[exited 0 after T; cwd W]",
			wantState:  exited(0),
			wantCwd:    "W",
		},
		{
			name:       "success - a retry whose process execd no longer holds reports it lost",
			args:       &pb.RunArgs{Command: "echo again"},
			held:       "sleep 1",
			restarted:  true,
			wantOutput: "[lost; cwd unchanged: lost]",
			wantState:  lost(),
			wantCwd:    "W",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := newExecd(t), workspace(t)
			persisted := cmp.Or(tt.persisted, dir)
			var held string
			if tt.held != "" {
				held = spawn(t, a, caller, &pb.RunInput{Args: &pb.RunArgs{Command: tt.held}, Cwd: persisted})
			}
			if tt.restarted {
				a = newExecd(t)
			}
			res := &pb.RunResult{}
			heard, err := execute(t, a, held, res, pb.RunActivityName, &pb.RunInput{Args: tt.args, Cwd: persisted})
			if err != nil {
				t.Fatal(err)
			}
			mask := strings.NewReplacer(dir, "W", res.GetProcess(), "P")
			if got := elapsedPattern.ReplaceAllString(mask.Replace(res.GetOutput()), "$1 T"); got != tt.wantOutput {
				t.Errorf("got output %q, want %q", got, tt.wantOutput)
			}
			if !proto.Equal(res.GetState(), tt.wantState) || mask.Replace(res.GetCwd()) != tt.wantCwd || res.GetTruncated() != tt.wantTruncated {
				t.Errorf("got %v, cwd %s, truncated %v; want %v, cwd %s, truncated %v",
					res.GetState(), res.GetCwd(), res.GetTruncated(), tt.wantState, tt.wantCwd, tt.wantTruncated)
			}
			if heard != res.GetProcess() {
				t.Errorf("heartbeated %q, want the process %q", heard, res.GetProcess())
			}
			if tt.wantLog != "" {
				if got, err := os.ReadFile(filepath.Join(dir, "x.log")); err != nil || string(got) != tt.wantLog {
					t.Errorf("x.log holds %q (%v), want %q", got, err, tt.wantLog)
				}
			}
			if res.GetState().GetStatus() == execdv1.Status_STATUS_RUNNING {
				assertRanOn(t, a, res.GetProcess())
			}
			assertExecd(t, a, res)
		})
	}
}

func TestActivities_RunFails(t *testing.T) {
	tests := []struct {
		name          string
		noExecd       bool
		args          *pb.RunArgs
		wantErrType   string
		wantRetryable bool
	}{
		{
			name:        "error - a cwd that does not exist is refused, unretried",
			args:        &pb.RunArgs{Command: "true", Cwd: "missing"},
			wantErrType: "CODE_INVALID_ARGUMENT",
		},
		{
			name:          "error - no execd at the socket retries",
			noExecd:       true,
			args:          &pb.RunArgs{Command: "true"},
			wantErrType:   "OpError",
			wantRetryable: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := &Activities{address: "unix:/nonexistent/execd.sock"}
			if !tt.noExecd {
				a = newExecd(t)
			}
			_, err := execute(t, a, "", &pb.RunResult{}, pb.RunActivityName, &pb.RunInput{Args: tt.args, Cwd: workspace(t)})
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || appErr.Type() != tt.wantErrType || appErr.NonRetryable() == tt.wantRetryable {
				t.Fatalf("want %q, retryable %v; got %v", tt.wantErrType, tt.wantRetryable, err)
			}
		})
	}
}

func TestActivities_Output(t *testing.T) {
	tests := []struct {
		name    string
		command string // spawned in / as run spawns it, for the caller; none leaves the process lost
		ended   bool   // awaited before output
		since   int64  // the agent's cursor
		args    *pb.OutputArgs
		// wantOutput writes the process as P and elapsed as T.
		wantOutput    string
		wantState     *execdv1.State
		wantTruncated bool
	}{
		{
			name:       "success - output reads from the agent's cursor",
			command:    "echo a; echo b",
			ended:      true,
			since:      2,
			args:       &pb.OutputArgs{},
			wantOutput: "b\n[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - since 0 replays behind the agent's cursor",
			command:    "echo a; echo b",
			ended:      true,
			since:      2,
			args:       &pb.OutputArgs{Since: proto.Int64(0)},
			wantOutput: "a\nb\n[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - tail keeps the last lines",
			command:    "echo a; echo b; echo c",
			ended:      true,
			args:       &pb.OutputArgs{Tail: 2},
			wantOutput: "b\nc\n[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - tail of fewer lines than asked keeps them all, uncut",
			command:    "echo a",
			ended:      true,
			args:       &pb.OutputArgs{Tail: 2},
			wantOutput: "a\n[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:          "success - tail of fewer lines than asked in a window past the first byte is cut",
			command:       "head -c 30000 /dev/zero | tr '\\0' a",
			ended:         true,
			args:          &pb.OutputArgs{Tail: 2},
			wantOutput:    strings.Repeat("a", 24562) + "\n[exited 0 after T]",
			wantState:     exited(0),
			wantTruncated: true,
		},
		{
			name:    "success - output past the cap from since names the call that reads its middle",
			command: "head -c 100000 /dev/zero | tr '\\0' a",
			ended:   true,
			args:    &pb.OutputArgs{Since: proto.Int64(10)},
			wantOutput: strings.Repeat("a", 8192) + "\n[67236 bytes elided]\n" + strings.Repeat("a", 24562) + "\n" +
				`[exited 0 after T; 67236 bytes elided; next: output(process: "P", since: 8202)]`,
			wantState:     exited(0),
			wantTruncated: true,
		},
		{
			name:    "success - output past execd's buffer names the oldest byte it holds",
			command: "head -c 2000000 /dev/zero | tr '\\0' a",
			ended:   true,
			args:    &pb.OutputArgs{},
			wantOutput: "[1975438 bytes elided]\n" + strings.Repeat("a", 24562) + "\n" +
				`[exited 0 after T; 1975438 bytes elided; next: output(process: "P", since: 951438)]`,
			wantState:     exited(0),
			wantTruncated: true,
		},
		{
			name:       "success - escapes are stripped, though no terminal printed them",
			command:    `printf '\033[31mred\033[0m \033]0;t\007ok\n'`,
			ended:      true,
			args:       &pb.OutputArgs{},
			wantOutput: "red ok\n[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - a wait returns on new output",
			command:    "sleep 1; echo a; sleep 2",
			args:       &pb.OutputArgs{Wait: 10},
			wantOutput: "a\n" + `[running for T; next: output(process: "P")]`,
			wantState:  running(),
		},
		{
			name:       "success - a wait returns at the end, cutting the epilogue it passed",
			command:    "sleep 1",
			args:       &pb.OutputArgs{Wait: 10},
			wantOutput: "[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - a wait that passes returns running",
			command:    "sleep 3",
			args:       &pb.OutputArgs{Wait: 1},
			wantOutput: `[running for T; next: output(process: "P")]`,
			wantState:  running(),
		},
		{
			name:       "success - a process execd never held reads lost, the agent's cursor kept",
			since:      5,
			args:       &pb.OutputArgs{},
			wantOutput: "[lost]",
			wantState:  lost(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := newExecd(t)
			process, wantCursor := "never-held", tt.since
			if tt.command != "" {
				process = spawn(t, a, caller, &pb.RunInput{Args: &pb.RunArgs{Command: tt.command}, Cwd: "/"})
			}
			if tt.ended {
				awaitEnd(t, a, process)
			}
			tt.args.Process = process
			res := &pb.OutputResult{}
			heard, err := execute(t, a, "", res, pb.OutputActivityName, &pb.OutputInput{Args: tt.args, Since: tt.since})
			if err != nil {
				t.Fatal(err)
			}
			got := masked(res.GetOutput(), process)
			if got != tt.wantOutput {
				t.Errorf("got output %q, want %q", got, tt.wantOutput)
			}
			if tt.command != "" {
				held, err := execd.Client(a.address).Info(t.Context(), &execdv1.InfoRequest{Process: process})
				if err != nil {
					t.Fatal(err)
				}
				wantCursor = held.GetEnd()
			}
			if !proto.Equal(res.GetState(), tt.wantState) || res.GetCursor() != wantCursor || res.GetTruncated() != tt.wantTruncated {
				t.Errorf("got %v, cursor %d, truncated %v; want %v, cursor %d, truncated %v",
					res.GetState(), res.GetCursor(), res.GetTruncated(), tt.wantState, wantCursor, tt.wantTruncated)
			}
			if heard != process {
				t.Errorf("heartbeated %q, want the process %q", heard, process)
			}
		})
	}
}

func TestActivities_OutputFails(t *testing.T) {
	tests := []struct {
		name        string
		holder      string // of sleep 1, which must run on; none leaves no execd
		args        *pb.OutputArgs
		wantErrType string
	}{
		{
			name:        "error - since with tail is refused before execd is dialed",
			args:        &pb.OutputArgs{Since: proto.Int64(0), Tail: 2},
			wantErrType: "CODE_INVALID_ARGUMENT",
		},
		{
			name:        "error - another agent's process is refused",
			holder:      "agent-2",
			args:        &pb.OutputArgs{},
			wantErrType: "CODE_PERMISSION_DENIED",
		},
		{
			name:        "error - since past the end is refused",
			holder:      caller,
			args:        &pb.OutputArgs{Since: proto.Int64(1000)},
			wantErrType: "CODE_OUT_OF_RANGE",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, process := &Activities{address: "unix:/nonexistent/execd.sock"}, ""
			if tt.holder != "" {
				a = newExecd(t)
				process = spawn(t, a, tt.holder, &pb.RunInput{Args: &pb.RunArgs{Command: "sleep 1"}})
			}
			tt.args.Process = process
			_, err := execute(t, a, "", &pb.OutputResult{}, pb.OutputActivityName, &pb.OutputInput{Args: tt.args})
			assertFailsUnretried(t, err, tt.wantErrType)
			if process != "" {
				assertRanOn(t, a, process)
			}
		})
	}
}

func TestActivities_Send(t *testing.T) {
	tests := []struct {
		name    string
		command string // spawned in / as run spawns it, for the caller
		tty     bool   // else interactive
		since   int64  // the agent's cursor, past the command's first output
		args    *pb.SendArgs
		retries int // of the same activity, each expecting the first attempt's result
		// wantOutput writes the process as P and elapsed as T.
		wantOutput string
		wantState  *execdv1.State
	}{
		{
			name:       "success - input reaches stdin, and what follows it within the wait returns",
			command:    "cat",
			args:       &pb.SendArgs{Input: "a\n", Wait: 1},
			wantOutput: "a\n" + `[running for T; next: output(process: "P")]`,
			wantState:  running(),
		},
		{
			name:       "success - eof closes stdin after input, and a retry once the process ended reads what followed",
			command:    "cat",
			args:       &pb.SendArgs{Input: "a", Eof: true, Wait: 10},
			retries:    1,
			wantOutput: "a\n[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - eof alone closes stdin",
			command:    "cat",
			args:       &pb.SendArgs{Eof: true, Wait: 10},
			wantOutput: "[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - output behind the agent's cursor stays out",
			command:    "echo x; cat",
			since:      2,
			args:       &pb.SendArgs{Input: "a\n", Wait: 1},
			wantOutput: "a\n" + `[running for T; next: output(process: "P")]`,
			wantState:  running(),
		},
		{
			name:       "success - the wait holds past the first output",
			command:    "read x; echo $x; sleep 1; echo b",
			args:       &pb.SendArgs{Input: "a\n", Wait: 3},
			wantOutput: "a\nb\n[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - a terminal echoes input before the output",
			command:    "read x; echo $x",
			tty:        true,
			args:       &pb.SendArgs{Input: "a\n", Wait: 3},
			wantOutput: "a\r\na\r\n[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - escapes a terminal prints after input are stripped",
			command:    `read x; printf '\033[31mred\033[0m \033]0;t\007ok\n'`,
			tty:        true,
			args:       &pb.SendArgs{Input: "a\n", Wait: 3},
			wantOutput: "a\r\nred ok\r\n[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - a retry does not write its input again",
			command:    "cat",
			args:       &pb.SendArgs{Input: "a\n", Wait: 1},
			retries:    1,
			wantOutput: "a\n" + `[running for T; next: output(process: "P")]`,
			wantState:  running(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := newExecd(t)
			client := execd.Client(a.address)
			process := spawn(t, a, caller, &pb.RunInput{Args: &pb.RunArgs{Command: tt.command, Interactive: !tt.tty, Tty: tt.tty}, Cwd: "/"})
			if tt.since > 0 {
				firstOutput(t, a, process)
			}
			tt.args.Process = process
			res := &pb.OutputResult{}
			for range 1 + tt.retries {
				heard, err := execute(t, a, "", res, pb.SendActivityName, &pb.SendInput{Args: tt.args, Since: tt.since})
				if err != nil {
					t.Fatal(err)
				}
				got := masked(res.GetOutput(), process)
				if got != tt.wantOutput {
					t.Errorf("got output %q, want %q", got, tt.wantOutput)
				}
				held, err := client.Info(t.Context(), &execdv1.InfoRequest{Process: process})
				if err != nil {
					t.Fatal(err)
				}
				if !proto.Equal(res.GetState(), tt.wantState) || res.GetCursor() != held.GetEnd() || res.GetTruncated() {
					t.Errorf("got %v, cursor %d, truncated %v; want %v, cursor %d, untruncated",
						res.GetState(), res.GetCursor(), res.GetTruncated(), tt.wantState, held.GetEnd())
				}
				if heard != process {
					t.Errorf("heartbeated %q, want the process %q", heard, process)
				}
			}
			if res.GetState().GetStatus() == execdv1.Status_STATUS_RUNNING {
				if _, err := client.Write(t.Context(), &execdv1.WriteRequest{Process: process, Eof: true}); err != nil {
					t.Fatal(err)
				}
				assertRanOn(t, a, process)
			}
		})
	}
}

func TestActivities_SendFails(t *testing.T) {
	tests := []struct {
		name        string
		holder      string      // of run, the caller when empty
		run         *pb.RunArgs // which must end exited 0, printing nothing; none leaves the process lost
		ended       bool        // awaited before send
		closed      bool        // an eof written before send
		wantErrType string
		wantMessage string // writes the process as P and elapsed as T
	}{
		{
			name:        "error - another agent's process is refused before anything is written",
			holder:      "agent-2",
			run:         &pb.RunArgs{Command: `read -t 1 x; printf %s "$x"`, Interactive: true},
			wantErrType: "CODE_PERMISSION_DENIED",
			wantMessage: "process P is another agent's",
		},
		{
			name:        "error - an ended process is refused, naming its state",
			run:         &pb.RunArgs{Command: "true"},
			ended:       true,
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "process P is exited 0 after T",
		},
		{
			name:        "error - a lost process is refused",
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "process P is lost",
		},
		{
			name:        "error - a process run neither interactive nor tty is refused",
			run:         &pb.RunArgs{Command: "sleep 1"},
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "process P has no stdin",
		},
		{
			name:        "error - a pipe an eof closed is refused",
			run:         &pb.RunArgs{Command: "sleep 1", Interactive: true},
			closed:      true,
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "process P stdin: write |1: file already closed",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, process := newExecd(t), "never-held"
			client := execd.Client(a.address)
			if tt.run != nil {
				process = spawn(t, a, cmp.Or(tt.holder, caller), &pb.RunInput{Args: tt.run})
			}
			if tt.ended {
				awaitEnd(t, a, process)
			}
			if tt.closed {
				if _, err := client.Write(t.Context(), &execdv1.WriteRequest{Process: process, Eof: true}); err != nil {
					t.Fatal(err)
				}
			}
			_, err := execute(t, a, "", &pb.OutputResult{}, pb.SendActivityName, &pb.SendInput{Args: &pb.SendArgs{Process: process, Input: "a\n"}})
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || appErr.Type() != tt.wantErrType || !appErr.NonRetryable() ||
				masked(appErr.Message(), process) != tt.wantMessage {
				t.Fatalf("want a non-retryable %q, %q; got %v", tt.wantErrType, tt.wantMessage, err)
			}
			if tt.run != nil {
				assertRanOn(t, a, process)
				read, err := client.Read(t.Context(), &execdv1.ReadRequest{Process: process})
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.HasPrefix(read.GetBytes(), epilogue) {
					t.Errorf("the process printed %q, want its epilogue alone", read.GetBytes())
				}
			}
		})
	}
}

func TestActivities_Stop(t *testing.T) {
	tests := []struct {
		name    string
		command string // spawned as run spawns it, for the caller, and stopped once it writes; none leaves the process lost
		ended   bool   // awaited before stop
		signal  string
		child   bool // the command first writes a child's PID, which stop must end
		// wantOutput writes the process as P and elapsed as T.
		wantOutput string
		wantState  *execdv1.State
		wantGrace  bool // stop takes killGrace
	}{
		{
			name:       "success - interrupt signals the process",
			command:    "sh -c 'echo ready; exec sleep 30'",
			signal:     "interrupt",
			wantOutput: "[signaled SIGINT by stop after T]",
			wantState:  stopped("SIGINT"),
		},
		{
			name:       "success - term signals the process",
			command:    "sh -c 'echo ready; exec sleep 30'",
			signal:     "term",
			wantOutput: "[signaled SIGTERM by stop after T]",
			wantState:  stopped("SIGTERM"),
		},
		{
			name:       "success - kill signals the process",
			command:    "sh -c 'echo ready; exec sleep 30'",
			signal:     "kill",
			wantOutput: "[signaled SIGKILL by stop after T]",
			wantState:  stopped("SIGKILL"),
		},
		{
			name:       "success - the signal reaches the process group, ending a child",
			command:    "sleep 30 & echo $!; wait",
			child:      true,
			wantOutput: "[signaled SIGTERM by stop after T]",
			wantState:  stopped("SIGTERM"),
		},
		{
			name:       "success - term escalates to kill past the grace",
			command:    "trap '' TERM; echo ready; sleep 30",
			signal:     "term",
			wantOutput: "[signaled SIGKILL by stop after T]",
			wantState:  stopped("SIGKILL"),
			wantGrace:  true,
		},
		{
			name:       "success - interrupt never escalates",
			command:    "trap '' INT; echo ready; sleep 8",
			signal:     "interrupt",
			wantOutput: `[running for T; next: output(process: "P")]`,
			wantState:  &execdv1.State{Status: execdv1.Status_STATUS_RUNNING, Reason: execdv1.Reason_REASON_STOP},
			wantGrace:  true,
		},
		{
			name:       "success - an ended process reads its state",
			command:    "echo ready",
			ended:      true,
			wantOutput: "[exited 0 after T]",
			wantState:  exited(0),
		},
		{
			name:       "success - a process execd never held reads lost",
			wantOutput: "[lost]",
			wantState:  lost(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := newExecd(t)
			process, ready := "never-held", ""
			if tt.command != "" {
				process = spawn(t, a, caller, &pb.RunInput{Args: &pb.RunArgs{Command: tt.command}, Cwd: workspace(t)})
				ready = firstOutput(t, a, process)
			}
			if tt.ended {
				awaitEnd(t, a, process)
			}
			stop := func() *pb.StopResult {
				res := &pb.StopResult{}
				if _, err := execute(t, a, "", res, pb.StopActivityName, &pb.StopArgs{Process: process, Signal: tt.signal}); err != nil {
					t.Fatal(err)
				}
				return res
			}
			start := time.Now()
			res := stop()
			if took := time.Since(start); (took >= killGrace) != tt.wantGrace {
				t.Errorf("stop took %v, against a %v grace", took, killGrace)
			}
			got := masked(res.GetOutput(), process)
			if got != tt.wantOutput || !proto.Equal(res.GetState(), tt.wantState) {
				t.Errorf("got %q, %v; want %q, %v", got, res.GetState(), tt.wantOutput, tt.wantState)
			}
			if res.GetState().GetStatus() != execdv1.Status_STATUS_RUNNING {
				if again := stop(); !proto.Equal(again, res) {
					t.Errorf("stopped again, got %v; want the first stop's %v", again, res)
				}
			}
			if tt.child {
				pid, err := strconv.Atoi(strings.TrimSpace(ready))
				if err != nil {
					t.Fatalf("no PID in %q", ready)
				}
				gone(t, pid)
			}
		})
	}
}

func TestActivities_StopFails(t *testing.T) {
	tests := []struct {
		name        string
		holder      string // of sleep 1, which must run on; none leaves no execd
		signal      string
		wantErrType string
	}{
		{
			name:        "error - an unknown signal is refused before execd is dialed",
			signal:      "hup",
			wantErrType: "CODE_INVALID_ARGUMENT",
		},
		{
			name:        "error - another agent's process is refused",
			holder:      "agent-2",
			wantErrType: "CODE_PERMISSION_DENIED",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, process := &Activities{address: "unix:/nonexistent/execd.sock"}, ""
			if tt.holder != "" {
				a = newExecd(t)
				process = spawn(t, a, tt.holder, &pb.RunInput{Args: &pb.RunArgs{Command: "sleep 1"}})
			}
			_, err := execute(t, a, "", &pb.StopResult{}, pb.StopActivityName, &pb.StopArgs{Process: process, Signal: tt.signal})
			assertFailsUnretried(t, err, tt.wantErrType)
			if process != "" {
				assertRanOn(t, a, process)
			}
		})
	}
}

func TestActivities_Processes(t *testing.T) {
	tests := []struct {
		name     string
		commands []string // spawned for the caller, after one for agent-2, each awaited to its end
		// wantOutput writes the caller's processes as P1, P2, … in start order, and elapsed as T.
		wantOutput string
	}{
		{
			name:       "success - the caller's own come oldest first, each its label's first line cut to 80 bytes",
			commands:   []string{"echo a\necho b", ": " + strings.Repeat("a", 77) + "é"},
			wantOutput: "P1 [exited 0 after T] echo a…\nP2 [exited 0 after T] : " + strings.Repeat("a", 77) + "…",
		},
		{
			name:       "success - none reads no processes",
			wantOutput: "[no processes]",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := newExecd(t)
			awaitEnd(t, a, spawn(t, a, "agent-2", &pb.RunInput{Args: &pb.RunArgs{Command: "true"}}))
			var mine, mask []string
			for _, command := range tt.commands {
				process := spawn(t, a, caller, &pb.RunInput{Args: &pb.RunArgs{Command: command}})
				awaitEnd(t, a, process)
				mine = append(mine, process)
				mask = append(mask, process, fmt.Sprintf("P%d", len(mine)))
			}
			res := &pb.ProcessesResult{}
			if _, err := execute(t, a, "", res, pb.ProcessesActivityName); err != nil {
				t.Fatal(err)
			}
			if got := elapsedPattern.ReplaceAllString(strings.NewReplacer(mask...).Replace(res.GetOutput()), "$1 T"); got != tt.wantOutput {
				t.Errorf("got output %q, want %q", got, tt.wantOutput)
			}
			var got []string
			for _, p := range res.GetProcesses() {
				got = append(got, p.GetProcess())
			}
			if !slices.Equal(got, mine) {
				t.Errorf("got processes %v, want %v", got, mine)
			}
		})
	}
}

// workspace is a directory holding an empty sub, named as bash's pwd names it.
func workspace(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

// spawn starts input as run does, unkeyed, for holder.
func spawn(t *testing.T, a *Activities, holder string, input *pb.RunInput) string {
	t.Helper()
	req := newRun(activity.Info{}, input).spawn
	req.Key, req.Holder = "", holder
	spawned, err := execd.Client(a.address).Spawn(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return spawned.GetProcess()
}

// execute runs the activity name once, as a retry of an attempt that
// heartbeated held if held is set, decodes its result into res, and returns
// the process it heartbeated.
func execute(t *testing.T, a *Activities, held string, res proto.Message, name string, args ...any) (string, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	pb.RegisterCommandsActivities(env, a)
	if held != "" {
		env.SetHeartbeatDetails(held)
	}
	var heard atomic.Value
	env.SetOnActivityHeartbeatListener(func(_ *activity.Info, details converter.EncodedValues) {
		var process string
		_ = details.Get(&process)
		heard.Store(process)
	})
	val, err := env.ExecuteActivity(name, args...)
	process, _ := heard.Load().(string)
	if err != nil {
		return process, err
	}
	if err := val.Get(res); err != nil {
		t.Fatal(err)
	}
	return process, nil
}

// firstOutput waits for process to write, or end.
func firstOutput(t *testing.T, a *Activities, process string) string {
	t.Helper()
	read, err := execd.Client(a.address).Read(t.Context(), &execdv1.ReadRequest{Process: process, Wait: durationpb.New(20 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	return string(read.GetBytes())
}

func gone(t *testing.T, pid int) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); syscall.Kill(pid, 0) == nil; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("child %d outlived its group's signal", pid)
		}
	}
}

func awaitEnd(t *testing.T, a *Activities, process string) *execdv1.State {
	t.Helper()
	for {
		info, err := execd.Client(a.address).Info(t.Context(), &execdv1.InfoRequest{Process: process})
		if err != nil {
			t.Fatal(err)
		}
		if info.GetState().GetStatus() != execdv1.Status_STATUS_RUNNING {
			return info.GetState()
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func assertRanOn(t *testing.T, a *Activities, process string) {
	t.Helper()
	if got := awaitEnd(t, a, process); !proto.Equal(got, exited(0)) {
		t.Errorf("the process ran on to %v, want %v", got, exited(0))
	}
}

// assertExecd asserts execd holds res's process alone, none when it is lost,
// its output ending at res's cursor once it ended.
func assertExecd(t *testing.T, a *Activities, res *pb.RunResult) {
	t.Helper()
	list, err := execd.Client(a.address).List(t.Context(), &execdv1.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	if res.GetState().GetStatus() != execdv1.Status_STATUS_LOST {
		want = []string{res.GetProcess()}
	}
	var got []string
	for _, p := range list.GetProcesses() {
		got = append(got, p.GetProcess())
		if p.GetProcess() == res.GetProcess() && res.GetState().GetStatus() != execdv1.Status_STATUS_RUNNING && p.GetEnd() != res.GetCursor() {
			t.Errorf("the cursor is %d, want the output's end, %d", res.GetCursor(), p.GetEnd())
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("execd holds %v, want %v", got, want)
	}
}
