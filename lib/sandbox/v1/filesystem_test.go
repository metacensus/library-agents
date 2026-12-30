package sandbox

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	execd "github.com/metacensus/library-agents/lib/execd/v1"
)

func sh(script string) []string { return []string{"sh", "-c", script} }

func TestActivities_Exec(t *testing.T) {
	big := bytes.Repeat([]byte("a"), 9<<19) // past execd's 4 MiB request
	tests := []struct {
		name      string
		noExecd   bool
		held      []string // argv an earlier attempt ran at the same step
		restarted bool     // execd, between that attempt and this one
		cwd       string   // the workspace W when empty
		argv      []string
		stdin     io.Reader
		// wantOutput writes the workspace as W.
		wantOutput    string
		wantExit      int32
		wantErrType   string
		wantRetryable bool
	}{
		{
			name:        "error - a cwd that does not exist is refused, unretried",
			cwd:         "/nonexistent",
			argv:        sh("true"),
			wantErrType: "CODE_INVALID_ARGUMENT",
		},
		{
			name:       "success - the output and exit code come back",
			argv:       sh("echo out; exit 3"),
			wantOutput: "out\n",
			wantExit:   3,
		},
		{
			name:       "success - the process runs in cwd, its locale UTF-8",
			argv:       sh("pwd; echo $LC_ALL"),
			wantOutput: "W\nC.UTF-8\n",
		},
		{
			name: "success - with no stdin the process reads none",
			argv: sh("cat"),
		},
		{
			name:       "success - stdin reaches the process in writes under execd's request, the last closing it",
			argv:       sh("wc -c | tr -d ' '"),
			stdin:      bytes.NewReader(big),
			wantOutput: "4718592\n",
		},
		{
			name:  "success - empty stdin closes it",
			argv:  sh("cat"),
			stdin: bytes.NewReader(nil),
		},
		{
			name:     "success - a process that ends before taking its stdin reports its exit",
			argv:     sh("exit 4"),
			stdin:    bytes.NewReader(big),
			wantExit: 4,
		},
		{
			name:       "success - a retry finds the process its first attempt spawned",
			held:       sh("echo first"),
			argv:       sh("echo second"),
			wantOutput: "first\n",
		},
		{
			name:       "success - a retry whose process execd no longer holds spawns it again",
			held:       sh("echo first"),
			restarted:  true,
			argv:       sh("echo second"),
			wantOutput: "second\n",
		},
		{
			name:        "error - output past execd's buffer fails unretried",
			held:        sh("head -c 2000000 /dev/zero"),
			argv:        sh("true"),
			wantErrType: "CODE_INTERNAL",
		},
		{
			name:        "error - a signaled process fails unretried",
			argv:        sh("kill -KILL $$"),
			wantErrType: "CODE_INTERNAL",
		},
		{
			name:          "error - no execd at the socket retries",
			noExecd:       true,
			argv:          sh("true"),
			wantErrType:   "OpError",
			wantRetryable: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := &Activities{address: "unix:/nonexistent/execd.sock"}, workspace(t)
			if !tt.noExecd {
				a = newExecd(t)
			}
			cwd := cmp.Or(tt.cwd, dir)
			if tt.held != nil {
				_, _, _ = attempt(t, a, cwd, nil, tt.held) //nolint:errcheck // a held run may fail, as one past the buffer does; the test reads what it left
			}
			if tt.restarted {
				a = newExecd(t)
			}
			out, exit, err := attempt(t, a, cwd, tt.stdin, tt.argv)
			if tt.wantErrType != "" {
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || appErr.Type() != tt.wantErrType || appErr.NonRetryable() == tt.wantRetryable {
					t.Fatalf("want %q, retryable %v; got %v", tt.wantErrType, tt.wantRetryable, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.ReplaceAll(out, dir, "W"); got != tt.wantOutput || exit != tt.wantExit {
				t.Errorf("got %q, exit %d; want %q, exit %d", got, exit, tt.wantOutput, tt.wantExit)
			}
			assertUnheld(t, a)
		})
	}
}

// attempt runs a.exec as the first activity a test environment schedules, so
// that each call is an attempt of one activity.
func attempt(t *testing.T, a *Activities, cwd string, stdin io.Reader, argv []string) (string, int32, error) {
	t.Helper()
	type result struct {
		Output string
		Exit   int32
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context) (result, error) {
		out, exit, err := a.Exec(ctx, "step", cwd, stdin, argv...)
		return result{string(out), exit}, err
	}, activity.RegisterOptions{Name: "exec"})
	val, err := env.ExecuteActivity("exec")
	if err != nil {
		return "", 0, err
	}
	var res result
	if err := val.Get(&res); err != nil {
		t.Fatal(err)
	}
	return res.Output, res.Exit, nil
}

// assertUnheld asserts execd holds one process, held by no agent.
func assertUnheld(t *testing.T, a *Activities) {
	t.Helper()
	list, err := execd.Client(a.address).List(t.Context(), &execdv1.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if ps := list.GetProcesses(); len(ps) != 1 || ps[0].GetHolder() != "" {
		t.Errorf("execd holds %v, want one process with no holder", ps)
	}
}

func TestExitError(t *testing.T) {
	tests := []struct {
		name        string
		exit        int32
		wantErrType string
		wantMessage string
	}{
		{name: "success - exit 0 refuses nothing", exit: 0},
		{name: "success - exit 10 is not found", exit: 10, wantErrType: "CODE_NOT_FOUND", wantMessage: "/w/f does not exist; list or search for it"},
		{name: "success - exit 11 is a directory", exit: 11, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "/w/f is a directory; list it"},
		{name: "success - exit 12 is unreadable", exit: 12, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "/w/f is unreadable; check its permissions with run"},
		{name: "success - exit 13 is not text", exit: 13, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "/w/f is not text; inspect it with run"},
		{
			name:        "success - exit 14 is a pattern that is not PCRE",
			exit:        14,
			wantErrType: "CODE_INVALID_ARGUMENT",
			wantMessage: "the pattern is not valid PCRE, so /w/f was not searched; fix it, or set literal",
		},
		{name: "success - exit 15 cannot be written", exit: 15, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "/w/f cannot be written; check it and its parents with run"},
		{name: "success - exit 16 changed under edit", exit: 16, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "/w/f changed since edit read it; edit it again"},
		{name: "success - an exit no refusal names is internal", exit: 2, wantErrType: "CODE_INTERNAL", wantMessage: "read exited 2; call again"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := exitError("read", tt.exit, "/w/f")
			if tt.wantErrType == "" {
				if err != nil {
					t.Fatalf("want nil, got %v", err)
				}
				return
			}
			assertRefused(t, err, tt.wantErrType, tt.wantMessage)
		})
	}
}

func assertRefused(t *testing.T, err error, wantType, wantMessage string) {
	t.Helper()
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.Type() != wantType || !appErr.NonRetryable() || appErr.Message() != wantMessage {
		t.Errorf("want a non-retryable %q, %q; got %v", wantType, wantMessage, err)
	}
}
