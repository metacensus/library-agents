//go:build integration

package e2e

import (
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/metacensus/library-agents/e2e/harness"
	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

func TestCommand_ServesAnAgentsCalls(t *testing.T) {
	t.Parallel()
	var counting, slept, background, invalid sandboxv1.RunResult
	var first, second sandboxv1.OutputResult
	var stopped sandboxv1.StopResult
	results := []proto.Message{&counting, &first, &second, &stopped, &slept, &background, &invalid}
	attempts := harness.New(t).Agent(
		harness.Sh("for i in $(seq 600); do echo $i; sleep 1; done").With("wait", 1),
		harness.Next("output").With("wait", 10),
		harness.Next("output").With("wait", 10),
		harness.Next("stop"),
		harness.Sh("sleep 40 && echo slept").With("wait", 60),
		harness.Sh("sleep 600 & echo started"),
		harness.Sh(`printf 'a\377b\n'`),
		harness.Done(),
	).Results(results...)

	printed := func(result interface{ GetOutput() string }) string {
		p, _ := harness.Cut(result)
		return p
	}
	streamed := printed(&counting) + printed(&first) + printed(&second)
	var seq strings.Builder
	for i := range strings.Count(streamed, "\n") {
		fmt.Fprintln(&seq, i+1)
	}
	exited := &execdv1.State{Status: execdv1.Status_STATUS_EXITED}

	tests := []struct {
		name  string
		holds bool
	}{
		{
			"success - a command outlasting wait returns a handle",
			proto.Equal(counting.GetState(), &execdv1.State{Status: execdv1.Status_STATUS_RUNNING}),
		},
		{
			"success - output streams the command by cursor, and stop ends it",
			streamed == seq.String() && printed(&first) != "" && printed(&second) != "" && second.GetCursor() == int64(len(streamed)) &&
				proto.Equal(stopped.GetState(), &execdv1.State{Status: execdv1.Status_STATUS_SIGNALED, Signal: "SIGTERM", Reason: execdv1.Reason_REASON_STOP}),
		},
		{
			// After a heartbeat timeout, attempt 2 follows the process to the same output.
			"success - a run waiting past the heartbeat timeout returns from its first attempt",
			proto.Equal(slept.GetState(), exited) && printed(&slept) == "slept\n" && attempts[4] == 1,
		},
		{
			"success - a command whose background child holds stdout returns at its own exit",
			proto.Equal(background.GetState(), exited) && printed(&background) == "started\n",
		},
		{
			"success - output that is not UTF-8 comes back valid",
			printed(&invalid) == "a\uFFFDb\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold: the calls returned %v, completed on attempts %v", results, attempts)
			}
		})
	}
}
