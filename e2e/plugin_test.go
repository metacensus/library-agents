//go:build integration

package e2e

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/temporalproto"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
)

func TestPlugin(t *testing.T) {
	t.Parallel()
	binary := filepath.Join(t.TempDir(), "operant")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-C", "plugin", "-o", binary, "./cmd/operant").CombinedOutput(); err != nil {
		t.Fatalf("building the plugin's operant worker: %v\n%s", err, out)
	}
	s := harness.New(t)
	worker, queue := s.OperantWorker(binary)

	tests := []struct {
		name       string
		operant    string
		want       string
		wantDenied string
	}{
		{name: "success - two calls on a type that serves the toolset share its state", operant: "plugin", want: "2 words, 2 so far\n3 words, 5 so far"},
		{name: "error - a type that does not list the toolset is denied", operant: "container", wantDenied: "toolset not served: count"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(worker, harness.WaitLimit)
			defer cancel()
			run, err := s.Temporal().ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: t.Name(), TaskQueue: queue},
				tt.operant, &agentv1.Task{Scope: "one two\nthree four five"})
			if err == nil {
				err = run.Get(ctx, nil)
			}
			if cause := context.Cause(ctx); cause != nil {
				t.Fatal(cause)
			}
			if tt.wantDenied != "" {
				var appErr *temporal.ApplicationError
				var denied operant.LeaseDenied
				if !errors.As(err, &appErr) || appErr.Type() != operant.LeaseDeniedType || appErr.Details(&denied) != nil ||
					denied.Cause != sandboxv1.DenyCause_DENY_CAUSE_TOOLSET_NOT_SERVED || !strings.HasSuffix(appErr.Message(), tt.wantDenied) {
					t.Fatalf("the Operant ended with %v, cause %v; want it denied with %q", err, denied.Cause, tt.wantDenied)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			result, err := operant.GetResult[*agentv1.Instructions](ctx, s.Temporal(), run.GetID())
			if err != nil {
				t.Fatal(err)
			}
			if got := result.Output.GetText(); got != tt.want {
				t.Errorf("the calls printed %q, want %q", got, tt.want)
			}
		})
	}

	t.Run("success - the toolset Rules allow the first call and refuse the next, and the run replays under three guards", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(worker, harness.WaitLimit)
		defer cancel()
		run, err := s.Temporal().ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: t.Name(), TaskQueue: queue},
			"guarded", &agentv1.Task{Scope: "one two\nthree four five"})
		if err == nil {
			err = run.Get(ctx, nil)
		}
		if cause := context.Cause(ctx); cause != nil {
			t.Fatal(cause)
		}
		if err != nil {
			t.Fatal(err)
		}
		const reason = "guarded has already counted"
		want := []*agentv1.ToolOutput{{Output: "2 words, 2 so far"}, {Output: "count refused: " + reason, Error: true}}
		result, err := operant.GetResult[*agentv1.Instructions](ctx, s.Temporal(), run.GetID())
		if err != nil {
			t.Fatal(err)
		}
		if got := result.Output.GetText(); got != want[0].Output+"\n"+want[1].Output {
			t.Errorf("the calls printed %q", got)
		}

		events, calls, outputs, counted := guardedHistory(t, s, run.GetID())
		if counted != 1 {
			t.Errorf("the run completed %d CountWords activities, want 1", counted)
		}
		if len(calls) != len(want) || len(outputs) != len(want) {
			t.Fatalf("the model made %d count calls and read %d outputs, want %d of each", len(calls), len(outputs), len(want))
		}
		for i, out := range outputs {
			if out.GetToolCallId() != calls[i].GetId() || out.GetOutput() != want[i].GetOutput() || out.GetError() != want[i].GetError() {
				t.Errorf("call %q was answered %v, want %v", calls[i].GetId(), out, want[i])
			}
		}

		verdicts, err := operant.GetVerdicts(ctx, s.Temporal(), run.GetID())
		if err != nil {
			t.Fatal(err)
		}
		if len(verdicts) != len(calls) {
			t.Fatalf("GetVerdicts answered %v, want one verdict per count call", verdicts)
		}
		for i, wantAllowed := range []bool{true, false} {
			v, wantReason := verdicts[i], ""
			if !wantAllowed {
				wantReason = reason
			}
			if v.GetCallId() != calls[i].GetId() || v.GetTool() != "count" || v.GetAllowed() != wantAllowed || v.GetReason() != wantReason {
				t.Errorf("verdict %d is %v, want call %q allowed %t with reason %q", i, v, calls[i].GetId(), wantAllowed, wantReason)
			}
		}

		file := filepath.Join(t.TempDir(), "history.json")
		data, err := temporalproto.CustomJSONMarshalOptions{}.Marshal(&historypb.History{Events: events})
		if err == nil {
			err = os.WriteFile(file, data, 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
		if out, err := exec.CommandContext(ctx, binary, "replay", run.GetID(), file).CombinedOutput(); err != nil {
			t.Fatalf("replaying the run: %v\n%s", err, out)
		}
	})
}

// guardedHistory is the workflow's history, the count calls the model made,
// the tool outputs it read, each in the call it was appended to, and how many
// of the tool's CountWords activities completed.
func guardedHistory(t *testing.T, s *harness.Scenario, workflowID string) (events []*historypb.HistoryEvent, calls []*agentv1.ToolCall, outputs []*agentv1.ToolOutput, counted int) {
	t.Helper()
	decode := func(payloads *commonpb.Payloads, into proto.Message) {
		if err := codec.Converter().FromPayloads(payloads, into); err != nil {
			t.Fatal(err)
		}
	}
	activities := map[int64]string{}
	var read []*agentv1.Message
	iter := s.Temporal().GetWorkflowHistory(t.Context(), workflowID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		e, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, e)
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			activities[e.GetEventId()] = a.GetActivityType().GetName()
			if activities[e.GetEventId()] == agentv1.CallModelActivityName {
				in := &agentv1.CallModelInput{}
				decode(a.GetInput(), in)
				read = append(read, in.GetAppend()...)
			}
		} else if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			switch activities[a.GetScheduledEventId()] {
			case "CountWords":
				counted++
			case agentv1.CallModelActivityName:
				reply := &agentv1.CallModelOutput{}
				decode(a.GetResult(), reply)
				for _, call := range reply.GetReply().GetToolCalls() {
					if call.GetName() == "count" {
						calls = append(calls, call)
					}
				}
			}
		}
	}
	return events, calls, toolOutputs(&agentv1.Context{Messages: read}), counted
}
