//go:build integration

package e2e

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
)

const subsWorkerPrefill = "pre-filled from "

var (
	gatesMu  sync.Mutex
	gateRuns = map[string]int{}
)

func gatesRun(id string) int {
	gatesMu.Lock()
	defer gatesMu.Unlock()
	return gateRuns[id]
}

func subsWorker() operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	return operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: "worker",
		Agent: agent.Def{
			Provider: "scripted",
			Model:    "claude-test",
			Sandbox:  "container",
			Tools:    []agent.Toolset{agent.Command, operant.Escalate},
			Prompt:   agent.Prompt{Fixed: "Do the item.", Charter: "{{.Scope}} {{.FinishConditions}}"},
		},
	}
}

// subsLead offers worker, pre-filling its scope from its own and leaving the
// Agent its finish conditions. Its gate counts the finishes that reach it.
func subsLead() operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	return operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: "lead",
		Agent: agent.Def{
			Provider: "scripted",
			Model:    "claude-test",
			Sandbox:  "container",
			Tools: []agent.Toolset{
				agent.Command,
				operant.Messaging,
				operant.Offered(operant.Offer(subsWorker(),
					func(lead proto.Message, _ *agentv1.Task) *agentv1.Task {
						return &agentv1.Task{Scope: subsWorkerPrefill + lead.(*agentv1.Task).GetScope()}
					},
					"finish_conditions")),
			},
			Prompt: agent.Prompt{Fixed: "Start the workers and answer them.", Charter: "{{.Scope}}"},
		},
		Conclude: []operant.Stage[*agentv1.Task, *agentv1.Instructions]{{Gates: []operant.Gate[*agentv1.Task, *agentv1.Instructions]{
			operant.Check("count", func(ctx workflow.Context, _ *operant.Round[*agentv1.Task, *agentv1.Instructions]) error {
				if !workflow.IsReplaying(ctx) {
					gatesMu.Lock()
					defer gatesMu.Unlock()
					gateRuns[workflow.GetInfo(ctx).WorkflowExecution.ID]++
				}
				return nil
			}),
		}}},
	}
}

func TestSubs(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	lead, first, second := t.Name(), t.Name()+"/worker-1", t.Name()+"/worker-2"
	const question, answer = "which of these do you mean?", "the second one"
	early, firstDone, escalating, leadReads, leadIdles, secondDone := harness.NewPause(t), harness.NewPause(t), harness.NewPause(t), harness.NewPause(t), harness.NewPause(t), harness.NewPause(t)

	s.Script(first, harness.Done().At(firstDone))
	secondScript := s.Script(second,
		harness.Call("escalate").With("text", question).At(escalating),
		harness.Idle(),
		harness.Done().At(secondDone),
	)
	run := s.Operant("lead", &agentv1.Task{Scope: lead},
		harness.Call("start_worker").With("finish_conditions", "item one"),
		harness.Call("start_worker").With("finish_conditions", "item two"),
		harness.Done().At(early),
		harness.Idle().At(leadReads),
		harness.Call("answer").With("to", second).With("text", answer),
		harness.Idle().At(leadIdles),
		harness.Done(),
	)

	// The early finish waits instead of running the gate; the first Result wakes the lead.
	early.Reached(t)
	early.Resume()
	status(t, s, lead, "waiting on two subs", func(st *operantv1.Status) bool {
		return st.GetWaiting() && len(st.GetSubs().GetSubs()) == 2
	})
	firstDone.Reached(t)
	firstDone.Resume()
	leadReads.Reached(t)
	if n := gatesRun(lead); n != 0 {
		t.Errorf("the early finish ran the gate %d times, want none", n)
	}
	escalating.Reached(t)
	escalating.Resume()
	leadReads.Resume()
	leadIdles.Reached(t)
	secondDone.Resume()
	leadIdles.Resume()

	result := harness.Asleep[*agentv1.Instructions](run)
	if result.Output.GetText() != "step 1" {
		t.Errorf("the lead's Result is %q, want step 1", result.Output.GetText())
	}
	if n := gatesRun(lead); n != 1 {
		t.Errorf("the gate ran %d times, want once: the early finish ran none", n)
	}

	var told bool
	for _, m := range secondScript.Context().GetMessages() {
		told = told || strings.Contains(m.GetContent(), "Answer from your delegator:\n"+answer)
	}
	if !told {
		t.Errorf("worker 2's context does not hold the answer %q", answer)
	}
	var texts []string
	for _, m := range run.Context().GetMessages() {
		texts = append(texts, m.GetContent())
		for _, out := range m.GetToolOutputs() {
			texts = append(texts, out.GetOutput())
		}
	}
	joined := strings.Join(texts, "\n")
	for _, want := range []string{"Result from " + first + ":", "Result from " + second + ":", "waiting on 2 sub-Operants"} {
		if !strings.Contains(joined, want) {
			t.Errorf("the lead's context lacks %q", want)
		}
	}

	st, err := operant.GetStatus(t.Context(), s.Temporal(), lead)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{first, second} {
		sub := st.GetSubs().GetSubs()[id]
		if sub == nil || !sub.GetConcluded() || !sub.GetOffered() {
			t.Fatalf("Subs holds %v for %s, want it offered and concluded", sub, id)
		}
		var charter agentv1.Task
		if err := sub.GetCharter().UnmarshalTo(&charter); err != nil {
			t.Fatal(err)
		}
		want := &agentv1.Task{Scope: subsWorkerPrefill + lead, FinishConditions: []string{"item one", "item two"}[i]}
		if !proto.Equal(&charter, want) {
			t.Errorf("%s was started on %v, want %v", id, &charter, want)
		}
	}
	if err := s.Temporal().CancelWorkflow(t.Context(), lead, ""); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{lead, first, second} {
		closed(t, s.Temporal(), id)
	}
}

func TestSubsCancel(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	lead, first, second := t.Name(), t.Name()+"/worker-1", t.Name()+"/worker-2"
	firstHeld, secondHeld := harness.NewPause(t), harness.NewPause(t)

	s.Script(first, harness.Done().At(firstHeld))
	s.Script(second, harness.Done().At(secondHeld))
	run := s.Operant("lead", &agentv1.Task{Scope: lead},
		harness.Call("start_worker").With("finish_conditions", "item one"),
		harness.Call("start_worker").With("finish_conditions", "item two"),
		harness.Done(),
	)

	firstHeld.Reached(t)
	secondHeld.Reached(t)
	status(t, s, lead, "waiting on two subs", func(st *operantv1.Status) bool {
		return st.GetWaiting() && len(st.GetSubs().GetSubs()) == 2
	})
	sandboxes := map[string]string{lead: run.SandboxID(), first: leased(t, s.Temporal(), first), second: leased(t, s.Temporal(), second)}
	for id, sandbox := range sandboxes {
		if held := leasesServed(t, s, sandbox); len(held) != 1 || !strings.HasSuffix(held[0], " "+id) {
			t.Errorf("before the cancel, %s's sandbox holds leases %q, want its own alone", id, held)
		}
	}

	if err := s.Temporal().CancelWorkflow(t.Context(), lead, ""); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{lead, first, second} {
		closed(t, s.Temporal(), id)
		s.Await(sandboxes[id], "release "+strings.TrimPrefix(id, lead+"/"))
	}
}

func status(t *testing.T, s *harness.Scenario, id, what string, held func(*operantv1.Status) bool) {
	t.Helper()
	for deadline := time.Now().Add(harness.WaitLimit); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		if st, err := operant.GetStatus(t.Context(), s.Temporal(), id); err == nil && held(st) {
			return
		}
	}
	t.Fatalf("%s: never %s", id, what)
}

func closed(t *testing.T, c client.Client, id string) {
	t.Helper()
	var got enumspb.WorkflowExecutionStatus
	for deadline := time.Now().Add(harness.WaitLimit); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		run, err := c.DescribeWorkflow(t.Context(), id, "")
		if err != nil {
			t.Fatal(err)
		}
		if got = run.RawResponse.GetWorkflowExecutionInfo().GetStatus(); got != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			break
		}
	}
	if got != enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED {
		t.Errorf("%s closed as %s, want cancelled", id, got)
	}
}

// leasesServed is leases once the sandbox's workflow answers the query, which it
// does only after it has set up its handlers.
func leasesServed(t *testing.T, s *harness.Scenario, sandboxID string) []string {
	t.Helper()
	for deadline := time.Now().Add(harness.WaitLimit); time.Now().Before(deadline); time.Sleep(time.Second) {
		if _, err := s.Temporal().QueryWorkflow(t.Context(), "sandbox/"+sandboxID, "", sandboxv1.GetLeasesQueryName); err == nil {
			return leases(t, s, sandboxID)
		}
	}
	t.Fatalf("sandbox %s never answered GetLeases", sandboxID)
	return nil
}

// leased is the sandbox the workflow's first lease grant names.
func leased(t *testing.T, c client.Client, id string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), harness.WaitLimit)
	defer cancel()
	history := c.GetWorkflowHistory(ctx, id, "", true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		e, err := history.Next()
		if err != nil {
			t.Fatal(err)
		}
		if a := e.GetWorkflowExecutionSignaledEventAttributes(); a.GetSignalName() == sandboxv1.SandboxLeaseGrantSignalName {
			var in sandboxv1.SandboxLeaseGrantInput
			if err := converter.GetDefaultDataConverter().FromPayloads(a.GetInput(), &in); err != nil {
				t.Fatal(err)
			}
			return in.GetLease().GetSandboxId()
		}
	}
	t.Fatalf("%s closed without a lease grant", id)
	return ""
}
