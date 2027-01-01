package operant

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	agentmocks "github.com/metacensus/library-agents/mocks/agent/v1"
)

type testReviewer = Reviewer[*agentv1.Task, *agentv1.Instructions]

// reader reads the work with the filesystem's read tools.
func reader() testReviewer {
	return testReviewer{
		Name: "reader",
		Agent: agent.Def{
			Provider: "test", Model: "claude-review",
			Tools:  []agent.Toolset{agent.FilesystemRead},
			Prompt: agent.Prompt{Fixed: "You are a reader."},
		},
		Brief: "Read {{.Output.Text}} for {{.Charter.Scope}}.",
	}
}

// judge is reader, named judge, whose held findings become LeftOut.
func judge() testReviewer {
	r := reader()
	r.Name, r.Judge = "judge", true
	return r
}

// reviewed is the definition with reader as its one gate.
func reviewed() testOperant {
	op := definition()
	op.Conclude = []testStage{{Gates: []testGate{Review(reader())}}}
	return op
}

// declining finishes with text, declining each finding id with its reason, in pairs.
func declining(text string, declines ...string) *agentv1.ToolCall {
	var each []string
	for i := 0; i < len(declines); i += 2 {
		each = append(each, `{"finding_id": "`+declines[i]+`", "reason": "`+declines[i+1]+`"}`)
	}
	return call("f-"+text, "finish", `{"output": {"text": "`+text+`"}, "artifacts": ["/work/notes.md"], "declined": [`+strings.Join(each, ", ")+`]}`)
}

// verdict is a reviewer's finish with findings, each a JSON object.
func verdict(findings ...string) *agentv1.CallModelOutput {
	return reply("", call("r", "finish", `{"findings": [`+strings.Join(findings, ", ")+`]}`))
}

const sayBeta = `{"where": "/work/notes.md", "text": "say beta"}`

// lastInput is the last user message a model call reads.
func lastInput(in *agentv1.CallModelInput) string {
	messages := in.GetContext().GetMessages()
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].GetRole() == "user" {
			return messages[i].GetContent()
		}
	}
	return ""
}

// children records the options of each child workflow a run starts.
type children struct {
	interceptor.WorkerInterceptorBase
	mu      sync.Mutex
	started []workflow.ChildWorkflowOptions
}

func (c *children) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &childrenInbound{interceptor.WorkflowInboundInterceptorBase{Next: next}, c}
}

type childrenInbound struct {
	interceptor.WorkflowInboundInterceptorBase
	c *children
}

func (i *childrenInbound) Init(outbound interceptor.WorkflowOutboundInterceptor) error {
	return i.Next.Init(&childrenOutbound{interceptor.WorkflowOutboundInterceptorBase{Next: outbound}, i.c})
}

type childrenOutbound struct {
	interceptor.WorkflowOutboundInterceptorBase
	c *children
}

func (o *childrenOutbound) ExecuteChildWorkflow(ctx workflow.Context, name string, args ...any) workflow.ChildWorkflowFuture {
	options := workflow.GetChildWorkflowOptions(ctx)
	future := o.Next.ExecuteChildWorkflow(ctx, name, args...)
	return &recordedStart{future, func() {
		o.c.mu.Lock()
		o.c.started = append(o.c.started, options)
		o.c.mu.Unlock()
	}, false}
}

// serveSandbox assigns sb-1 and grants every lease request on it in the mode
// asked, write for none, logging each request and release by who sent it:
// "operant", or a reviewer's "<name>/<conclusion>".
func serveSandbox(t *testing.T, env *testsuite.TestWorkflowEnvironment, signals *signalsSent, requested *[]*sandboxv1.RequestInput) *[]string {
	t.Helper()
	var leases []string
	who := func(id string) string {
		if id == workflowID {
			return "operant"
		}
		return strings.TrimPrefix(id, workflowID+"/review/")
	}
	signals.on(env, orchestratorID, sandboxv1.RequestSignalName, func(arg any) error {
		*requested = append(*requested, arg.(*sandboxv1.RequestInput))
		env.SignalWorkflow(sandboxv1.SandboxAssignSignalName, &sandboxv1.SandboxAssignInput{SandboxId: "sb-1"})
		return nil
	}).Maybe()
	signals.on(env, sandboxWorkflowID("sb-1"), sandboxv1.LeaseRequestSignalName, func(arg any) error {
		in := arg.(*sandboxv1.LeaseRequestInput)
		requester := in.GetRequester().GetWorkflowId()
		leases = append(leases, who(requester)+" request "+in.GetMode().String())
		grant := &sandboxv1.SandboxLeaseGrantInput{Lease: &sandboxv1.Lease{
			SandboxId: "sb-1", TaskQueue: "sandbox-sb-1", Mode: cmp.Or(in.GetMode(), sandboxv1.Mode_MODE_WRITE),
			Expiry: timestamppb.New(env.Now().Add(25 * time.Hour)), RenewBefore: durationpb.New(5 * time.Minute),
		}}
		if requester == workflowID {
			env.SignalWorkflow(sandboxv1.SandboxLeaseGrantSignalName, grant)
			return nil
		}
		if err := env.SignalWorkflowByID(requester, sandboxv1.SandboxLeaseGrantSignalName, grant); err != nil {
			t.Error(err)
		}
		return nil
	}).Maybe()
	signals.on(env, sandboxWorkflowID("sb-1"), sandboxv1.LeaseReleaseSignalName, func(arg any) error {
		leases = append(leases, who(arg.(*sandboxv1.LeaseReleaseInput).GetRequester().GetWorkflowId())+" release")
		return nil
	}).Maybe()
	return &leases
}

func TestOperant_Review(t *testing.T) {
	result := func(text string, leftOut ...string) *operantv1.Result {
		r := finished(text)
		r.LeftOut = leftOut
		return r
	}
	raisedBy := func(reviewer string, lines ...string) string {
		return strings.Join(append([]string{`Review ` + reviewer + ` raised 1 finding. Change the work, or decline a finding in finish's "declined" with your reason; its reviewer reconsiders it.`}, lines...), "\n")
	}
	raised := func(lines ...string) string { return raisedBy("reader", lines...) }
	judged := []testStage{{Gates: []testGate{Review(judge())}}}
	const disputedLine = "disputed: reader: /work/notes.md: say beta (declined: one line; still one line)"
	const notWaiting = "\nNot waiting: the Result is set with this line in LeftOut."
	disputedStanding, err := anypb.New(&operantv1.Standing{
		Finding:  &operantv1.Finding{Id: "reader-1", Where: "/work/notes.md", Text: "say beta"},
		Reviewer: "reader", Declined: true, Reasons: []string{"one line", "still one line"}, Held: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	const tail = "Finish with every finding that stands now. Repeat a finding's id to hold it; leave it out to drop it. A finding with no id is new."
	tests := []struct {
		name   string
		resume *operantv1.Resume
		// conclude, when set, is the definition's stages in place of reader alone.
		conclude []testStage
		// again, when set, is when Alice messages the Operant, wantFirst the Result it holds then.
		again     time.Duration
		wantFirst *operantv1.Result
		agent     []*agentv1.CallModelOutput
		reviewer  []*agentv1.CallModelOutput
		// wantSaid holds what the Agent's i-th model call reads.
		wantSaid map[int][]string
		// wantFeedback is the whole of the Agent's i-th model call's last input.
		wantFeedback map[int]string
		// wantBriefs is the whole of each reviewer's input, attempt by attempt.
		wantBriefs []string
		wantResult *operantv1.Result
		// wantLeases, when set, is every lease request and release on sb-1, in order.
		wantLeases []string
		// wantChildren, when set, is each reviewer's workflow ID.
		wantChildren []string
		// origin, when set, is the delegator the Operant was started by; wantSent is
		// the Messages and OperantResults sent to it, in order, and wantTold each Message's content.
		origin   *operantv1.Origin
		wantSent []string
		wantTold []*operantv1.MessageInput
	}{
		{
			name:         "success - a finding the Agent changes the work for and the reviewer drops is gone, each reviewer a child on a read lease",
			agent:        []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			reviewer:     []*agentv1.CallModelOutput{verdict(sayBeta), verdict()},
			wantFeedback: map[int]string{1: raised("- [reader-1] /work/notes.md: say beta")},
			wantBriefs: []string{
				"Read first for fix #7.",
				"Read done for fix #7.\n\nYour findings from the last attempt, and what the author did about each:\n- [reader-1] /work/notes.md: say beta\n  The author changed the work.\n" + tail,
			},
			wantResult: result("done"),
			wantLeases: []string{
				"operant request MODE_UNSPECIFIED",
				"operant release", "operant request MODE_READ", "reader/1 request MODE_READ", "reader/1 release",
				"operant release", "operant request MODE_WRITE",
				"operant release", "operant request MODE_READ", "reader/2 request MODE_READ", "reader/2 release",
				"operant release",
			},
			wantChildren: []string{"Test-1/review/reader/1", "Test-1/review/reader/2"},
		},
		{
			name:         "success - a finding the Agent changes the work for and the reviewer returns is feedback again, not marked held",
			agent:        []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("second")), reply("", finish("done"))},
			reviewer:     []*agentv1.CallModelOutput{verdict(sayBeta), verdict(`{"id": "reader-1", "where": "/work/notes.md", "text": "say beta"}`), verdict()},
			wantFeedback: map[int]string{2: raised("- [reader-1] /work/notes.md: say beta")},
			wantResult:   result("done"),
		},
		{
			name:     "success - a finding the Agent declines and the reviewer drops is gone, the reviewer reading the reason",
			agent:    []*agentv1.CallModelOutput{reply("", finish("first")), reply("", declining("first", "reader-1", "the brief asks for one line"))},
			reviewer: []*agentv1.CallModelOutput{verdict(sayBeta), verdict()},
			wantBriefs: []string{
				"Read first for fix #7.",
				"Read first for fix #7.\n\nYour findings from the last attempt, and what the author did about each:\n- [reader-1] /work/notes.md: say beta\n  The author declined: the brief asks for one line\n" + tail,
			},
			wantResult: result("first"),
		},
		{
			name: "success - a finding the Agent declines and the reviewer holds is feedback marked held",
			agent: []*agentv1.CallModelOutput{
				reply("", finish("first")), reply("", declining("first", "reader-1", "one line")), reply("", finish("done")),
			},
			reviewer:     []*agentv1.CallModelOutput{verdict(sayBeta), verdict(`{"id": "reader-1", "where": "/work/notes.md", "text": "say beta"}`), verdict()},
			wantFeedback: map[int]string{2: raised("- [reader-1] (held against your reason) /work/notes.md: say beta")},
			wantResult:   result("done"),
		},
		{
			name: "success - a held finding declined again is escalated to the delegator before the Result is signalled, and the Result is set without an answer",
			agent: []*agentv1.CallModelOutput{
				reply("", finish("first")), reply("", declining("first", "reader-1", "one line")), reply("", declining("first", "reader-1", "still one line")),
			},
			reviewer:   []*agentv1.CallModelOutput{verdict(sayBeta), verdict(`{"id": "reader-1", "where": "/work/notes.md", "text": "say beta"}`), verdict()},
			origin:     &operantv1.Origin{Delegator: delegatorID, Depth: 1},
			wantResult: result("first", disputedLine),
			wantSent:   []string{MessageSignalName + " to " + delegatorID, ResultSignalName + " to " + delegatorID},
			wantTold:   []*operantv1.MessageInput{{From: workflowID, Kind: operantv1.Kind_KIND_ESCALATION, Text: disputedLine + notWaiting, Payload: disputedStanding}},
		},
		{
			name:       "success - a judge's held finding under a delegator sends no escalation, only the Result",
			conclude:   judged,
			agent:      []*agentv1.CallModelOutput{reply("", finish("first")), reply("", declining("first", "judge-1", "one line"))},
			reviewer:   []*agentv1.CallModelOutput{verdict(sayBeta), verdict(`{"id": "judge-1", "where": "/work/notes.md", "text": "say beta"}`)},
			origin:     &operantv1.Origin{Delegator: delegatorID, Depth: 1},
			wantResult: result("first", "judge: /work/notes.md: say beta (declined: one line)"),
			wantSent:   []string{ResultSignalName + " to " + delegatorID},
		},
		{
			name: "success - a held finding declined again is one disputed line in LeftOut carrying both reasons, the gate passing and the Result set",
			agent: []*agentv1.CallModelOutput{
				reply("", finish("first")), reply("", declining("first", "reader-1", "one line")), reply("", declining("first", "reader-1", "still one line")),
			},
			reviewer: []*agentv1.CallModelOutput{verdict(sayBeta), verdict(`{"id": "reader-1", "where": "/work/notes.md", "text": "say beta"}`), verdict()},
			wantBriefs: []string{
				"Read first for fix #7.",
				"Read first for fix #7.\n\nYour findings from the last attempt, and what the author did about each:\n- [reader-1] /work/notes.md: say beta\n  The author declined: one line\n" + tail,
				"Read first for fix #7.\n\nSettled, not to be raised again:\n- [reader-1] /work/notes.md: say beta\n" + tail,
			},
			wantResult: result("first", "disputed: reader: /work/notes.md: say beta (declined: one line; still one line)"),
		},
		{
			name:         "success - a judge's finding the Agent declines and the judge holds is in LeftOut with its reason, the Result set after that attempt",
			conclude:     judged,
			agent:        []*agentv1.CallModelOutput{reply("", finish("first")), reply("", declining("first", "judge-1", "one line"))},
			reviewer:     []*agentv1.CallModelOutput{verdict(sayBeta), verdict(`{"id": "judge-1", "where": "/work/notes.md", "text": "say beta"}`)},
			wantFeedback: map[int]string{1: raisedBy("judge", "- [judge-1] /work/notes.md: say beta")},
			wantResult:   result("first", "judge: /work/notes.md: say beta (declined: one line)"),
		},
		{
			name:     "success - a judge's held finding is no feedback, and is settled in the judge's next input",
			conclude: judged,
			agent: []*agentv1.CallModelOutput{
				reply("", finish("first")), reply("", declining("first", "judge-1", "one line")), reply("", finish("done")),
			},
			reviewer: []*agentv1.CallModelOutput{
				verdict(sayBeta), verdict(`{"id": "judge-1", "where": "/work/notes.md", "text": "say beta"}`, `{"text": "add a title"}`), verdict(),
			},
			wantFeedback: map[int]string{2: raisedBy("judge", "- [judge-2] add a title")},
			wantBriefs: []string{
				"Read first for fix #7.",
				"Read first for fix #7.\n\nYour findings from the last attempt, and what the author did about each:\n- [judge-1] /work/notes.md: say beta\n  The author declined: one line\n" + tail,
				"Read done for fix #7.\n\nYour findings from the last attempt, and what the author did about each:\n- [judge-2] add a title\n  The author changed the work.\nSettled, not to be raised again:\n- [judge-1] /work/notes.md: say beta\n" + tail,
			},
			wantResult: result("done", "judge: /work/notes.md: say beta (declined: one line)"),
		},
		{
			name:     "success - a judge's finding the Agent neither declines nor fixes returns as feedback, not marked held",
			conclude: judged,
			agent:    []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("second")), reply("", finish("done"))},
			reviewer: []*agentv1.CallModelOutput{
				verdict(sayBeta), verdict(`{"id": "judge-1", "where": "/work/notes.md", "text": "say beta"}`), verdict(),
			},
			wantFeedback: map[int]string{2: raisedBy("judge", "- [judge-1] /work/notes.md: say beta")},
			wantResult:   result("done"),
		},
		{
			name:     "success - LeftOut holds the lines of the conclusion that set the Result in the order they arose, and the next conclusion's none",
			conclude: []testStage{{Gates: []testGate{Review(reader())}}, {Gates: []testGate{Review(judge())}}},
			again:    time.Hour,
			agent: []*agentv1.CallModelOutput{
				reply("", finish("first")),
				reply("", declining("first", "reader-1", "one line")),
				reply("", declining("first", "reader-1", "still one line")),
				reply("", declining("first", "judge-1", "no title")),
				reply("", finish("again")),
			},
			// reader on each attempt, and judge from the third, once reader's stage passes.
			reviewer: []*agentv1.CallModelOutput{
				verdict(sayBeta), verdict(`{"id": "reader-1", "where": "/work/notes.md", "text": "say beta"}`),
				verdict(), verdict(`{"text": "add a title"}`),
				verdict(), verdict(`{"id": "judge-1", "text": "add a title"}`),
				verdict(), verdict(),
			},
			wantFirst: result("first",
				"disputed: reader: /work/notes.md: say beta (declined: one line; still one line)",
				"judge: add a title (declined: no title)",
			),
			wantResult: result("again"),
		},
		{
			name: "success - a finish declining an unknown finding, or with no reason, is refused listing the standing ids",
			agent: []*agentv1.CallModelOutput{
				reply("", finish("first")),
				reply("", declining("first", "reader-9", "no")),
				reply("", declining("first", "reader-1", "")),
				reply("", finish("done")),
			},
			reviewer: []*agentv1.CallModelOutput{verdict(sayBeta), verdict()},
			wantSaid: map[int][]string{
				2: {`finish: declined: "reader-9" names no standing finding; standing: reader-1`},
				3: {"finish: declined: reader-1 has no reason; standing: reader-1"},
			},
			wantResult: result("done"),
		},
		{
			name:         "success - a reviewer that quits returns one finding, could not review",
			agent:        []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			reviewer:     []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "the sandbox is empty"}`)), verdict()},
			wantFeedback: map[int]string{1: raised("- [reader-1] could not review: the sandbox is empty")},
			wantResult:   result("done"),
		},
		{
			name: "success - a resumed run declines the findings its Resume carries, and numbers new ones on",
			resume: func() *operantv1.Resume {
				r := &operantv1.Resume{
					Agent: &agentv1.State{Provider: "test", Model: "claude-test", Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
					Lease: &sandboxv1.Lease{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1", Expiry: timestamppb.New(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)), RenewBefore: durationpb.New(5 * time.Minute)},
					Phase: operantv1.Phase_PHASE_WORKING, ReadWrite: true, Entries: []*operantv1.Entry{feedbackEntry(raised("- [reader-1] say beta"))},
					Concluding: &operantv1.Concluding{
						Attempt: 1, Conclusions: 1, Next: map[string]uint32{"reader": 2},
						Standing: []*operantv1.Standing{{Finding: &operantv1.Finding{Id: "reader-1", Text: "say beta"}, Reviewer: "reader"}},
					},
				}
				return r
			}(),
			agent:        []*agentv1.CallModelOutput{reply("", declining("first", "reader-1", "one line")), reply("", finish("done"))},
			reviewer:     []*agentv1.CallModelOutput{verdict(`{"text": "add a title"}`), verdict()},
			wantFeedback: map[int]string{1: raised("- [reader-2] add a title")},
			wantBriefs: []string{
				"Read first for fix #7.\n\nYour findings from the last attempt, and what the author did about each:\n- [reader-1] say beta\n  The author declined: one line\n" + tail,
			},
			wantChildren: []string{"Test-1/review/reader/2", "Test-1/review/reader/3"},
			wantResult:   result("done"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
			signals, started := &signalsSent{}, &children{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals, started}})
			agents := agentmocks.NewMockAgentsActivities(t)
			registerModel(env, agents)
			op := reviewed()
			if tt.conclude != nil {
				op.Conclude = tt.conclude
			}
			Register(env, unconfigured, op)

			var heard, briefs []*agentv1.CallModelInput
			agents.EXPECT().CallModel(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
				in = proto.Clone(in).(*agentv1.CallModelInput)
				if strings.Contains(activity.GetInfo(ctx).WorkflowExecution.ID, "/review/") {
					briefs = append(briefs, in)
					if len(briefs) > len(tt.reviewer) {
						return nil, temporal.NewNonRetryableApplicationError("the reviewer's script has no more turns", "Unscripted", nil)
					}
					return tt.reviewer[len(briefs)-1], nil
				}
				heard = append(heard, in)
				if len(heard) > len(tt.agent) {
					return nil, temporal.NewNonRetryableApplicationError("the Agent's script has no more turns", "Unscripted", nil)
				}
				return tt.agent[len(heard)-1], nil
			})
			var requested []*sandboxv1.RequestInput
			leases := serveSandbox(t, env, signals, &requested)
			for _, name := range []string{MessageSignalName, ResultSignalName} {
				signals.on(env, delegatorID, name, func(any) error { return nil }).Maybe()
			}
			var first *operantv1.Result
			if tt.again > 0 {
				env.RegisterDelayedCallback(func() {
					value, err := env.QueryWorkflow(GetResultQueryName)
					if err == nil {
						err = value.Get(&first)
					}
					if err != nil {
						t.Error(err)
					}
					env.SignalWorkflow(MessageSignalName, &operantv1.MessageInput{From: "alice", Text: "again"})
				}, tt.again)
			}

			args := []any{charter(charterJSON)}
			if tt.resume != nil {
				resume, err := converter.GetDefaultDataConverter().ToPayload(tt.resume)
				if err != nil {
					t.Fatal(err)
				}
				args = append(args, converter.NewRawValue(resume))
			} else if tt.origin != nil {
				args = append(args, nil)
			}
			if tt.origin != nil {
				args = append(args, tt.origin)
			}
			env.ExecuteWorkflow("Test", args...)
			signals.Wait()

			var can *workflow.ContinueAsNewError
			if err := env.GetWorkflowError(); !errors.As(err, &can) {
				t.Fatalf("want continue-as-new after a day asleep, got %v", err)
			}
			for _, req := range requested {
				if req.GetKind() != sandboxv1.Kind_KIND_READ_WRITE || !slices.Equal(req.GetToolsets(), []string{"command", "filesystem"}) {
					t.Errorf("requested %v, want a ReadWriteSandbox serving the Agent's and the reviewer's toolsets", req)
				}
			}
			for i, want := range tt.wantSaid {
				for _, w := range want {
					if i >= len(heard) || !strings.Contains(said(heard[i].GetContext()), w) {
						t.Errorf("the Agent's model call %d does not read %q", i, w)
					}
				}
			}
			for i, want := range tt.wantFeedback {
				if i >= len(heard) || lastInput(heard[i]) != want {
					t.Errorf("the Agent's model call %d reads last\n%s\nwant\n%s", i, lastInput(heard[min(i, len(heard)-1)]), want)
				}
			}
			for i, want := range tt.wantBriefs {
				if i >= len(briefs) {
					t.Errorf("reviewer %d never called the model", i+1)
					continue
				}
				if got := lastInput(briefs[i]); got != want {
					t.Errorf("reviewer %d reads\n%s\nwant\n%s", i+1, got, want)
				}
				if msgs := briefs[i].GetContext().GetMessages(); len(msgs) != 2 || msgs[0].GetContent() != "You are a reader." || briefs[i].GetModel() != "claude-review" {
					t.Errorf("reviewer %d starts from %v on %s, want its fixed prompt and its brief on claude-review", i+1, msgs, briefs[i].GetModel())
				}
			}
			if tt.wantLeases != nil && !slices.Equal(*leases, tt.wantLeases) {
				t.Errorf("sb-1 read\n%q\nwant\n%q", *leases, tt.wantLeases)
			}
			if tt.wantChildren != nil {
				var ids []string
				for _, o := range started.started {
					ids = append(ids, o.WorkflowID)
					if o.ParentClosePolicy != enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL {
						t.Errorf("child %s's parent-close policy is %v, want request-cancel", o.WorkflowID, o.ParentClosePolicy)
					}
				}
				if !slices.Equal(ids, tt.wantChildren) {
					t.Errorf("started children %q, want %q", ids, tt.wantChildren)
				}
			}
			var toDelegator []string
			for _, l := range signals.log {
				if strings.HasSuffix(l, " to "+delegatorID) {
					toDelegator = append(toDelegator, l)
				}
			}
			if !slices.Equal(toDelegator, tt.wantSent) {
				t.Errorf("sent to the delegator %q, want %q", toDelegator, tt.wantSent)
			}
			if !slices.EqualFunc(signals.told[delegatorID], tt.wantTold, sameMessage) {
				t.Errorf("told the delegator %v, want %v", signals.told[delegatorID], tt.wantTold)
			}
			if tt.wantFirst != nil && !proto.Equal(first, tt.wantFirst) {
				t.Errorf("result before the message %v, want %v", first, tt.wantFirst)
			}
			value, err := env.QueryWorkflow(GetResultQueryName)
			if err != nil {
				t.Fatal(err)
			}
			var got *operantv1.Result
			if err := value.Get(&got); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got, tt.wantResult) {
				t.Errorf("result %v, want %v", got, tt.wantResult)
			}
			// An escalation sent while Concluding is never the Operant's open one.
			status, err := env.QueryWorkflow(GetStatusQueryName)
			if err != nil {
				t.Fatal(err)
			}
			var st *operantv1.Status
			if err := status.Get(&st); err != nil {
				t.Fatal(err)
			}
			if st.GetEscalation() != nil {
				t.Errorf("Status.escalation is %v, want none", st.GetEscalation())
			}
		})
	}
}

// TestRun_EscalateDisputes sends each disagreement LeftOut holds, in its order, each line once.
func TestRun_EscalateDisputes(t *testing.T) {
	standing := func(where string) *operantv1.Standing {
		return &operantv1.Standing{Finding: &operantv1.Finding{Id: "reader-1", Where: where, Text: "say beta"}, Reviewer: "reader", Held: 1, Reasons: []string{"one line"}}
	}
	notes, readme := standing("/work/notes.md"), standing("/work/README.md")
	told := func(d ...*operantv1.Standing) []*operantv1.MessageInput {
		var out []*operantv1.MessageInput
		for _, s := range d {
			payload := wrapped(s)
			out = append(out, &operantv1.MessageInput{From: workflowID, Text: disputed(s) + "\nNot waiting: the Result is set with this line in LeftOut.", Kind: operantv1.Kind_KIND_ESCALATION, Payload: payload})
		}
		return out
	}
	tests := []struct {
		name    string
		settled []*operantv1.Standing
		leftOut []string
		told    []*operantv1.MessageInput
	}{
		{
			name:    "success - each in LeftOut's order",
			settled: []*operantv1.Standing{notes, readme},
			leftOut: []string{disputed(readme), disputed(notes)},
			told:    told(readme, notes),
		},
		{
			name:    "success - two identical settled findings are sent once",
			settled: []*operantv1.Standing{notes, proto.CloneOf(notes)},
			leftOut: []string{disputed(notes), disputed(notes)},
			told:    told(notes),
		},
		{
			name:    "success - a line no disagreement left is not sent",
			settled: []*operantv1.Standing{notes},
			leftOut: []string{"judge: known gap"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
			signals := &signalsSent{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
			env.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
				r := definition().newRun(ctx, &operantv1.Origin{Delegator: delegatorID, Depth: 1})
				r.subsV1, r.phase, r.settled, r.leftOut = true, operantv1.Phase_PHASE_CONCLUDING, tt.settled, tt.leftOut
				return r.escalateDisputes(ctx)
			}, workflow.RegisterOptions{Name: "Disputes"})
			signals.on(env, delegatorID, MessageSignalName, func(any) error { return nil }).Maybe()
			env.ExecuteWorkflow("Disputes")
			signals.Wait()
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if !slices.EqualFunc(signals.told[delegatorID], tt.told, sameMessage) {
				t.Errorf("sent %v, want %v", signals.told[delegatorID], tt.told)
			}
		})
	}
}

func TestReviewer_Workflow(t *testing.T) {
	thinking := make([]*agentv1.CallModelOutput, reviewTurns)
	for i := range thinking {
		thinking[i] = reply("thinking")
	}
	held := []*operantv1.Standing{{Finding: &operantv1.Finding{Id: "reader-1", Text: "say beta"}, Reviewer: "reader"}}
	tests := []struct {
		name     string
		standing []*operantv1.Standing
		replies  []*agentv1.CallModelOutput
		// thinksFor delays every model call, and cancelAfter cancels the workflow.
		thinksFor   time.Duration
		cancelAfter time.Duration
		wantSaid    map[int][]string
		want        *operantv1.Review
		wantCancel  bool
	}{
		{
			name:    "success - finishes with its findings, on a read lease it releases on completion",
			replies: []*agentv1.CallModelOutput{verdict(sayBeta)},
			want:    &operantv1.Review{Findings: []*operantv1.Finding{{Where: "/work/notes.md", Text: "say beta"}}},
		},
		{
			name:    "success - a quit is one finding, could not review",
			replies: []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "no access"}`))},
			want:    couldNotReview("no access"),
		},
		{
			name:     "success - 50 turns with no verdict is one finding, could not review, each reply without calls reminded to stop",
			replies:  thinking,
			wantSaid: map[int][]string{1: {reminder}},
			want:     couldNotReview("no verdict in 50 turns"),
		},
		{
			name:     "success - a finding naming no standing id is refused, listing the standing ids",
			standing: held,
			replies: []*agentv1.CallModelOutput{
				verdict(`{"id": "reader-7", "text": "say beta"}`),
				verdict(`{"id": "reader-1", "text": "say beta"}`),
			},
			wantSaid: map[int][]string{1: {`finish: "reader-7" is no standing finding, or is held twice; standing: reader-1`}},
			want:     &operantv1.Review{Findings: []*operantv1.Finding{{Id: "reader-1", Text: "say beta"}}},
		},
		{
			name:        "error - cancelled mid-turn, it releases its lease",
			replies:     []*agentv1.CallModelOutput{verdict()},
			thinksFor:   time.Hour,
			cancelAfter: time.Minute,
			wantCancel:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID + "/review/reader/1"})
			signals := &signalsSent{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
			agents := agentmocks.NewMockAgentsActivities(t)
			registerModel(env, agents)
			Register(env, unconfigured, reviewed())
			var heard []*agentv1.CallModelInput
			for _, r := range tt.replies {
				env.OnActivity(agentv1.CallModelActivityName, mock.Anything, mock.Anything).
					Return(func(_ context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
						heard = append(heard, proto.Clone(in).(*agentv1.CallModelInput))
						return r, nil
					}).After(tt.thinksFor).Once()
			}
			var requested []*sandboxv1.RequestInput
			leases := serveSandbox(t, env, signals, &requested)
			if tt.cancelAfter > 0 {
				env.RegisterDelayedCallback(env.CancelWorkflow, tt.cancelAfter)
			}

			env.ExecuteWorkflow(reviewWorkflow("Test", "reader"), &operantv1.ReviewInput{
				OperantId: workflowID, Reviewer: "reader", Conclusion: 1, SandboxId: "sb-1", Brief: "Read it.", Standing: tt.standing,
			})
			signals.Wait()
			err := env.GetWorkflowError()

			if want := []string{"reader/1 request MODE_READ", "reader/1 release"}; !slices.Equal(*leases, want) {
				t.Errorf("sb-1 read %q, want %q", *leases, want)
			}
			for i, want := range tt.wantSaid {
				for _, w := range want {
					// Each call reads, as it is sent, only what the turn added.
					if i >= len(heard) || !strings.Contains(said(&agentv1.Context{Messages: heard[i].GetAppend()}), w) {
						t.Errorf("model call %d does not read %q", i, w)
					}
				}
			}
			if tt.wantCancel {
				if !temporal.IsCanceledError(err) {
					t.Fatalf("want cancelled, got %v", err)
				}
				return
			}
			var got *operantv1.Review
			if err != nil || env.GetWorkflowResult(&got) != nil || !proto.Equal(got, tt.want) {
				t.Fatalf("want %v, got %v and %v", tt.want, got, err)
			}
		})
	}
}

// A definition without a Review offers finish as it did before declines.
func TestStopTools(t *testing.T) {
	const before = `{"properties":{"artifacts":{"description":"Absolute sandbox paths. Omitted, the artifacts already delivered stand; [] names none.","items":{"type":"string"},"type":"array"},"output":{"additionalProperties":false,"properties":{"text":{"type":"string"}},"type":"object"}},"required":["output"],"type":"object"}`
	tests := []struct {
		name         string
		reviews      bool
		wantDeclined bool
	}{
		{name: "success - without a Review, finish's schema is byte for byte as before"},
		{name: "success - with a Review, finish offers declined", reviews: true, wantDeclined: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			finish := stopTools[*agentv1.Instructions](tt.reviews)[0].GetInputSchema()
			if !tt.reviews && finish != before {
				t.Errorf("finish's schema is\n%s\nwant\n%s", finish, before)
			}
			if got := strings.Contains(finish, `"declined"`); got != tt.wantDeclined {
				t.Errorf("finish offers declined %t, want %t", got, tt.wantDeclined)
			}
		})
	}
}

// A reviewer's calls count against the budget that funds its Operant, and one
// the provider refuses at its spend limit waits on a grant, as any Operant does.
func TestOperant_ReviewBudget(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		// reviewer is the reviewer's script, an error for a call refused at the limit.
		reviewer []any
		// grantAt sends a grant of granted tokens at that time.
		grantAt time.Duration
		// wantAt is Status.spend at an hour, wantSpend at the end.
		wantAt, wantSpend *operantv1.Spend
		wantCalledAt      []time.Duration
		// version, where set, is the budget-v1 version the run reads, and wantFailed that the run fails.
		version    workflow.Version
		wantFailed bool
		// delegated starts the run as a sub, and wantAsked is the BudgetRequests it first sends its delegator.
		delegated bool
		wantAsked []*operantv1.BudgetRequest
	}{
		{
			name:         "success - the reviewer's calls are counted with the Agent's",
			reviewer:     []any{spending(verdict(sayBeta), spentAgain), spending(verdict(), overspent)},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: 1000000}, Spent: 2*8014 + 7312 + 8014},
			wantCalledAt: []time.Duration{0, 0, 0, 0},
		},
		{
			name:         "success - a reviewer refused at the provider's limit waits on a grant, then reviews again",
			reviewer:     []any{atLimit(), spending(verdict(), spentAgain)},
			grantAt:      2 * time.Hour,
			wantAt:       &operantv1.Spend{Budget: &operantv1.Budget{Tokens: 1000000}, Spent: 8014, Requested: true},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: 1000000 + granted}, Spent: 8014 + 7312},
			wantCalledAt: []time.Duration{0, 0, 2 * time.Hour},
		},
		{
			name:         "success - a sub waiting on a grant for its reviewer asks its delegator",
			reviewer:     []any{atLimit(), spending(verdict(), spentAgain)},
			delegated:    true,
			grantAt:      2 * time.Hour,
			wantAt:       &operantv1.Spend{Budget: &operantv1.Budget{Tokens: 1000000}, Spent: 8014, Requested: true},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: 1000000 + granted}, Spent: 8014 + 7312},
			wantCalledAt: []time.Duration{0, 0, 2 * time.Hour},
			wantAsked:    []*operantv1.BudgetRequest{{From: workflowID, Spent: 8014, Budget: &operantv1.Budget{Tokens: 1000000}}},
		},
		{
			name:         "error - a run at budget-v1's third version fails on its reviewer's refusal, its spend unchanged",
			version:      limitsVersion,
			reviewer:     []any{atLimit()},
			wantFailed:   true,
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: 1000000}, Spent: 8014},
			wantCalledAt: []time.Duration{0, 0},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartTime(start)
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
			signals := &signalsSent{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
			agents := agentmocks.NewMockAgentsActivities(t)
			registerModel(env, agents)
			Register(env, unconfigured, reviewed())
			if tt.version != 0 {
				env.OnGetVersion(budgetChange, workflow.DefaultVersion, carriedVersion).Return(tt.version)
			}
			var asked []*operantv1.BudgetRequest
			if tt.delegated {
				signals.on(env, delegatorID, BudgetRequestSignalName, func(arg any) error {
					asked = append(asked, arg.(*operantv1.BudgetRequest))
					return nil
				}).Maybe()
				for _, name := range []string{MessageSignalName, ResultSignalName} {
					signals.on(env, delegatorID, name, func(any) error { return nil }).Maybe()
				}
			}

			var calledAt []time.Duration
			reviews := 0
			agents.EXPECT().CallModel(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
				calledAt = append(calledAt, env.Now().Sub(start))
				if !strings.Contains(activity.GetInfo(ctx).WorkflowExecution.ID, "/review/") {
					// Work and its first finish, then the finish after the reviewer's finding.
					if len(calledAt) == 1 {
						return spending(reply("", finish("first")), overspent), nil
					}
					return spending(reply("", finish("done")), overspent), nil
				}
				reviews++
				switch got := tt.reviewer[reviews-1].(type) {
				case error:
					return nil, got
				default:
					return got.(*agentv1.CallModelOutput), nil
				}
			}).Maybe()
			serveSandbox(t, env, signals, new([]*sandboxv1.RequestInput))
			if tt.grantAt > 0 {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted})
				}, tt.grantAt)
			}
			var at *operantv1.Status
			env.RegisterDelayedCallback(func() { at = queryStatus(t, env) }, time.Hour)

			origin := &operantv1.Origin{Budget: &operantv1.Budget{Tokens: 1000000}}
			if tt.delegated {
				origin = &operantv1.Origin{Delegator: delegatorID, Depth: 1, Budget: origin.GetBudget()}
			}
			env.ExecuteWorkflow("Test", charter(charterJSON), nil, origin)
			signals.Wait()

			var can *workflow.ContinueAsNewError
			if err := env.GetWorkflowError(); tt.wantFailed {
				if err == nil || errors.As(err, &can) {
					t.Fatalf("want the run to fail, got %v", err)
				}
			} else if !errors.As(err, &can) {
				t.Fatalf("want continue-as-new after a day asleep, got %v", err)
			}
			// A grant that leaves the run waiting asks again, so later requests repeat the first.
			if len(asked) < len(tt.wantAsked) {
				t.Fatalf("asked %v, want %v first", asked, tt.wantAsked)
			}
			for i := range tt.wantAsked {
				if !proto.Equal(asked[i], tt.wantAsked[i]) {
					t.Errorf("request %d is %v, want %v", i, asked[i], tt.wantAsked[i])
				}
			}
			if st := queryStatus(t, env); !proto.Equal(st.GetSpend(), tt.wantSpend) {
				t.Errorf("Status.spend is %v, want %v", st.GetSpend(), tt.wantSpend)
			}
			if tt.wantAt != nil && !proto.Equal(at.GetSpend(), tt.wantAt) {
				t.Errorf("Status.spend at an hour is %v, want %v", at.GetSpend(), tt.wantAt)
			}
			if !slices.Equal(calledAt, tt.wantCalledAt) {
				t.Errorf("called the model at %v, want %v", calledAt, tt.wantCalledAt)
			}
		})
	}
}
