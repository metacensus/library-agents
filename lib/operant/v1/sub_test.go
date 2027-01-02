package operant

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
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
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/data"
	agentmocks "github.com/metacensus/library-agents/mocks/agent/v1"
	opmocks "github.com/metacensus/library-agents/mocks/operant/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

const (
	fanID       = "Fan-1"
	delegatorID = "Lead-1"
)

type testSub = Sub[*agentv1.Instructions]

// startWorker starts the fake Worker under key.
func startWorker(ctx workflow.Context, key string) (testSub, error) {
	return Start[*agentv1.Task, *agentv1.Instructions](ctx, "Worker", &agentv1.Task{Scope: key}, StartOptions{Key: key})
}

// registerWorker registers Worker, which fakeWorker runs.
func registerWorker(env *testsuite.TestWorkflowEnvironment) {
	op := definition()
	op.Name = "Worker"
	Register(env, unconfigured, op)
}

// fakeWorker runs, in Worker's place, a sub that signals its root a Result
// where its ID ends -done, an end where it ends -broke or its Charter's
// scope is broke, and otherwise nothing. A scope of asks has it escalate to
// its root first, and one of disputes escalate a disagreement and then signal
// its Result. It follows every registration.
func fakeWorker(env *testsuite.TestWorkflowEnvironment) {
	// A sub that has ended takes the cancel as the server would.
	env.OnRequestCancelExternalWorkflow(mock.Anything, mock.Anything, "").Return(nil).Maybe()
	env.OnWorkflow("Worker", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(
		func(ctx workflow.Context, raw converter.RawValue, _ *operantv1.Resume, origin *operantv1.Origin) (*operantv1.Result, error) {
			id := workflow.GetInfo(ctx).WorkflowExecution.ID
			charter := &agentv1.Task{}
			if err := converter.GetDefaultDataConverter().FromPayload(raw.Payload(), &charter); err != nil {
				return nil, err
			}
			switch {
			case strings.HasSuffix(id, "-reported-terminated"):
				// A report already sent is settled before the termination.
				env.SignalWorkflow(ResultSignalName, &operantv1.OperantResult{From: id, Start: origin.GetStart(), Failed: "cancelled", Spent: 1009})
				return nil, &temporal.TerminatedError{}
			case strings.HasSuffix(id, "-terminated"):
				// An operator's terminate ends a sub with no OperantResult.
				return nil, &temporal.TerminatedError{}
			case strings.HasSuffix(id, "-done"):
				env.SignalWorkflow(ResultSignalName, &operantv1.OperantResult{From: id, Result: &operantv1.Result{Quit: "worked"}})
			case strings.HasSuffix(id, "-broke"), charter.GetScope() == "broke":
				env.SignalWorkflow(ResultSignalName, &operantv1.OperantResult{From: id, Failed: "lease denied"})
			}
			if charter.GetScope() == "restarts" {
				// A start's Result, after an earlier start's late failed that names its own.
				env.SignalWorkflow(ResultSignalName, &operantv1.OperantResult{From: id, Start: origin.GetStart() - 1, Failed: "late"})
				env.SignalWorkflow(ResultSignalName, &operantv1.OperantResult{From: id, Start: origin.GetStart(), Result: &operantv1.Result{Quit: "worked"}})
			}
			if charter.GetScope() == "short" {
				env.SignalWorkflow(BudgetRequestSignalName, &operantv1.BudgetRequest{From: id, Spent: budget})
				env.SignalWorkflow(ResultSignalName, &operantv1.OperantResult{From: id, Result: &operantv1.Result{Quit: "worked"}})
			}
			if charter.GetScope() == "asks" {
				env.SignalWorkflow(MessageSignalName, escalation(id, "which item?"))
			}
			if charter.GetScope() == "disputes" {
				// A held disagreement: its escalation, then the Result with the line in LeftOut.
				env.SignalWorkflow(MessageSignalName, escalation(id, disputedText))
				env.SignalWorkflow(ResultSignalName, &operantv1.OperantResult{From: id, Result: &operantv1.Result{Quit: "worked", LeftOut: []string{disputedText}}})
			}
			return nil, nil
		})
}

const disputedText = "disputed: reader: /work/notes.md: say beta (declined: one line; still one line)"

// runFan runs fan as a plain workflow, ID Fan-1, beside the fake Worker.
func runFan[T any](t *testing.T, fan func(workflow.Context) (T, error)) (T, *signalsSent, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: fanID})
	signals := &signalsSent{}
	env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
	registerWorker(env)
	env.RegisterWorkflowWithOptions(fan, workflow.RegisterOptions{Name: "Fan"})
	fakeWorker(env)
	env.ExecuteWorkflow("Fan")
	var got T
	err := env.GetWorkflowError()
	if err == nil {
		err = env.GetWorkflowResult(&got)
	}
	return got, signals, err
}

func TestStart_ChildOptions(t *testing.T) {
	queue, signals, err := runFan(t, func(ctx workflow.Context) (string, error) {
		_, err := startWorker(Delegator(ctx), "a")
		return workflow.GetInfo(ctx).TaskQueueName, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(signals.children) != 1 {
		t.Fatalf("started %d children, want 1", len(signals.children))
	}
	child := signals.children[0]
	if o := child.options; o.WorkflowID != fanID+"/Worker-a" || o.TaskQueue != queue || o.ParentClosePolicy != enumspb.PARENT_CLOSE_POLICY_ABANDON {
		t.Errorf("child options %+v, want ID %s/Worker-a on %s, abandoned", o, fanID, queue)
	}
	if len(child.args) != 3 || child.args[1].(*operantv1.Resume) != nil || !proto.Equal(child.args[2].(*operantv1.Origin), &operantv1.Origin{Delegator: fanID, Depth: 1, Start: 1}) {
		t.Errorf("child input %v, want a Charter, a nil Resume and Origin{%s, 1, 1}", child.args, fanID)
	}
}

func TestStart_PlainBudget(t *testing.T) {
	_, signals, err := runFan(t, func(ctx workflow.Context) (bool, error) {
		_, err := Start[*agentv1.Task, *agentv1.Instructions](Delegator(ctx), "Worker", &agentv1.Task{Scope: "a"}, StartOptions{Key: "a", Budget: &operantv1.Budget{Tokens: budget}})
		return true, err
	})
	if err != nil {
		t.Fatal(err)
	}
	want := &operantv1.Origin{Delegator: fanID, Depth: 1, Start: 1, Budget: &operantv1.Budget{Tokens: budget}}
	if len(signals.children) != 1 || !proto.Equal(signals.children[0].args[2].(*operantv1.Origin), want) {
		t.Errorf("started %v, want one child with Origin %v", signals.children, want)
	}
}

func TestDelegator_DropsABudgetRequest(t *testing.T) {
	unread, _, err := runFan(t, func(ctx workflow.Context) (int, error) {
		sub, err := startWorker(Delegator(ctx), "short")
		if err != nil {
			return 0, err
		}
		if _, err := sub.Result(ctx); err != nil {
			return 0, err
		}
		return workflow.GetSignalChannel(ctx, BudgetRequestSignalName).Len(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if unread != 0 {
		t.Errorf("%d BudgetRequests unread, want each dropped", unread)
	}
}

func TestSub_ResultAfterADisagreement(t *testing.T) {
	got, _, err := runFan(t, func(ctx workflow.Context) ([]string, error) {
		sub, err := startWorker(Delegator(ctx), "disputes")
		if err != nil {
			return nil, err
		}
		res, err := sub.Result(ctx)
		if err != nil {
			return nil, err
		}
		return res.LeftOut, nil
	})
	if err != nil || !slices.Equal(got, []string{disputedText}) {
		t.Errorf("Result returned LeftOut %q, %v, want the disputed line: the escalation is dropped", got, err)
	}
}

// A Message that cannot be read, here an ESCALATION that cannot be saved to a
// Subs holding a name no proto can marshal, ends the run before a relet or a
// stop is acted on.
func TestOperant_UnreadableMessage(t *testing.T) {
	const bad = "Test-1/Worker-bad"
	origin := &operantv1.Origin{Delegator: delegatorID, Depth: 1}
	poison := func(ctx workflow.Context) error {
		ctx.Value(scopeKey{}).(*scope).subs[bad] = &operantv1.Sub{Name: "\xff"}
		return nil
	}
	hear := escalation(bad, "which?")
	// nap poisons Subs, then sleeps past the Message, so the stop beside it finds the Message pending.
	nap := agent.New("nap", "Sleeps two hours.", `{"additionalProperties":false,"properties":{"text":{"type":"string"}},"required":["text"],"type":"object"}`,
		func(ctx workflow.Context, _ *agent.Session, _ *operantv1.EscalateArgs) (*agentv1.ToolOutput, error) {
			if err := poison(ctx); err != nil {
				return nil, err
			}
			return &agentv1.ToolOutput{Output: "slept"}, workflow.Sleep(ctx, 2*time.Hour)
		})
	napping := []agent.Toolset{agent.Command, {Name: "nap", InWorkflow: true, Tools: []agent.Tool{nap}}}
	tests := []struct {
		name string
		c    subsCase
		// wantResults is the OperantResults sent: the first finish's and the run's failure, and a quit's too when it is acted on.
		wantResults int
		wantLeases  int
	}{
		{
			name:        "error - read waking from sleep, no relet starts",
			c:           subsCase{replies: []*agentv1.CallModelOutput{reply("", finish("done"))}, message: hear, messageAt: time.Hour},
			wantResults: 2, wantLeases: 1,
		},
		{
			name: "error - read at the stop check, the stop not acted on",
			c: subsCase{
				replies: []*agentv1.CallModelOutput{reply("", call("n1", "nap", `{"text": "a while"}`), quitReply("blocked").GetReply().GetToolCalls()[0])},
				tools:   napping, message: hear, messageAt: time.Hour,
			},
			wantResults: 1, wantLeases: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.c.origin, tt.c.check, tt.c.unreadable = origin, poison, true
			got := tt.c.run(t)
			if got.err == nil || !strings.Contains(got.err.Error(), "UTF-8") {
				t.Fatalf("run ended %v, want the unreadable Message's error", got.err)
			}
			results, leases := 0, 0
			for _, l := range got.log {
				switch {
				case strings.HasPrefix(l, ResultSignalName):
					results++
				case strings.HasPrefix(l, sandboxv1.RequestSignalName):
					leases++
				}
			}
			if results != tt.wantResults || leases != tt.wantLeases {
				t.Errorf("sent %d Results and %d sandbox requests, want %d and %d: %q", results, leases, tt.wantResults, tt.wantLeases, got.log)
			}
		})
	}
}

func TestStart_Refusals(t *testing.T) {
	closed := map[string]*operantv1.Sub{}
	for i := range maxSubs {
		closed[fmt.Sprintf("Test-1/Worker-%d", i)] = &operantv1.Sub{Name: "Worker", Closed: true}
	}
	tests := []struct {
		name  string
		start func(ctx workflow.Context) error
		want  string
	}{
		{
			name: "error - no Delegator scope",
			start: func(ctx workflow.Context) error {
				_, err := startWorker(ctx, "a")
				return err
			},
			want: NotDelegatorType,
		},
		{
			name: "error - a name not registered",
			start: func(ctx workflow.Context) error {
				_, err := Start[*agentv1.Task, *agentv1.Instructions](Delegator(ctx), "Nobody", &agentv1.Task{}, StartOptions{Key: "a"})
				return err
			},
			want: SubNotRegisteredType,
		},
		{
			name: "error - a name registered over other types",
			start: func(ctx workflow.Context) error {
				_, err := Start[*agentv1.Instructions, *agentv1.Task](Delegator(ctx), "Worker", &agentv1.Instructions{}, StartOptions{Key: "a"})
				return err
			},
			want: SubNotRegisteredType,
		},
		{
			name: "error - a bad key",
			start: func(ctx workflow.Context) error {
				_, err := startWorker(Delegator(ctx), "a b")
				return err
			},
			want: SubKeyType,
		},
		{
			name: "error - a name holding /",
			start: func(ctx workflow.Context) error {
				_, err := Start[*agentv1.Task, *agentv1.Instructions](Delegator(ctx), "Work/er", &agentv1.Task{}, StartOptions{Key: "a"})
				return err
			},
			want: SubKeyType,
		},
		{
			name: "error - a key whose sub is not closed",
			start: func(ctx workflow.Context) error {
				ctx = Delegator(ctx)
				if _, err := startWorker(ctx, "a"); err != nil {
					return err
				}
				_, err := startWorker(ctx, "a")
				return err
			},
			want: SubAlreadyStartedType,
		},
		{
			name: "error - a seventeenth live sub",
			start: func(ctx workflow.Context) error {
				ctx = Delegator(ctx)
				for i := range maxLiveSubs + 1 {
					if _, err := startWorker(ctx, fmt.Sprint(i)); err != nil {
						return err
					}
				}
				return nil
			},
			want: SubLimitType,
		},
		{
			name: "error - a sixty-fifth sub started by one Operant",
			start: func(ctx workflow.Context) error {
				_, err := startWorker(workflow.WithValue(ctx, scopeKey{}, newScope(workflowID, 0, closed)), "a")
				return err
			},
			want: SubLimitType,
		},
		{
			name: "error - an Operant given a Budget",
			start: func(ctx workflow.Context) error {
				_, err := Start[*agentv1.Task, *agentv1.Instructions](workflow.WithValue(ctx, scopeKey{}, newScope(workflowID, 0, nil)), "Worker", &agentv1.Task{}, StartOptions{Key: "a", Budget: &operantv1.Budget{Tokens: budget}})
				return err
			},
			want: SubBudgetType,
		},
		{
			name: "error - a depth past 4",
			start: func(ctx workflow.Context) error {
				_, err := startWorker(workflow.WithValue(ctx, scopeKey{}, newScope(workflowID, maxDepth, nil)), "a")
				return err
			},
			want: SubDepthType,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := runFan(t, func(ctx workflow.Context) (bool, error) { return true, tt.start(ctx) })
			var app *temporal.ApplicationError
			if !errors.As(err, &app) || app.Type() != tt.want || !app.NonRetryable() {
				t.Fatalf("want a non-retryable %s, got %v", tt.want, err)
			}
		})
	}
}

func TestDelegator_ClosesEachAfterItsResult(t *testing.T) {
	type fanned struct{ Most, Held int }
	got, _, err := runFan(t, func(ctx workflow.Context) (fanned, error) {
		ctx = Delegator(ctx)
		s := ctx.Value(scopeKey{}).(*scope)
		var window []testSub
		var f fanned
		for i := range 70 {
			if len(window) == maxLiveSubs {
				res, err := window[0].Result(ctx)
				if err != nil || res.Quit != "worked" {
					return f, fmt.Errorf("result %v, %w", res, err)
				}
				if err := window[0].Close(ctx); err != nil {
					return f, err
				}
				if s.subs[window[0].ID()] != nil {
					return f, fmt.Errorf("%s stays in the scope once closed", window[0].ID())
				}
				window = window[1:]
			}
			sub, err := startWorker(ctx, fmt.Sprintf("%d-done", i))
			if err != nil {
				return f, err
			}
			window = append(window, sub)
			f.Most = max(f.Most, s.live())
		}
		f.Held = len(s.subs)
		return f, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Most != maxLiveSubs || got.Held != maxLiveSubs {
		t.Errorf("held at most %d live and %d at the end, want %d each", got.Most, got.Held, maxLiveSubs)
	}
}

// subsCase is an Operant run, ID Test-1, beside the fake Worker.
type subsCase struct {
	// check, where set, is the definition's one gate: an Operant starts its subs from a check.
	check      func(ctx workflow.Context) error
	origin     *operantv1.Origin
	charter    string
	replies    []*agentv1.CallModelOutput
	messageAt  time.Duration
	cancelAt   time.Duration
	beforeSubs bool
	// beforeWaits is a run at subs-v1's first version, before an Operant waits on its subs.
	beforeWaits bool
	// beforeEchoes is a run at subs-v1's second version, before a sub echoes its start.
	beforeEchoes bool
	// delegatorGone is a delegator that has ended: a Message to it finds none.
	delegatorGone bool
	// tools, where set, is the definition's toolsets, and policy its Policy.
	tools  []agent.Toolset
	policy []agent.Rule
	// message, where set, is what messageAt sends in place of Alice's, and
	// subResult an OperantResult it sends in place of a Message.
	message   *operantv1.MessageInput
	subResult *operantv1.OperantResult
	// unreadable is a run whose Subs cannot be marshalled, which Status cannot answer.
	unreadable bool
	// edit, where set, edits the definition, and signals are sent the run at their times.
	edit    func(*testOperant)
	signals []timed
	// beforeClose is a run before close-v1, beforeClosing one before closing-v1,
	// and resume, where set, resumes the run.
	beforeClose, beforeClosing bool
	// beforeRevive is a run before revive-v1.
	beforeRevive bool
	resume       *operantv1.Resume
	// during, where set, runs inside the nth model call, 1 the first, with the
	// run's signal.
	during func(n int, signal func(name string, arg any))
	// refuseAt is the model call, 1 the first, the provider refuses at its spend limit.
	refuseAt int
	// choices answer each ChooseModel in turn, and chooseErr, where set, fails
	// the one after them. beforeModelChoice is a run before model-choice-v1,
	// and beforeTranscript one before transcript-v1.
	choices           []*agentv1.ModelChoice
	chooseErr         error
	beforeModelChoice bool
	beforeTranscript  bool
	// beforeRouteTimeout is a run before route-timeout-v1, and beforeRouteMove one before route-move-v1.
	beforeRouteTimeout, beforeRouteMove bool
	// failing is the error each model call, 1 the first, fails with; its reply is still consumed.
	failing map[int]error
}

type subsRun struct {
	err     error
	reports []*operantv1.OperantResult
	log     []string
	resume  *operantv1.Resume
	status  *operantv1.Status
	// children are the subs started, and toolsets what each sandbox request named.
	children []started
	toolsets [][]string
	// told is each Message the Operant sent, by the ID it went to.
	told map[string][]*operantv1.MessageInput
	// archives is each Archive the run wrote.
	archives []*operantv1.Archive
	// heard is each model call's input, and windows the schedule-to-close of each.
	heard   []*agentv1.CallModelInput
	windows []time.Duration
	// fetched is the path of each asset a sandbox was staged, and sideEffects
	// counts the SideEffects the run recorded.
	fetched     []string
	sideEffects int
	// commands is each command the run asked for, and versions what each
	// GetVersion answered.
	commands []string
	versions map[string]workflow.Version
	// chose is each ChooseModel's input.
	chose []*agentv1.ChooseModelInput
}

func (c subsCase) run(t *testing.T) subsRun {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.SetStartTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
	signals := &signalsSent{}
	env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
	agents := agentmocks.NewMockAgentsActivities(t)
	registerModel(env, agents)
	sandboxv1.RegisterCommandsActivities(env, sandboxmocks.NewMockCommandsActivities(t))
	registerWorker(env)
	op := definition()
	if c.check != nil {
		op.Conclude = []testStage{{Gates: []testGate{Check("start", func(ctx workflow.Context, _ *testRound) error { return c.check(ctx) })}}}
	}
	if c.tools != nil {
		op.Agent.Tools = c.tools
	}
	op.Agent.Policy = c.policy
	if c.edit != nil {
		c.edit(&op)
	}
	Register(env, unconfigured, op)
	fakeWorker(env)
	var out subsRun
	archived := opmocks.NewMockArchivesActivities(t)
	archived.EXPECT().WriteArchive(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, in *operantv1.Archive) (*operantv1.WriteArchiveOutput, error) {
		out.archives = append(out.archives, in)
		return &operantv1.WriteArchiveOutput{Key: ArchiveKey(workflowID, in.GetArchivedAt().AsTime())}, nil
	}).Maybe()
	operantv1.RegisterArchivesActivities(env, archived)
	sandboxv1.RegisterFetchActivity(env, func(_ context.Context, in *sandboxv1.FetchInput) (*sandboxv1.FetchResult, error) {
		out.fetched = append(out.fetched, in.GetPath())
		return &sandboxv1.FetchResult{Path: "/workspace/" + in.GetPath()}, nil
	})
	if c.beforeClose {
		env.OnGetVersion(closeChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	if c.beforeRevive {
		env.OnGetVersion(reviveChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	if c.beforeClosing {
		env.OnGetVersion(closingChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	if c.beforeModelChoice {
		env.OnGetVersion(modelChoiceChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	if c.beforeTranscript {
		env.OnGetVersion("transcript-v1", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	if c.beforeRouteTimeout {
		env.OnGetVersion("route-timeout-v1", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	if c.beforeRouteMove {
		env.OnGetVersion("route-move-v1", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
		if info.ActivityType.Name == agentv1.CallModelActivityName {
			out.windows = append(out.windows, info.ScheduleToCloseTimeout)
		}
	})
	answers := append(slices.Clone(c.choices), nil)
	if c.chooseErr == nil {
		answers = answers[:len(c.choices)]
	}
	for _, choice := range answers {
		agents.EXPECT().ChooseModel(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, in *agentv1.ChooseModelInput) (*agentv1.ModelChoice, error) {
			out.chose = append(out.chose, proto.CloneOf(in))
			if choice == nil {
				return nil, c.chooseErr
			}
			return choice, nil
		}).Once()
	}
	for _, in := range c.signals {
		env.RegisterDelayedCallback(func() { env.SignalWorkflow(in.name, in.arg) }, in.at)
	}
	if c.beforeSubs {
		env.OnGetVersion(subsChange, workflow.DefaultVersion, echoesVersion).Return(workflow.DefaultVersion)
	}
	if c.beforeWaits {
		env.OnGetVersion(subsChange, workflow.DefaultVersion, echoesVersion).Return(workflow.Version(1))
	}
	if c.beforeEchoes {
		env.OnGetVersion(subsChange, workflow.DefaultVersion, echoesVersion).Return(workflow.Version(waitsVersion))
	}
	for _, r := range c.replies {
		agents.EXPECT().CallModel(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
			out.heard = append(out.heard, proto.CloneOf(in))
			if c.during != nil {
				c.during(len(out.heard), env.SignalWorkflow)
			}
			if len(out.heard) == c.refuseAt {
				return nil, atLimit()
			}
			if err := c.failing[len(out.heard)]; err != nil {
				return nil, err
			}
			return r, nil
		}).Once()
	}
	requests := 0
	signals.on(env, orchestratorID, sandboxv1.RequestSignalName, func(arg any) error {
		out.toolsets = append(out.toolsets, arg.(*sandboxv1.RequestInput).GetToolsets())
		requests++
		env.SignalWorkflow(sandboxv1.SandboxAssignSignalName, &sandboxv1.SandboxAssignInput{SandboxId: fmt.Sprintf("sb-%d", requests)})
		return nil
	}).Maybe()
	for _, id := range []string{"sb-1", "sb-2"} {
		signals.on(env, sandboxWorkflowID(id), sandboxv1.LeaseRequestSignalName, func(any) error {
			env.SignalWorkflow(sandboxv1.SandboxLeaseGrantSignalName, &sandboxv1.SandboxLeaseGrantInput{Lease: &sandboxv1.Lease{
				SandboxId: id, TaskQueue: "sandbox-" + id, Mode: sandboxv1.Mode_MODE_WRITE,
				Expiry: timestamppb.New(env.Now().Add(25 * time.Hour)), RenewBefore: durationpb.New(5 * time.Minute),
			}})
			return nil
		}).Maybe()
		signals.on(env, sandboxWorkflowID(id), sandboxv1.LeaseReleaseSignalName, func(any) error { return nil }).Maybe()
	}
	signals.on(env, delegatorID, ResultSignalName, func(arg any) error {
		out.reports = append(out.reports, arg.(*operantv1.OperantResult))
		return nil
	}).Maybe()
	signals.on(env, delegatorID, BudgetRequestSignalName, func(any) error { return nil }).Maybe()
	signals.on(env, delegatorID, MessageSignalName, func(any) error {
		if c.delegatorGone {
			return &temporal.UnknownExternalWorkflowExecutionError{}
		}
		return nil
	}).Maybe()
	if c.messageAt > 0 {
		wake := &operantv1.MessageInput{From: "alice", Text: "once more"}
		if c.message != nil {
			wake = c.message
		}
		env.RegisterDelayedCallback(func() {
			if c.subResult != nil {
				env.SignalWorkflow(ResultSignalName, c.subResult)
				return
			}
			env.SignalWorkflow(MessageSignalName, wake)
		}, c.messageAt)
	}
	if c.cancelAt > 0 {
		env.RegisterDelayedCallback(env.CancelWorkflow, c.cancelAt)
	}
	args := []any{charter(cmpOr(c.charter, charterJSON))}
	switch {
	case c.resume != nil:
		resume, err := converter.GetDefaultDataConverter().ToPayload(c.resume)
		if err != nil {
			t.Fatal(err)
		}
		args = append(args, converter.NewRawValue(resume))
		if c.origin != nil {
			args = append(args, c.origin)
		}
	case c.origin != nil:
		args = append(args, nil, c.origin)
	}
	env.ExecuteWorkflow("Test", args...)
	signals.Wait()
	out.err, out.log, out.children, out.told, out.sideEffects = env.GetWorkflowError(), signals.log, signals.children, signals.told, signals.sideEffects
	out.commands, out.versions = signals.commands, signals.versions
	var can *workflow.ContinueAsNewError
	if errors.As(out.err, &can) {
		var raw converter.RawValue
		var origin *operantv1.Origin
		if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &raw, &out.resume, &origin); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(origin, c.origin) {
			t.Errorf("the next run's Origin is %v, want %v", origin, c.origin)
		}
	}
	value, err := env.QueryWorkflow(GetStatusQueryName)
	if err != nil && out.err != nil && c.unreadable {
		return out // its Subs cannot be marshalled
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := value.Get(&out.status); err != nil {
		t.Fatal(err)
	}
	return out
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// subsHeld is what a Resume's Session holds under SubsKey.
func subsHeld(t *testing.T, r *operantv1.Resume) map[string]*operantv1.Sub {
	t.Helper()
	subs := &operantv1.Subs{}
	held := r.GetAgent().GetSession()[SubsKey]
	if held == nil {
		t.Fatal("the Session holds no Subs")
	}
	if err := held.UnmarshalTo(subs); err != nil {
		t.Fatal(err)
	}
	return subs.GetSubs()
}

// sent is the log's cancels, Closes, OperantResults and releases, in order.
func sent(log []string) []string {
	return slices.DeleteFunc(slices.Clone(log), func(l string) bool {
		return !strings.HasPrefix(l, "cancel ") && !strings.HasPrefix(l, CloseSignalName+" ") && !strings.HasPrefix(l, ResultSignalName) && !strings.HasPrefix(l, sandboxv1.LeaseReleaseSignalName)
	})
}

func quitReply(reason string) *agentv1.CallModelOutput {
	return reply("", call("q-"+reason, "quit", `{"reason": "`+reason+`"}`))
}

func TestOperant_Subs(t *testing.T) {
	origin := &operantv1.Origin{Delegator: delegatorID, Depth: 1}
	t.Run("success - Subs records each start, Result, failure and close, and rides through continue-as-new, which cancels and signals nothing", func(t *testing.T) {
		var res *Result[*agentv1.Instructions]
		var broke error
		got := subsCase{
			origin:  origin,
			replies: []*agentv1.CallModelOutput{reply("", finish("done"))},
			check: func(ctx workflow.Context) error {
				done, err := startWorker(ctx, "done")
				if err != nil {
					return err
				}
				if res, err = done.Result(ctx); err != nil {
					return err
				}
				if err := done.Close(ctx); err != nil {
					return err
				}
				b, err := startWorker(ctx, "broke")
				if err != nil {
					return err
				}
				_, broke = b.Result(ctx)
				_, err = startWorker(ctx, "idle")
				return err
			},
		}.run(t)
		if got.resume == nil {
			t.Fatalf("want continue-as-new, got %v", got.err)
		}
		if res.Quit != "worked" {
			t.Errorf("Result %v, want the sub's quit", res)
		}
		var subErr *SubError
		if !errors.As(broke, &subErr) || *subErr != (SubError{ID: "Test-1/Worker-broke", Reason: "lease denied"}) {
			t.Errorf("a failed sub's Result errs %v, want its SubError", broke)
		}
		subs := subsHeld(t, got.resume)
		done, b, idle := subs["Test-1/Worker-done"], subs["Test-1/Worker-broke"], subs["Test-1/Worker-idle"]
		if len(subs) != 3 || done.GetResult().GetQuit() != "worked" || !done.GetConcluded() || !done.GetClosed() || done.GetName() != "Worker" || done.GetCharter() == nil {
			t.Errorf("Subs %v, want a concluded, closed Worker-done", subs)
		}
		if b.GetFailed() != "lease denied" || !b.GetClosed() || idle.GetClosed() {
			t.Errorf("Subs %v, want Worker-broke failed and closed, Worker-idle open", subs)
		}
		want := []string{CloseSignalName + " to Test-1/Worker-done", ResultSignalName + " to " + delegatorID, sandboxv1.LeaseReleaseSignalName + " to sandbox/sb-1"}
		if !slices.Equal(sent(got.log), want) {
			t.Errorf("sent %q, want %q", sent(got.log), want)
		}
		if s := got.status; s.GetDelegator() != delegatorID || !proto.Equal(s.GetResult(), finished("done")) || len(s.GetSubs().GetSubs()) != 3 || s.GetPhase() != operantv1.Phase_PHASE_ASLEEP {
			t.Errorf("GetStatus %v", s)
		}
		final := got.resume.GetAgent().GetTranscript()
		if final.GetLength() == 0 || !proto.Equal(got.status.GetTranscript(), final) {
			t.Errorf("GetStatus holds the transcript %v, want the final ref %v", got.status.GetTranscript(), final)
		}
	})

	t.Run("success - a run before transcript-v1 holds no transcript in Status", func(t *testing.T) {
		got := subsCase{
			beforeTranscript: true,
			replies:          []*agentv1.CallModelOutput{quitReply("done")},
		}.run(t)
		if got.status.GetTranscript() != nil {
			t.Errorf("GetStatus holds the transcript %v, want none", got.status.GetTranscript())
		}
	})

	t.Run("success - Subs outlast a new sandbox", func(t *testing.T) {
		checked := 0
		got := subsCase{
			replies:   []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("second"))},
			messageAt: time.Hour,
			// Only the first sandbox's check starts the sub, so the Session carries it past the second's.
			check: func(ctx workflow.Context) error {
				if checked++; checked > 1 {
					return nil
				}
				_, err := startWorker(ctx, "idle")
				return err
			},
		}.run(t)
		if got.resume == nil || checked != 2 {
			t.Fatalf("want continue-as-new after two checks, got %v after %d", got.err, checked)
		}
		if subs := subsHeld(t, got.resume); len(subs) != 1 || subs["Test-1/Worker-idle"] == nil {
			t.Errorf("Subs %v, want Worker-idle", subs)
		}
	})

	t.Run("success - an Operant with a delegator signals each Result", func(t *testing.T) {
		got := subsCase{origin: &operantv1.Origin{Delegator: delegatorID, Depth: 1, Start: 2}, replies: []*agentv1.CallModelOutput{quitReply("first"), quitReply("second")}, messageAt: time.Hour}.run(t)
		var quits []string
		for _, r := range got.reports {
			quits = append(quits, r.GetResult().GetQuit()+r.GetFailed())
			if r.GetFrom() != workflowID {
				t.Errorf("signalled from %q", r.GetFrom())
			}
		}
		if !slices.Equal(quits, []string{"first", "second"}) {
			t.Errorf("signalled %q, want each quit", quits)
		}
		for _, r := range got.reports {
			if r.GetStart() != 2 {
				t.Errorf("signalled %v, want the Origin's start", r)
			}
		}
	})

	t.Run("success - a run before subs-v1's third version echoes no start", func(t *testing.T) {
		got := subsCase{origin: &operantv1.Origin{Delegator: delegatorID, Depth: 1, Start: 2}, beforeEchoes: true, replies: []*agentv1.CallModelOutput{quitReply("first")}}.run(t)
		if len(got.reports) != 1 || got.reports[0].GetStart() != 0 {
			t.Errorf("signalled %v, want one Result echoing no start", got.reports)
		}
	})

	t.Run("success - a root signals nothing", func(t *testing.T) {
		got := subsCase{replies: []*agentv1.CallModelOutput{quitReply("first")}}.run(t)
		if slices.ContainsFunc(got.log, func(l string) bool { return strings.HasPrefix(l, ResultSignalName) }) {
			t.Errorf("a root sent %q", got.log)
		}
	})

	t.Run("success - an end without a Result signals failed", func(t *testing.T) {
		got := subsCase{origin: origin, charter: `{"scope": [1]}`}.run(t)
		if len(got.reports) != 1 || !strings.HasPrefix(got.reports[0].GetFailed(), "charter: ") || got.reports[0].GetResult() != nil {
			t.Errorf("signalled %v, want one failed for the Charter", got.reports)
		}
	})

	// A refused grant's failure, and a staging failure, reach its delegator's
	// inbox naming no set, kind or scope; a staging failure the provider's
	// refusal, where it is one and holds no recorded scope.
	for _, refused := range []struct {
		name, charter, want string
		edit                func(*testOperant)
	}{
		{name: "a narrowing outside the sub's sets", charter: `{"scope": "elsewhere"}`, want: "narrow: access 1 is outside the sets", edit: narrowing},
		{name: "a Place that panics with a scope", want: "place: Place panicked", edit: func(op *testOperant) {
			placing(op)
			op.Place = func(*agentv1.Task) []data.Asset { panic("no papers in " + papersScope) }
		}},
		{name: "a staging the provider refuses", want: "asset 1 was not placed: no such object", edit: staging(temporal.NewNonRetryableApplicationError("no such object", "CODE_NOT_FOUND", nil))},
		{name: "a staging that fails internally", want: "asset 1 was not placed", edit: staging(errors.New("dial " + papersName))},
		{name: "a staging the provider refuses naming a recorded scope", want: "asset 1 was not placed", edit: staging(temporal.NewNonRetryableApplicationError("nothing under "+papersScope, "CODE_NOT_FOUND", nil))},
	} {
		t.Run("success - "+refused.name+" signals failed with no mark of the grant", func(t *testing.T) {
			got := subsCase{origin: origin, charter: refused.charter, edit: refused.edit}.run(t)
			if len(got.reports) != 1 || got.reports[0].GetFailed() != refused.want {
				t.Fatalf("signalled %v, want one failed %q", got.reports, refused.want)
			}
			for _, mark := range grantMarks {
				if strings.Contains(got.reports[0].GetFailed(), mark) {
					t.Errorf("the delegator reads %q, which holds %q", got.reports[0].GetFailed(), mark)
				}
			}
		})
	}

	t.Run("success - a cancel request-cancels each open sub, then signals, then releases", func(t *testing.T) {
		got := subsCase{
			origin:   origin,
			cancelAt: 30 * time.Minute,
			replies:  []*agentv1.CallModelOutput{reply("", finish("done"))},
			check: func(ctx workflow.Context) error {
				for _, key := range []string{"idle", "done"} {
					if _, err := startWorker(ctx, key); err != nil {
						return err
					}
				}
				return workflow.Sleep(ctx, time.Hour)
			},
		}.run(t)
		if !temporal.IsCanceledError(got.err) {
			t.Fatalf("want cancelled, got %v", got.err)
		}
		// Worker-done's Result is not one this end set.
		want := []string{"cancel Test-1/Worker-done", "cancel Test-1/Worker-idle", ResultSignalName + " to " + delegatorID, sandboxv1.LeaseReleaseSignalName + " to sandbox/sb-1"}
		if !slices.Equal(sent(got.log), want) {
			t.Errorf("sent %q, want %q", sent(got.log), want)
		}
		if len(got.reports) != 1 || got.reports[0].GetFailed() != "cancelled" {
			t.Errorf("signalled %v, want failed: cancelled", got.reports)
		}
	})

	t.Run("success - a failure request-cancels each open sub, then signals, then releases", func(t *testing.T) {
		got := subsCase{
			origin:  origin,
			replies: []*agentv1.CallModelOutput{reply("", finish("done"))},
			check: func(ctx workflow.Context) error {
				if _, err := startWorker(ctx, "idle"); err != nil {
					return err
				}
				return errors.New("check broke")
			},
		}.run(t)
		want := []string{"cancel Test-1/Worker-idle", ResultSignalName + " to " + delegatorID, sandboxv1.LeaseReleaseSignalName + " to sandbox/sb-1"}
		if got.err == nil || !slices.Equal(sent(got.log), want) {
			t.Errorf("failed %v, sent %q, want %q", got.err, sent(got.log), want)
		}
		if len(got.reports) != 1 || got.reports[0].GetFailed() != "check broke" {
			t.Errorf("signalled %v, want failed: check broke", got.reports)
		}
	})

	t.Run("success - a cancel while asleep on a Result signals failed", func(t *testing.T) {
		got := subsCase{origin: origin, replies: []*agentv1.CallModelOutput{quitReply("first")}, cancelAt: time.Hour}.run(t)
		if !temporal.IsCanceledError(got.err) {
			t.Fatalf("want cancelled, got %v", got.err)
		}
		if len(got.reports) != 2 || got.reports[0].GetResult().GetQuit() != "first" || got.reports[1].GetFailed() != "cancelled" {
			t.Errorf("signalled %v, want the quit, then failed: cancelled", got.reports)
		}
	})

	t.Run("success - a run before subs-v1 holds no scope and signals nothing", func(t *testing.T) {
		var refused error
		got := subsCase{
			origin:     origin,
			beforeSubs: true,
			replies:    []*agentv1.CallModelOutput{reply("", finish("done"))},
			check: func(ctx workflow.Context) error {
				_, refused = startWorker(ctx, "a")
				return nil
			},
		}.run(t)
		var app *temporal.ApplicationError
		if !errors.As(refused, &app) || app.Type() != NotDelegatorType {
			t.Errorf("Start errs %v, want %s", refused, NotDelegatorType)
		}
		if len(got.reports) != 0 {
			t.Errorf("signalled %v", got.reports)
		}
	})
}

func TestScope_Owed(t *testing.T) {
	worked := &operantv1.Result{Quit: "worked"}
	tests := []struct {
		name string
		sub  *operantv1.Sub
		want bool
	}{
		{name: "success - an offered sub with no Result owes one", sub: &operantv1.Sub{Offered: true}, want: true},
		{name: "success - a Result ends it", sub: &operantv1.Sub{Offered: true, Result: worked, Concluded: true}},
		{name: "success - a failed signal ends it", sub: &operantv1.Sub{Offered: true, Failed: "lease denied", Closed: true}},
		{name: "success - a close ends it", sub: &operantv1.Sub{Offered: true, Closed: true}},
		{name: "success - an Influence after its Result owes another", sub: &operantv1.Sub{Offered: true, Result: worked}, want: true},
		{name: "success - an escalation holds nothing", sub: &operantv1.Sub{Offered: true, Result: worked, Concluded: true, Escalated: true}},
		{name: "success - an escalation ends nothing", sub: &operantv1.Sub{Offered: true, Escalated: true}, want: true},
		{name: "success - a sub workflow code started owes nothing here", sub: &operantv1.Sub{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newScope("Test-1", 0, map[string]*operantv1.Sub{"Test-1/Worker-1": tt.sub})
			if got := len(s.owed()) == 1; got != tt.want {
				t.Errorf("owed %v, want %v", s.owed(), tt.want)
			}
		})
	}
}

// An Operant waits on what its subs owe, and on its own open escalation, by
// making no model call until an entry arrives; a day of it continues as new.
func TestOperant_Waits(t *testing.T) {
	const worker = "Test-1/Worker-1"
	startIdle := reply("", call("s1", "start_worker", `{"scope": "idle"}`))
	waitingOn := "waiting on 1 sub-Operants: " + worker
	worked := &operantv1.OperantResult{From: worker, Result: &operantv1.Result{Quit: "worked"}}
	tests := []struct {
		name string
		c    subsCase
		// said are what the Agent read, in order, and unsaid what it did not.
		said, unsaid []string
		waiting      bool
		result       *operantv1.Result
		escalation   *operantv1.Entry
	}{
		{
			name:    "success - a finish while a Result is owed is answered at once, then waits a day and continues as new waiting",
			c:       subsCase{replies: []*agentv1.CallModelOutput{startIdle, reply("", finish("early"))}},
			said:    []string{waitingOn},
			waiting: true,
		},
		{
			name:    "success - a turn with no tool call waits on an owed Result",
			c:       subsCase{replies: []*agentv1.CallModelOutput{startIdle, reply("thinking")}},
			unsaid:  []string{reminder},
			waiting: true,
		},
		{
			name:       "success - a turn with no tool call waits on its own open escalation",
			c:          subsCase{replies: []*agentv1.CallModelOutput{reply("", call("e1", "escalate", `{"text": "blocked"}`)), reply("thinking")}},
			unsaid:     []string{reminder},
			waiting:    true,
			escalation: &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: workflowID, Text: "blocked"},
		},
		{
			name:   "success - a turn with no tool call is reminded when nothing is outstanding",
			c:      subsCase{replies: []*agentv1.CallModelOutput{reply("thinking"), quitReply("done")}},
			said:   []string{reminder},
			result: &operantv1.Result{Quit: "done"},
		},
		{
			name: "success - a Result ends the wait, and the finish after it concludes",
			c: subsCase{
				replies:   []*agentv1.CallModelOutput{startIdle, reply("", finish("early")), reply("", finish("done"))},
				messageAt: time.Hour, subResult: worked,
			},
			said:   []string{waitingOn, "Result from " + worker + ":\n" + `{"quit":"worked"}`},
			result: finished("done"),
		},
		{
			name: "success - a failed signal ends the wait",
			c: subsCase{
				replies:   []*agentv1.CallModelOutput{startIdle, reply("thinking"), reply("", finish("done"))},
				messageAt: time.Hour, subResult: &operantv1.OperantResult{From: worker, Failed: "lease denied"},
			},
			said:   []string{worker + " ended without a Result:\nlease denied"},
			result: finished("done"),
		},
		{
			name: "success - a close ends it: an influence finds the sub ended",
			c: subsCase{replies: []*agentv1.CallModelOutput{
				startIdle, reply("", call("i1", "influence", `{"to": "`+worker+`", "text": "faster"}`)), reply("", finish("done")),
			}},
			said:   []string{worker + " has ended, and took nothing."},
			result: finished("done"),
		},
		{
			name: "success - a quit is not deferred, and a Result after it wakes the Operant",
			c: subsCase{
				replies:   []*agentv1.CallModelOutput{startIdle, quitReply("blocked"), quitReply("again")},
				messageAt: time.Hour, subResult: worked,
			},
			said:   []string{"Result from " + worker},
			result: &operantv1.Result{Quit: "again"},
		},
		{
			name:   "success - a run at subs-v1's first version concludes over an owed Result, as its histories recorded",
			c:      subsCase{beforeWaits: true, replies: []*agentv1.CallModelOutput{startIdle, reply("", finish("done"))}},
			unsaid: []string{waitingOn},
			result: finished("done"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.c
			c.tools = append(offerWorker(prefilledWorker), Messaging)
			c.check = func(workflow.Context) error { return nil }
			got := c.run(t)
			if got.resume == nil {
				t.Fatalf("want continue-as-new, got %v", got.err)
			}
			read := said(conversation(got.resume.GetAgent()))
			at := 0
			for _, want := range tt.said {
				i := strings.Index(read[at:], want)
				if i < 0 {
					t.Fatalf("the Agent read %q, want %q after what came before it", read, want)
				}
				at += i + len(want)
			}
			for _, unwanted := range tt.unsaid {
				if strings.Contains(read, unwanted) {
					t.Errorf("the Agent read %q, holding %q", read, unwanted)
				}
			}
			if !proto.Equal(got.status.GetResult(), tt.result) {
				t.Errorf("Result %v, want %v", got.status.GetResult(), tt.result)
			}
			r := got.resume
			if got.status.GetWaiting() != tt.waiting || r.GetWaiting() != tt.waiting {
				t.Errorf("Status waiting %v, Resume waiting %v, want %v", got.status.GetWaiting(), r.GetWaiting(), tt.waiting)
			}
			if !proto.Equal(r.GetEscalation(), tt.escalation) || !proto.Equal(got.status.GetEscalation(), tt.escalation) {
				t.Errorf("Resume holds escalation %v and Status %v, want %v", r.GetEscalation(), got.status.GetEscalation(), tt.escalation)
			}
			if n := len(got.status.GetSubs().GetSubs()); n > 0 && len(subsHeld(t, r)) != n {
				t.Errorf("the Session carries %v, want the %d Subs Status holds", subsHeld(t, r), n)
			}
			if !tt.waiting {
				return
			}
			// It continues as new Working, its lease kept, with nothing unread.
			if r.GetPhase() != operantv1.Phase_PHASE_WORKING || r.GetLease().GetSandboxId() != "sb-1" || len(r.GetEntries()) != 0 {
				t.Errorf("Resume phase %v, lease %v, entries %v, want Working on sb-1 with none unread", r.GetPhase(), r.GetLease(), r.GetEntries())
			}
			if slices.ContainsFunc(got.log, func(l string) bool { return strings.HasPrefix(l, sandboxv1.LeaseReleaseSignalName) }) {
				t.Errorf("released its lease while waiting: %q", got.log)
			}
		})
	}
}

// A sub's Result is read after its escalation, though a tool's drain takes
// the Result before the run reads its Messages, and a failed one closes the sub.
func TestRun_HearsAResultAfterItsEscalation(t *testing.T) {
	const worker = "Test-1/Worker-1"
	tests := []struct {
		name   string
		result *operantv1.OperantResult
	}{
		{name: "success - a Result", result: &operantv1.OperantResult{From: worker, Result: &operantv1.Result{Quit: "worked"}}},
		{name: "success - a failed end", result: &operantv1.OperantResult{From: worker, Failed: "lease denied"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
			env.RegisterWorkflowWithOptions(func(ctx workflow.Context) ([]Kind, error) {
				r := definition().newRun(ctx, nil)
				r.subsV1 = true
				r.waitOnSubs()
				r.scope.save = func() error { return nil }
				r.scope.subs[worker] = &operantv1.Sub{Name: "Worker", Offered: true}
				if err := workflow.Await(ctx, func() bool { return r.messages.Len() > 0 && r.scope.results.Len() > 0 }); err != nil {
					return nil, err
				}
				r.scope.drain()
				var kinds []Kind
				for _, e := range r.inbox.entries {
					kinds = append(kinds, e.GetKind())
				}
				return kinds, nil
			}, workflow.RegisterOptions{Name: "Hears"})
			env.RegisterDelayedCallback(func() {
				env.SignalWorkflow(MessageSignalName, escalation(worker, "which item?"))
				env.SignalWorkflow(ResultSignalName, tt.result)
			}, time.Minute)
			env.ExecuteWorkflow("Hears")
			var got []Kind
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatal(err)
			}
			if want := []Kind{operantv1.Kind_KIND_ESCALATION, operantv1.Kind_KIND_SUB_RESULT}; !slices.Equal(got, want) {
				t.Errorf("the inbox holds %v, want %v", got, want)
			}
		})
	}
}

func TestStart_CountsTheStarts(t *testing.T) {
	got, _, err := runFan(t, func(ctx workflow.Context) ([]int32, error) {
		ctx = Delegator(ctx)
		s := ctx.Value(scopeKey{}).(*scope)
		var starts []int32
		for range 2 {
			sub, err := startWorker(ctx, "a")
			if err != nil {
				return nil, err
			}
			starts = append(starts, s.subs[sub.ID()].GetStart())
			if err := sub.Close(ctx); err != nil {
				return nil, err
			}
		}
		return starts, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []int32{1, 2}) {
		t.Errorf("starts %v, want 1 then 2 under one key", got)
	}
}

func TestDelegator_IgnoresAClosedStartsLateFailed(t *testing.T) {
	type outcome struct {
		Quit string
		Sub  *operantv1.Sub
	}
	got, _, err := runFan(t, func(ctx workflow.Context) (outcome, error) {
		ctx = Delegator(ctx)
		s := ctx.Value(scopeKey{}).(*scope)
		start := func() (testSub, error) {
			return Start[*agentv1.Task, *agentv1.Instructions](ctx, "Worker", &agentv1.Task{Scope: "restarts"}, StartOptions{Key: "a"})
		}
		first, err := start()
		if err != nil {
			return outcome{}, err
		}
		if err := first.Close(ctx); err != nil {
			return outcome{}, err
		}
		second, err := start()
		if err != nil {
			return outcome{}, err
		}
		res, err := second.Result(ctx)
		if err != nil {
			return outcome{}, err
		}
		return outcome{res.Quit, s.subs[second.ID()]}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Quit != "worked" {
		t.Errorf("Result %q, want the second start's", got.Quit)
	}
	if got.Sub.GetFailed() != "" || got.Sub.GetClosed() {
		t.Errorf("entry %v, want neither failed nor closed", got.Sub)
	}
}

func TestScope_Take(t *testing.T) {
	const id = "Lead-1/Worker-a"
	tests := []struct {
		name       string
		in         *operantv1.OperantResult
		wantFailed string
		wantHeard  int
	}{
		{name: "success - the started start's failure is credited", in: &operantv1.OperantResult{From: id, Start: 2, Failed: "cancelled"}, wantFailed: "cancelled", wantHeard: 1},
		{name: "success - a signal naming no start is credited", in: &operantv1.OperantResult{From: id, Failed: "cancelled"}, wantFailed: "cancelled", wantHeard: 1},
		{name: "success - a late failed from the closed start is dropped", in: &operantv1.OperantResult{From: id, Start: 1, Failed: "cancelled"}},
		{name: "success - a sub not held is dropped", in: &operantv1.OperantResult{From: "Lead-1/Worker-b", Start: 2, Failed: "cancelled"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The first start was closed and the key started again: the entry holds start 2.
			s := newScope("Lead-1", 0, map[string]*operantv1.Sub{id: {Name: "Worker", Start: 2}})
			s.take(tt.in)
			sub := s.subs[id]
			if sub.GetFailed() != tt.wantFailed {
				t.Errorf("failed %q, want %q", sub.GetFailed(), tt.wantFailed)
			}
			if sub.GetClosed() != (tt.wantFailed != "") {
				t.Errorf("closed %v, want %v", sub.GetClosed(), tt.wantFailed != "")
			}
			if s.heard[id] != tt.wantHeard {
				t.Errorf("heard %d, want %d", s.heard[id], tt.wantHeard)
			}
		})
	}
}
