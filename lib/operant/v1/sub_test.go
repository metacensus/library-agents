package operant

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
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
	agentmocks "github.com/metacensus/library-agents/mocks/agent/v1"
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
	Register(env, op)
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
		func(ctx workflow.Context, raw converter.RawValue, _ *operantv1.Resume, _ *operantv1.Origin) (*operantv1.Result, error) {
			id := workflow.GetInfo(ctx).WorkflowExecution.ID
			charter := &agentv1.Task{}
			if err := converter.GetDefaultDataConverter().FromPayload(raw.Payload(), &charter); err != nil {
				return nil, err
			}
			switch {
			case strings.HasSuffix(id, "-done"):
				env.SignalWorkflow(ResultSignalName, &operantv1.OperantResult{From: id, Result: &operantv1.Result{Quit: "worked"}})
			case strings.HasSuffix(id, "-broke"), charter.GetScope() == "broke":
				env.SignalWorkflow(ResultSignalName, &operantv1.OperantResult{From: id, Failed: "lease denied"})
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
	if len(child.args) != 3 || child.args[1].(*operantv1.Resume) != nil || !proto.Equal(child.args[2].(*operantv1.Origin), &operantv1.Origin{Delegator: fanID, Depth: 1}) {
		t.Errorf("child input %v, want a Charter, a nil Resume and Origin{%s, 1}", child.args, fanID)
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
	// delegatorGone is a delegator that has ended: a Message to it finds none.
	delegatorGone bool
	// tools, where set, is the definition's toolsets.
	tools []agent.Toolset
	// message, where set, is what messageAt sends in place of Alice's.
	message *operantv1.MessageInput
	// unreadable is a run whose Subs cannot be marshalled, which Status cannot answer.
	unreadable bool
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
}

func (c subsCase) run(t *testing.T) subsRun {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.SetStartTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
	signals := &signalsSent{}
	env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
	agents := agentmocks.NewMockAgentsActivities(t)
	agentv1.RegisterAgentsActivities(env, agents)
	sandboxv1.RegisterCommandsActivities(env, sandboxmocks.NewMockCommandsActivities(t))
	t.Setenv("MODEL_PROVIDERS", "")
	registerWorker(env)
	op := definition()
	if c.check != nil {
		op.Conclude = []testStage{{Gates: []testGate{Check("start", func(ctx workflow.Context, _ *testRound) error { return c.check(ctx) })}}}
	}
	if c.tools != nil {
		op.Agent.Tools = c.tools
	}
	Register(env, op)
	fakeWorker(env)
	if c.beforeSubs {
		env.OnGetVersion(subsChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	for _, r := range c.replies {
		agents.EXPECT().CallModel(mock.Anything, mock.Anything).Return(r, nil).Once()
	}
	var out subsRun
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
			env.SignalWorkflow(MessageSignalName, wake)
		}, c.messageAt)
	}
	if c.cancelAt > 0 {
		env.RegisterDelayedCallback(env.CancelWorkflow, c.cancelAt)
	}
	args := []any{charter(cmpOr(c.charter, charterJSON))}
	if c.origin != nil {
		args = append(args, nil, c.origin)
	}
	env.ExecuteWorkflow("Test", args...)
	signals.Wait()
	out.err, out.log, out.children, out.told = env.GetWorkflowError(), signals.log, signals.children, signals.told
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

// sent is the log's cancels, OperantResults and releases, in order.
func sent(log []string) []string {
	return slices.DeleteFunc(slices.Clone(log), func(l string) bool {
		return !strings.HasPrefix(l, "cancel ") && !strings.HasPrefix(l, ResultSignalName) && !strings.HasPrefix(l, sandboxv1.LeaseReleaseSignalName)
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
		want := []string{"cancel Test-1/Worker-done", ResultSignalName + " to " + delegatorID, sandboxv1.LeaseReleaseSignalName + " to sandbox/sb-1"}
		if !slices.Equal(sent(got.log), want) {
			t.Errorf("sent %q, want %q", sent(got.log), want)
		}
		if s := got.status; s.GetDelegator() != delegatorID || !proto.Equal(s.GetResult(), finished("done")) || len(s.GetSubs().GetSubs()) != 3 || s.GetPhase() != operantv1.Phase_PHASE_ASLEEP {
			t.Errorf("GetStatus %v", s)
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
		got := subsCase{origin: origin, replies: []*agentv1.CallModelOutput{quitReply("first"), quitReply("second")}, messageAt: time.Hour}.run(t)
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
