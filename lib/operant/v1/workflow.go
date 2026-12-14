package operant

import (
	"fmt"
	"slices"
	"time"

	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/operant/v1/internal/loop"
)

const (
	// orchestratorID is the SandboxOrchestrator's fixed workflow id (sandbox.proto).
	orchestratorID = "sandboxes"
	// leaseWait outlasts the Sandbox's own creation caps, so a slow sandbox answers first.
	leaseWait = 15 * time.Minute
	// turnsPerRun bounds history before continue_as_new.
	turnsPerRun = 50
	// asleepPerRun bounds a sleeper's history, which grows by its renewals.
	asleepPerRun = 24 * time.Hour
	reminder     = "Stop by calling finish or quit."
	// toolsetsChange sends the Def's toolset names with the Request.
	toolsetsChange = "toolsets"
)

type run[C Charter, O proto.Message] struct {
	op      Operant[C, O]
	charter C
	me      *sandboxv1.Identity
	// sandboxID is set once assigned, so an end before the grant releases too.
	sandboxID string
	lease     *sandboxv1.Lease
	lost      error
	agent     *loop.Agent
	inbox     []string
	result    *operantv1.Result
	running   bool

	assign, grant, deny workflow.ReceiveChannel
	messages            workflow.ReceiveChannel
}

// workflow takes the Charter raw, as a person's file sends it: a run that
// cannot decode it fails, where a typed input would fail each workflow task.
func (op Operant[C, O]) workflow(ctx workflow.Context, charter converter.RawValue, resume *operantv1.Resume) error {
	r := &run[C, O]{
		op:       op,
		me:       &sandboxv1.Identity{WorkflowId: workflow.GetInfo(ctx).WorkflowExecution.ID},
		assign:   workflow.GetSignalChannel(ctx, sandboxv1.SandboxAssignSignalName),
		grant:    workflow.GetSignalChannel(ctx, sandboxv1.SandboxLeaseGrantSignalName),
		deny:     workflow.GetSignalChannel(ctx, sandboxv1.SandboxLeaseDenySignalName),
		messages: workflow.GetSignalChannel(ctx, MessageSignalName),
	}
	if err := workflow.SetQueryHandler(ctx, GetResultQueryName, func() (*operantv1.Result, error) { return r.result, nil }); err != nil {
		return err
	}

	err := r.run(ctx, charter, resume)
	if err != nil && r.lost != nil {
		err = r.lost
	}
	if r.sandboxID != "" && !workflow.IsContinueAsNewError(err) {
		// A sandbox that is gone holds nothing to release, and one that never
		// granted ignores it.
		release, _ := workflow.NewDisconnectedContext(ctx)
		_ = sandboxv1.LeaseReleaseExternal(release, sandboxWorkflowID(r.sandboxID), "", &sandboxv1.LeaseReleaseInput{Requester: r.me})
	}
	return err
}

func (r *run[C, O]) run(ctx workflow.Context, raw converter.RawValue, resume *operantv1.Resume) error {
	if err := converter.GetDefaultDataConverter().FromPayload(raw.Payload(), &r.charter); err != nil {
		return temporal.NewNonRetryableApplicationError(fmt.Sprintf("charter: %v", err), "BadCharter", nil)
	}
	if resume == nil {
		if err := r.start(ctx); err != nil {
			return err
		}
	} else {
		r.lease, r.inbox, r.result, r.running = resume.GetLease(), resume.GetInbox(), resume.GetResult(), resume.GetRunning()
		r.sandboxID = r.lease.GetSandboxId()
		r.agent = loop.NewAgent(r.op.Agent, resume.GetAgent(), r.handle)
	}

	ctx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	workflow.Go(ctx, func(ctx workflow.Context) {
		if err := r.keep(ctx); ctx.Err() == nil {
			r.lost = err
			cancel()
		}
	})

	if resume == nil && r.op.Prepare != nil {
		if err := r.op.Prepare(ctx, r.charter, r.handle()); err != nil {
			return err
		}
	}

	for {
		// Asleep until input is unread: no Operant completes in V0.
		if !r.running {
			woke, err := workflow.AwaitWithTimeout(ctx, asleepPerRun, func() bool { return len(r.inbox) > 0 || r.messages.Len() > 0 })
			if err != nil {
				return err
			}
			if !woke {
				return r.continueAsNew(ctx, raw)
			}
		}
		r.running = true
		stop, err := r.work(ctx, raw)
		if err != nil {
			return err
		}
		r.running = false

		// Quit is a judgment returned to the delegator, and skips the gates.
		if stop.quit != "" {
			r.result = &operantv1.Result{Quit: stop.quit}
			continue
		}
		failures, err := r.gates(ctx)
		if err != nil {
			return err
		}
		if len(failures) > 0 {
			r.inbox = append(r.inbox, failures...)
			continue
		}
		output := &anypb.Any{}
		if err := anypb.MarshalFrom(output, stop.output, proto.MarshalOptions{Deterministic: true}); err != nil {
			return err
		}
		// [] names none; nil keeps the last Result's.
		artifacts := stop.artifacts
		if artifacts == nil {
			artifacts = r.result.GetArtifacts()
		}
		// LeftOut is the judge's, so empty until one runs.
		r.result = &operantv1.Result{Output: output, Artifacts: artifacts}
	}
}

// start renders the brief before any sandbox, so a Charter its template
// rejects costs none, then leases a new sandbox and records the Agent.
func (r *run[C, O]) start(ctx workflow.Context) error {
	def := r.op.Agent
	type rendered struct{ Text, Err string }
	var brief rendered
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		text, err := def.Prompt.Render(r.charter)
		if err != nil {
			return rendered{Err: err.Error()}
		}
		return rendered{Text: text}
	}).Get(&brief)
	if err != nil {
		return err
	}
	if brief.Err != "" {
		return temporal.NewNonRetryableApplicationError("charter: "+brief.Err, "BadCharter", nil)
	}

	deadline := workflow.Now(ctx).Add(leaseWait)
	request := &sandboxv1.RequestInput{Requester: r.me, TypeName: def.Sandbox}
	// Under a change, so a run recorded before it replays without the toolsets.
	if workflow.GetVersion(ctx, toolsetsChange, workflow.DefaultVersion, 1) > workflow.DefaultVersion {
		// Recorded once, so the Request a replay sends is the one first sent.
		err = workflow.SideEffect(ctx, func(workflow.Context) any { return def.ToolsetNames() }).Get(&request.Toolsets)
		if err != nil {
			return err
		}
	}
	if err := sandboxv1.RequestExternal(ctx, orchestratorID, "", request); err != nil {
		return err
	}
	err = r.await(ctx, r.assign, deadline, "no sandbox assigned", func(c workflow.ReceiveChannel) {
		var in *sandboxv1.SandboxAssignInput
		c.ReceiveAsync(&in)
		r.sandboxID = in.GetSandboxId()
	})
	if err != nil {
		return err
	}
	if err := r.requestLease(ctx, r.sandboxID, sandboxv1.Mode_MODE_UNSPECIFIED); err != nil {
		return err
	}
	if err := r.await(ctx, r.grant, deadline, "no answer to the lease request", r.granted); err != nil {
		return err
	}

	// Recorded once, so a new definition never reaches a run in flight.
	var state *agentv1.State
	err = workflow.SideEffect(ctx, func(workflow.Context) any {
		return &agentv1.State{
			Model:   def.Model,
			Tools:   &agentv1.Tools{Tools: append(def.Offered().GetTools(), stopTools[O]()...)},
			Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: def.Prompt.Fixed}}},
		}
	}).Get(&state)
	if err != nil {
		return err
	}
	r.agent = loop.NewAgent(def, state, r.handle)
	r.inbox = []string{brief.Text}
	return nil
}

// work runs the Agent's turns until it stops, or continues as new past the
// turn bound.
func (r *run[C, O]) work(ctx workflow.Context, raw converter.RawValue) (*stop[O], error) {
	var input []string
	for turns := 1; ; turns++ {
		r.read()
		input, r.inbox = append(input, r.inbox...), nil
		reply, call, err := r.agent.Turn(ctx, input, func(call *agentv1.ToolCall) (bool, error) {
			s, err := decodeStop[O](call)
			return s != nil, err
		})
		if err != nil {
			return nil, err
		}
		input = nil
		if len(reply.GetToolCalls()) == 0 {
			input = []string{reminder}
		}
		if call != nil {
			r.read()
			if len(r.inbox) == 0 {
				r.agent.Answer(&agentv1.ToolOutput{ToolCallId: call.GetId(), Output: "{}"})
				return decodeStop[O](call)
			}
			r.agent.Answer(&agentv1.ToolOutput{ToolCallId: call.GetId(), Output: "input arrived: read it, then stop again", Error: true})
		}
		if turns >= turnsPerRun {
			// Compaction of context happens here, later. Pending input waits
			// in the inbox, so the next run's first call ends on it.
			r.inbox = append(input, r.inbox...)
			return nil, r.continueAsNew(ctx, raw)
		}
	}
}

// gates runs every gate at once, and answers each failure's feedback.
func (r *run[C, O]) gates(ctx workflow.Context) ([]string, error) {
	feedback := make([]string, len(r.op.Gates))
	var failed error
	wg := workflow.NewWaitGroup(ctx)
	for i, g := range r.op.Gates {
		wg.Add(1)
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer wg.Done()
			var err error
			if feedback[i], err = g.run(ctx, r.charter, r.handle()); err != nil && failed == nil {
				failed = err
			}
		})
	}
	wg.Wait(ctx)
	if failed != nil {
		return nil, failed
	}
	return slices.DeleteFunc(feedback, func(f string) bool { return f == "" }), nil
}

func (r *run[C, O]) handle() *sandboxv1.Handle {
	return &sandboxv1.Handle{SandboxId: r.lease.GetSandboxId(), TaskQueue: r.lease.GetTaskQueue()}
}

// read moves each pending Message into the inbox where the workflow decides
// on it, so one that lands beside an activity's result is never late.
func (r *run[C, O]) read() {
	var in *operantv1.MessageInput
	for r.messages.ReceiveAsync(&in) {
		r.inbox = append(r.inbox, fmt.Sprintf("Message from %s:\n%s", in.GetFrom(), in.GetText()))
	}
}

// continueAsNew reads pending messages first, or they are dropped. A grant
// in flight is dropped: the next run's renewal is due at once.
func (r *run[C, O]) continueAsNew(ctx workflow.Context, raw converter.RawValue) error {
	r.read()
	// Raw too: the SDK sends only the raw values of arguments that mix both.
	resume, err := converter.GetDefaultDataConverter().ToPayload(&operantv1.Resume{
		Agent: r.agent.State(), Inbox: r.inbox, Lease: r.lease, Result: r.result, Running: r.running,
	})
	if err != nil {
		return err
	}
	return workflow.NewContinueAsNewError(ctx, r.op.Name, raw, converter.NewRawValue(resume))
}

func (r *run[C, O]) keep(ctx workflow.Context) error {
	for {
		renewBefore := r.lease.GetRenewBefore().AsDuration()
		if err := workflow.Sleep(ctx, r.lease.GetExpiry().AsTime().Add(-renewBefore).Sub(workflow.Now(ctx))); err != nil {
			return err
		}
		if err := r.requestLease(ctx, r.lease.GetSandboxId(), r.lease.GetMode()); err != nil {
			return err
		}
		if err := r.await(ctx, r.grant, workflow.Now(ctx).Add(renewBefore), "no answer to the lease request", r.granted); err != nil {
			return err
		}
	}
}

func (r *run[C, O]) requestLease(ctx workflow.Context, sandboxID string, mode sandboxv1.Mode) error {
	return sandboxv1.LeaseRequestExternal(ctx, sandboxWorkflowID(sandboxID), "", &sandboxv1.LeaseRequestInput{Requester: r.me, Mode: mode})
}

// await hands answered the channel once ch holds the sandbox's answer: a deny,
// or none by deadline, fails.
func (r *run[C, O]) await(ctx workflow.Context, ch workflow.ReceiveChannel, deadline time.Time, waited string, answered func(workflow.ReceiveChannel)) error {
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	defer cancelTimer()
	var err error
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) { answered(c) })
	sel.AddReceive(r.deny, func(c workflow.ReceiveChannel, _ bool) {
		var in *sandboxv1.SandboxLeaseDenyInput
		c.ReceiveAsync(&in)
		err = temporal.NewNonRetryableApplicationError("sandbox lease denied: "+in.GetReason(), "SandboxLeaseDenied", nil)
	})
	sel.AddFuture(workflow.NewTimer(timerCtx, deadline.Sub(workflow.Now(ctx))), func(f workflow.Future) {
		// A cancelled run's timer answers its cancellation.
		if err = f.Get(ctx, nil); err == nil {
			err = temporal.NewNonRetryableApplicationError("sandbox lease timed out: "+waited, "SandboxLeaseTimeout", nil)
		}
	})
	sel.Select(ctx)
	return err
}

func (r *run[C, O]) granted(c workflow.ReceiveChannel) {
	var in *sandboxv1.SandboxLeaseGrantInput
	c.ReceiveAsync(&in)
	r.lease = in.GetLease()
}

// sandboxWorkflowID is the Sandbox workflow's id (sandbox.proto).
func sandboxWorkflowID(sandboxID string) string {
	return "sandbox/" + sandboxID
}
