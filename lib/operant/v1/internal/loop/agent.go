// Package loop runs an Operant's Agent: its turns, and the tool calls each answers.
package loop

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

const (
	// transcriptChange sends CallModel the transcript and the turn's increment
	// in place of the whole context.
	transcriptChange = "transcript-v1"
	// routeTimeoutChange sends CallModel the first route's timeout and sets
	// the call's window from it.
	routeTimeoutChange = "route-timeout-v1"
	// RouteMoveChange moves the run to its next recorded route when a model
	// call fails as Unavailable or SpendLimit.
	RouteMoveChange = "route-move-v1"
	// windowMargin is what the window holds beyond a route's timeout, so the
	// adapter's own cut, which fails as Unavailable, comes first.
	windowMargin = time.Minute
	// imagesKey is the Session key of the base64 bytes of the images the
	// transcript holds. Under operant/, it survives a new sandbox, as the
	// context does.
	imagesKey = "operant/images"
)

// Agent is one unbroken LLM context, an object inside its Operant's workflow.
// It reaches its sandbox's queue and the model; the lease, the inbox and
// the gates are its Operant's.
type Agent struct {
	state   *pb.State
	def     agent.Def
	tools   map[string]agent.Tool
	session *agent.Session
	scope   func(*agent.Session) agent.Scope
	// used is what the last turn's model call spent.
	used *pb.Usage
	// called is the last turn's model call as it answered: its served, usage
	// and the workflow time it took; nil where it failed.
	called *Called
	// transcribes holds from transcript-v1: CallModel takes the transcript
	// and the messages since its last call.
	transcribes bool
	// routeTimeouts holds from route-timeout-v1.
	routeTimeouts bool
	// routeMoves holds from route-move-v1.
	routeMoves bool
	answered   Answered
}

// Called is one model call that answered.
type Called struct {
	Served *pb.Served
	Usage  *pb.Usage
	// Took is the workflow time from the call's start to its answer.
	Took time.Duration
}

// Answered is told of each call the Agent's turns answer, and of each
// Interrupt answers, with its arguments as decoded, nil where they did not
// decode, whether it ran, and its output. It is not told of the stop's answer,
// which its Operant gives through Answer. It runs as workflow code over
// recorded state, and its error fails the turn.
type Answered func(ctx workflow.Context, call *pb.ToolCall, args proto.Message, ran bool, out *pb.ToolOutput) error

// NewAgent takes state as its own; sandbox is the lease's. scope is what a
// guard reads of a call; nil, the Agent takes no guard step. It reads
// transcript-v1 once per Agent, so the Operant's run and each reviewer read it.
func NewAgent(ctx workflow.Context, def agent.Def, state *pb.State, sandbox *sandboxv1.Handle, scope func(*agent.Session) agent.Scope) (*Agent, error) {
	if state.Context == nil {
		state.Context = &pb.Context{}
	}
	if state.Session == nil {
		state.Session = map[string]*anypb.Any{}
	}
	tools := map[string]agent.Tool{}
	for _, set := range def.Tools {
		for _, tool := range set.Tools {
			tools[tool.Name] = tool
		}
	}
	session := agent.NewSession(sandbox, state.Session)
	session.Provider, session.Model, session.Context = state.GetProvider(), state.GetModel(), state.Context
	images := &wrapperspb.Int64Value{}
	if held := state.Session[imagesKey]; held != nil {
		if err := held.UnmarshalTo(images); err != nil {
			return nil, err
		}
	}
	session.Transcribed = int(images.GetValue())
	transcribes := workflow.GetVersion(ctx, transcriptChange, workflow.DefaultVersion, 1) == 1
	routeTimeouts := workflow.GetVersion(ctx, routeTimeoutChange, workflow.DefaultVersion, 1) == 1
	routeMoves := workflow.GetVersion(ctx, RouteMoveChange, workflow.DefaultVersion, 1) == 1
	return &Agent{state: state, def: def, tools: tools, session: session, scope: scope, transcribes: transcribes, routeTimeouts: routeTimeouts, routeMoves: routeMoves}, nil
}

// OnAnswer tells answered of each call answered from now on.
func (a *Agent) OnAnswer(answered Answered) {
	a.answered = answered
}

// Turn adds input as one user message, calls the model once, and answers
// each call in order. stop sees each call first: true makes it the stop,
// left unanswered and returned; an error is that call's error output.
// Calls after the stop answer "not run: a stop came first".
func (a *Agent) Turn(ctx workflow.Context, input []string, stop func(*pb.ToolCall) (bool, error)) (*pb.Message, *pb.ToolCall, error) {
	a.used, a.called = nil, nil
	if len(input) > 0 {
		a.add(&pb.Message{Role: "user", Content: strings.Join(input, "\n\n")})
	}
	began := workflow.Now(ctx)
	out, err := a.call(ctx)
	if err != nil {
		return nil, nil, err
	}
	reply := out.GetReply()
	a.used = out.GetUsage()
	a.called = &Called{Served: out.GetServed(), Usage: out.GetUsage(), Took: workflow.Now(ctx).Sub(began)}
	var stopped *pb.ToolCall
	for _, call := range reply.GetToolCalls() {
		if stopped != nil {
			if err := a.refuse(ctx, call, a.decode(call), "not run: a stop came first"); err != nil {
				return nil, nil, err
			}
			continue
		}
		isStop, err := stop(call)
		switch {
		case err != nil:
			err = a.refuse(ctx, call, nil, err.Error())
		case isStop:
			stopped = call
		case a.recorded(call.GetName()) == nil:
			err = a.refuse(ctx, call, nil, fmt.Sprintf("unknown tool %q", call.GetName()))
		default:
			var got outcome
			if got, err = a.answer(ctx, call); err == nil {
				err = a.tell(ctx, call, got.args, got.ran, got.out)
			}
		}
		if err != nil {
			return nil, nil, err
		}
	}
	return reply, stopped, nil
}

// call calls the model on the run's current route. From route-move-v1 a call
// that fails as Unavailable or SpendLimit moves the run to its next route and
// calls again on it, until one answers or no route is left, when the failure
// is the turn's. A failed call leaves the transcript and the context as they
// were, so the next one sends the same prompt.
func (a *Agent) call(ctx workflow.Context) (*pb.CallModelOutput, error) {
	for {
		out, err := a.callOnce(ctx)
		if err == nil || !a.routeMoves || ctx.Err() != nil || !a.move(ctx, err) {
			return out, err
		}
	}
}

// move takes the run to the next route of its recorded choice that err, a
// failed call's, allows, recording the move, and reports whether it did. It
// reads the recorded choice and err and nothing else.
func (a *Agent) move(ctx workflow.Context, err error) bool {
	choice := a.state.GetModelChoice()
	cause := agent.MoveCauseOf(err)
	if cause == pb.MoveCause_MOVE_CAUSE_UNSPECIFIED {
		return false
	}
	to, ok := agent.NextRoute(choice, cause)
	if !ok {
		return false
	}
	route := choice.GetOrder()[to]
	choice.Moves = append(choice.Moves, &pb.Move{From: choice.GetCurrent(), To: uint32(to), Cause: cause})
	choice.Current = uint32(to)
	a.state.Provider, a.state.Model = route.GetProvider(), route.GetModel()
	a.session.Provider, a.session.Model = route.GetProvider(), route.GetModel()
	workflow.GetLogger(ctx).Warn("model call failed: the run moves to its next route", "job", choice.GetJob(), "from", choice.GetMoves()[len(choice.GetMoves())-1].GetFrom(), "to", to, "provider", route.GetProvider(), "model", route.GetModel(), "cause", cause.String())
	return true
}

// callOnce calls the model once. From transcript-v1 it sends the transcript and
// the context, the messages since the last call, then holds the reply apart
// and empties the context; before, it sends the whole context, and the reply
// joins it.
func (a *Agent) callOnce(ctx workflow.Context) (*pb.CallModelOutput, error) {
	// On its Operant's own queue, whose worker serves CallModel (twf/deploy).
	options := pb.NewCallModelActivityOptions().WithTaskQueue(workflow.GetInfo(ctx).TaskQueueName)
	in := &pb.CallModelInput{Provider: a.state.GetProvider(), Model: a.state.GetModel(), Tools: a.state.GetTools()}
	// The recorded choice's current route is the run's, the first until it moves.
	if route := agent.CurrentRoute(a.state.GetModelChoice()); route != nil {
		in.Effort, in.MaxOutput, in.Endpoint, in.Zdr = route.GetEffort(), route.GetMaxOutput(), route.GetEndpoint(), route.GetZdr()
		// From route-timeout-v1 the route's timeout bounds the call, and its window holds it with a margin.
		if timeout := route.GetTimeout(); a.routeTimeouts && timeout.IsValid() && timeout.AsDuration() > 0 {
			in.Timeout = timeout
			options = options.WithScheduleToCloseTimeout(timeout.AsDuration() + windowMargin)
		}
	}
	if !a.transcribes {
		in.Context = a.state.GetContext()
		out, err := pb.CallModel(ctx, in, options)
		if err == nil {
			a.add(out.GetReply())
		}
		return out, err
	}
	in.Transcript, in.Append = a.state.GetTranscript(), a.state.GetContext().GetMessages()
	if in.Transcript == nil {
		info := workflow.GetInfo(ctx)
		in.Transcript = transcript.FirstRef(info.WorkflowExecution.ID, info.FirstRunID)
	}
	out, err := pb.CallModel(ctx, in, options)
	if err != nil {
		return nil, err
	}
	if adds := agent.ImageBytes(a.state.GetContext()); adds > 0 {
		a.session.Transcribed += adds
		held := &anypb.Any{}
		if err := anypb.MarshalFrom(held, wrapperspb.Int64(int64(a.session.Transcribed)), proto.MarshalOptions{Deterministic: true}); err != nil {
			return nil, err
		}
		a.state.Session[imagesKey] = held
	}
	a.state.Transcript, a.state.Reply = out.GetTranscript(), out.GetReply()
	a.state.Context.Messages = nil
	return out, nil
}

// Answer adds one tool output: the stop's, once its Operant has judged it.
func (a *Agent) Answer(out *pb.ToolOutput) {
	a.add(&pb.Message{Role: "tool", ToolOutputs: []*pb.ToolOutput{out}})
}

// Interrupt answers each call of the last reply still unanswered with output.
// From the Agent's first transcribed call, the reply is held apart and every
// answer since is in the context; before it, both are in the context.
func (a *Agent) Interrupt(ctx workflow.Context, output string) error {
	messages := a.state.GetContext().GetMessages()
	if reply := a.state.GetReply(); reply != nil {
		answered := map[string]bool{}
		for _, m := range messages {
			for _, out := range m.GetToolOutputs() {
				answered[out.GetToolCallId()] = true
			}
		}
		return a.interrupt(ctx, reply.GetToolCalls(), answered, output)
	}
	answered := map[string]bool{}
	for i := len(messages) - 1; i >= 0 && messages[i].GetRole() == "tool"; i-- {
		for _, out := range messages[i].GetToolOutputs() {
			answered[out.GetToolCallId()] = true
		}
		messages = messages[:i]
	}
	if len(messages) == 0 {
		return nil
	}
	return a.interrupt(ctx, messages[len(messages)-1].GetToolCalls(), answered, output)
}

func (a *Agent) interrupt(ctx workflow.Context, calls []*pb.ToolCall, answered map[string]bool, output string) error {
	for _, call := range calls {
		if answered[call.GetId()] {
			continue
		}
		if err := a.refuse(ctx, call, a.decode(call), output); err != nil {
			return err
		}
	}
	return nil
}

// Used is what the last turn's model call spent, nil where it failed, and
// kept where a call it answered failed after. The Agent never reads it.
func (a *Agent) Used() *pb.Usage {
	return a.used
}

// Called is the last turn's model call, nil where it failed. Like Used, it is
// kept where a call the turn answered failed after.
func (a *Agent) Called() *Called {
	return a.called
}

func (a *Agent) State() *pb.State {
	return a.state
}

func (a *Agent) add(m *pb.Message) {
	a.state.Context.Messages = append(a.state.Context.Messages, m)
}

func refusal(call *pb.ToolCall, output string) *pb.ToolOutput {
	return &pb.ToolOutput{ToolCallId: call.GetId(), Output: output, Error: true}
}

// refuse answers call with output, as not run.
func (a *Agent) refuse(ctx workflow.Context, call *pb.ToolCall, args proto.Message, output string) error {
	return a.tell(ctx, call, args, false, refusal(call, output))
}

// tell adds out, then tells answered of it.
func (a *Agent) tell(ctx workflow.Context, call *pb.ToolCall, args proto.Message, ran bool, out *pb.ToolOutput) error {
	a.Answer(out)
	if a.answered == nil {
		return nil
	}
	return a.answered(ctx, call, args, ran, out)
}

// outcome is one call's answer, as answer gives it.
type outcome struct {
	args proto.Message
	ran  bool
	out  *pb.ToolOutput
}

// decode is call's input as the running definition decodes it, a skill's
// as JSON, or nil where none does.
func (a *Agent) decode(call *pb.ToolCall) proto.Message {
	if call.GetName() == "skill" {
		args := &structpb.Struct{}
		if protojson.Unmarshal([]byte(call.GetInput()), args) != nil {
			return nil
		}
		return args
	}
	tool, ok := a.tools[call.GetName()]
	if !ok {
		return nil
	}
	args, err := tool.Decode(call.GetInput())
	if err != nil {
		return nil
	}
	return args
}

// recorded is the tool of name the run recorded, or nil.
func (a *Agent) recorded(name string) *pb.Tool {
	tools := a.state.GetTools().GetTools()
	if i := slices.IndexFunc(tools, func(t *pb.Tool) bool { return t.GetName() == name }); i >= 0 {
		return tools[i]
	}
	return nil
}

// answer runs one recorded call: a skill from the definition, anything else
// through the running definition's Tool, once its guard allows it where the
// run recorded the tool guarded. A non-retryable failure is the call's error
// output, and the call ran.
func (a *Agent) answer(ctx workflow.Context, call *pb.ToolCall) (outcome, error) {
	if call.GetName() == "skill" {
		out, err := a.skill(ctx, call)
		return outcome{args: a.decode(call), ran: true, out: out}, err
	}
	tool, ok := a.tools[call.GetName()]
	if !ok {
		return outcome{out: refusal(call, fmt.Sprintf("tool %s is no longer served", call.GetName()))}, nil
	}
	args, err := tool.Decode(call.GetInput())
	if err != nil {
		return outcome{out: refusal(call, err.Error())}, nil
	}
	if a.scope != nil && a.recorded(call.GetName()).GetGuarded() {
		verdict, err := a.guard(ctx, call, args)
		if err != nil {
			return outcome{}, err
		}
		if !verdict.GetAllowed() {
			return outcome{args: args, out: refusal(call, fmt.Sprintf("%s refused: %s", call.GetName(), verdict.GetReason()))}, nil
		}
	}
	out, err := tool.Call(ctx, a.session, args)
	var refused *temporal.ApplicationError
	if errors.As(err, &refused) && refused.NonRetryable() {
		return outcome{args: args, ran: true, out: refusal(call, refused.Message())}, nil
	}
	if err != nil {
		return outcome{}, err
	}
	return outcome{args: args, ran: true, out: &pb.ToolOutput{ToolCallId: call.GetId(), Output: out.GetOutput(), Error: out.GetError(), Image: out.GetImage()}}, nil
}

// guard records the policy's Verdict on one decoded call, and keeps it in the
// State, so a rule edited later never changes it. A tool recorded guarded
// that no rule of the running definition names is refused.
func (a *Agent) guard(ctx workflow.Context, call *pb.ToolCall, args proto.Message) (*pb.Verdict, error) {
	var verdict *pb.Verdict
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		v := &pb.Verdict{CallId: call.GetId(), Tool: call.GetName(), Allowed: true}
		if !slices.ContainsFunc(a.def.Policy, func(r agent.Rule) bool { return r.Tool() == call.GetName() }) {
			v.Allowed, v.Reason = false, "its guard is no longer served"
			return v
		}
		if err := agent.Check(a.def.Policy, a.scope(a.session), call.GetName(), args); err != nil {
			v.Allowed, v.Reason = false, err.Error()
			if refused := (*temporal.ApplicationError)(nil); errors.As(err, &refused) {
				v.Reason = refused.Message()
			}
		}
		return v
	}).Get(&verdict)
	if err != nil {
		return nil, err
	}
	a.state.Verdicts = append(a.state.Verdicts, verdict)
	return verdict, nil
}

// skill records its answer, so a new build's skills never reach a run in flight.
func (a *Agent) skill(ctx workflow.Context, call *pb.ToolCall) (*pb.ToolOutput, error) {
	type loaded struct{ Output, Err string }
	var got loaded
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		output, err := a.def.LoadSkill(call.GetInput())
		if err != nil {
			return loaded{Err: err.Error()}
		}
		return loaded{Output: output}
	}).Get(&got)
	if err != nil {
		return nil, err
	}
	if got.Err != "" {
		return refusal(call, got.Err), nil
	}
	return &pb.ToolOutput{ToolCallId: call.GetId(), Output: got.Output}, nil
}
