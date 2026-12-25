// Package loop runs an Operant's Agent: its turns, and the tool calls each answers.
package loop

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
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
}

// NewAgent takes state as its own; sandbox is the lease's. scope is what a
// guard reads of a call; nil, the Agent takes no guard step.
func NewAgent(def agent.Def, state *pb.State, sandbox *sandboxv1.Handle, scope func(*agent.Session) agent.Scope) *Agent {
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
	return &Agent{state: state, def: def, tools: tools, session: session, scope: scope}
}

// Turn adds input as one user message, calls the model once, and answers
// each call in order. stop sees each call first: true makes it the stop,
// left unanswered and returned; an error is that call's error output.
// Calls after the stop answer "not run: a stop came first".
func (a *Agent) Turn(ctx workflow.Context, input []string, stop func(*pb.ToolCall) (bool, error)) (*pb.Message, *pb.ToolCall, error) {
	a.used = nil
	if len(input) > 0 {
		a.add(&pb.Message{Role: "user", Content: strings.Join(input, "\n\n")})
	}
	// On its Operant's own queue, whose worker serves CallModel (twf/deploy).
	out, err := pb.CallModel(ctx, &pb.CallModelInput{Provider: a.state.GetProvider(), Model: a.state.GetModel(), Context: a.state.GetContext(), Tools: a.state.GetTools()},
		pb.NewCallModelActivityOptions().WithTaskQueue(workflow.GetInfo(ctx).TaskQueueName))
	if err != nil {
		return nil, nil, err
	}
	reply := out.GetReply()
	a.used = out.GetUsage()
	a.add(reply)
	var stopped *pb.ToolCall
	for _, call := range reply.GetToolCalls() {
		if stopped != nil {
			a.Answer(refusal(call, "not run: a stop came first"))
			continue
		}
		isStop, err := stop(call)
		switch {
		case err != nil:
			a.Answer(refusal(call, err.Error()))
		case isStop:
			stopped = call
		case a.recorded(call.GetName()) == nil:
			a.Answer(refusal(call, fmt.Sprintf("unknown tool %q", call.GetName())))
		default:
			out, err := a.answer(ctx, call)
			if err != nil {
				return nil, nil, err
			}
			a.Answer(out)
		}
	}
	return reply, stopped, nil
}

// Answer adds one tool output: the stop's, once its Operant has judged it.
func (a *Agent) Answer(out *pb.ToolOutput) {
	a.add(&pb.Message{Role: "tool", ToolOutputs: []*pb.ToolOutput{out}})
}

// Interrupt answers each call of the last reply still unanswered with output.
func (a *Agent) Interrupt(output string) {
	messages := a.state.GetContext().GetMessages()
	answered := map[string]bool{}
	for i := len(messages) - 1; i >= 0 && messages[i].GetRole() == "tool"; i-- {
		for _, out := range messages[i].GetToolOutputs() {
			answered[out.GetToolCallId()] = true
		}
		messages = messages[:i]
	}
	if len(messages) == 0 {
		return
	}
	for _, call := range messages[len(messages)-1].GetToolCalls() {
		if !answered[call.GetId()] {
			a.Answer(refusal(call, output))
		}
	}
}

// Used is what the last turn's model call spent, nil where it failed, and
// kept where a call it answered failed after. The Agent never reads it.
func (a *Agent) Used() *pb.Usage {
	return a.used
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
// output.
func (a *Agent) answer(ctx workflow.Context, call *pb.ToolCall) (*pb.ToolOutput, error) {
	if call.GetName() == "skill" {
		return a.skill(ctx, call)
	}
	tool, ok := a.tools[call.GetName()]
	if !ok {
		return refusal(call, fmt.Sprintf("tool %s is no longer served", call.GetName())), nil
	}
	args, err := tool.Decode(call.GetInput())
	if err != nil {
		return refusal(call, err.Error()), nil
	}
	if a.scope != nil && a.recorded(call.GetName()).GetGuarded() {
		verdict, err := a.guard(ctx, call, args)
		if err != nil {
			return nil, err
		}
		if !verdict.GetAllowed() {
			return refusal(call, fmt.Sprintf("%s refused: %s", call.GetName(), verdict.GetReason())), nil
		}
	}
	out, err := tool.Call(ctx, a.session, args)
	var refused *temporal.ApplicationError
	if errors.As(err, &refused) && refused.NonRetryable() {
		return refusal(call, refused.Message()), nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.ToolOutput{ToolCallId: call.GetId(), Output: out.GetOutput(), Error: out.GetError(), Image: out.GetImage()}, nil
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
