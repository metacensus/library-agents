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

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// Agent is one unbroken LLM context, an object inside its Operant's workflow.
// It reaches its sandbox's queue and the model; the lease, the inbox and
// the gates are its Operant's.
type Agent struct {
	state *pb.State
	def   agent.Def
	queue string
}

// NewAgent takes state as its own; queue is the lease's task queue.
func NewAgent(def agent.Def, state *pb.State, queue string) *Agent {
	if state.Context == nil {
		state.Context = &pb.Context{}
	}
	if state.Cursors == nil {
		state.Cursors = map[string]int64{}
	}
	return &Agent{state: state, def: def, queue: queue}
}

// Turn adds input as one user message, calls the model once, and answers
// each call in order. stop sees each call first: true makes it the stop,
// left unanswered and returned; an error is that call's error output.
// Calls after the stop answer "not run: a stop came first".
func (a *Agent) Turn(ctx workflow.Context, input []string, stop func(*pb.ToolCall) (bool, error)) (*pb.Message, *pb.ToolCall, error) {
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
		case !slices.ContainsFunc(a.state.GetTools().GetTools(), func(t *pb.Tool) bool { return t.GetName() == call.GetName() }):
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

func (a *Agent) State() *pb.State {
	return a.state
}

func (a *Agent) add(m *pb.Message) {
	a.state.Context.Messages = append(a.state.Context.Messages, m)
}

func refusal(call *pb.ToolCall, output string) *pb.ToolOutput {
	return &pb.ToolOutput{ToolCallId: call.GetId(), Output: output, Error: true}
}

// answer runs one call: a skill from the definition, anything else in the
// sandbox. A non-retryable failure is the call's error output.
func (a *Agent) answer(ctx workflow.Context, call *pb.ToolCall) (*pb.ToolOutput, error) {
	if call.GetName() == "skill" {
		return a.skill(ctx, call)
	}
	args, err := decode(call)
	if err != nil {
		return refusal(call, err.Error()), nil
	}
	output, err := a.command(ctx, args)
	var refused *temporal.ApplicationError
	if errors.As(err, &refused) && refused.NonRetryable() {
		return refusal(call, refused.Message()), nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.ToolOutput{ToolCallId: call.GetId(), Output: output}, nil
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

func (a *Agent) command(ctx workflow.Context, args proto.Message) (string, error) {
	queue, cursors := a.queue, a.state.Cursors
	switch args := args.(type) {
	case *sandboxv1.RunArgs:
		r, err := sandboxv1.Run(ctx, &sandboxv1.RunInput{Args: args, Cwd: a.state.Cwd}, sandboxv1.NewRunActivityOptions().WithTaskQueue(queue))
		if err != nil {
			return "", err
		}
		a.state.Cwd, cursors[r.GetProcess()] = r.GetCwd(), r.GetCursor()
		return r.GetOutput(), nil
	case *sandboxv1.OutputArgs:
		r, err := sandboxv1.Output(ctx, &sandboxv1.OutputInput{Args: args, Since: cursors[args.GetProcess()]}, sandboxv1.NewOutputActivityOptions().WithTaskQueue(queue))
		if err != nil {
			return "", err
		}
		cursors[args.GetProcess()] = r.GetCursor()
		return r.GetOutput(), nil
	case *sandboxv1.SendArgs:
		r, err := sandboxv1.Send(ctx, &sandboxv1.SendInput{Args: args, Since: cursors[args.GetProcess()]}, sandboxv1.NewSendActivityOptions().WithTaskQueue(queue))
		if err != nil {
			return "", err
		}
		cursors[args.GetProcess()] = r.GetCursor()
		return r.GetOutput(), nil
	case *sandboxv1.StopArgs:
		r, err := sandboxv1.Stop(ctx, args, sandboxv1.NewStopActivityOptions().WithTaskQueue(queue))
		return r.GetOutput(), err
	case *sandboxv1.ReadArgs:
		r, err := sandboxv1.Read(ctx, &sandboxv1.ReadInput{Args: args, Cwd: a.state.Cwd}, sandboxv1.NewReadActivityOptions().WithTaskQueue(queue))
		return r.GetOutput(), err
	case *sandboxv1.ListArgs:
		r, err := sandboxv1.List(ctx, &sandboxv1.ListInput{Args: args, Cwd: a.state.Cwd}, sandboxv1.NewListActivityOptions().WithTaskQueue(queue))
		return r.GetOutput(), err
	case *sandboxv1.SearchArgs:
		r, err := sandboxv1.Search(ctx, &sandboxv1.SearchInput{Args: args, Cwd: a.state.Cwd}, sandboxv1.NewSearchActivityOptions().WithTaskQueue(queue))
		return r.GetOutput(), err
	case *sandboxv1.WriteArgs:
		r, err := sandboxv1.Write(ctx, &sandboxv1.WriteInput{Args: args, Cwd: a.state.Cwd}, sandboxv1.NewWriteActivityOptions().WithTaskQueue(queue))
		return r.GetOutput(), err
	case *sandboxv1.EditArgs:
		r, err := sandboxv1.Edit(ctx, &sandboxv1.EditInput{Args: args, Cwd: a.state.Cwd}, sandboxv1.NewEditActivityOptions().WithTaskQueue(queue))
		return r.GetOutput(), err
	default:
		r, err := sandboxv1.Processes(ctx, sandboxv1.NewProcessesActivityOptions().WithTaskQueue(queue))
		return r.GetOutput(), err
	}
}
