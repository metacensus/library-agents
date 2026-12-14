package agent

import (
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/emptypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// Command runs processes in the sandbox (spec/sandbox/v1/command-toolset.md).
var Command = load(commandName, map[string]bound{
	"run":       bind(run, "command"),
	"output":    bind(output, "process"),
	"send":      bind(send, "process"),
	"stop":      bind(stop, "process"),
	"processes": bind(processes),
})

// commandName is Command's name, and the key of its cursors.
const commandName = "command"

func run(ctx workflow.Context, s *Session, args *sandboxv1.RunArgs) (*agentv1.ToolOutput, error) {
	cwd, err := workingDirectory(s)
	if err != nil {
		return nil, err
	}
	c, err := cursors(s)
	if err != nil {
		return nil, err
	}
	r, err := sandboxv1.Run(ctx, &sandboxv1.RunInput{Args: args, Cwd: cwd}, sandboxv1.NewRunActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	if err != nil {
		return nil, err
	}
	if err := s.Save(CwdKey, &agentv1.WorkingDirectory{Path: r.GetCwd()}); err != nil {
		return nil, err
	}
	c.Cursors[r.GetProcess()] = r.GetCursor()
	return &agentv1.ToolOutput{Output: r.GetOutput()}, s.Save(commandName, c)
}

func output(ctx workflow.Context, s *Session, args *sandboxv1.OutputArgs) (*agentv1.ToolOutput, error) {
	c, err := cursors(s)
	if err != nil {
		return nil, err
	}
	r, err := sandboxv1.Output(ctx, &sandboxv1.OutputInput{Args: args, Since: c.Cursors[args.GetProcess()]}, sandboxv1.NewOutputActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	if err != nil {
		return nil, err
	}
	c.Cursors[args.GetProcess()] = r.GetCursor()
	return &agentv1.ToolOutput{Output: r.GetOutput()}, s.Save(commandName, c)
}

func send(ctx workflow.Context, s *Session, args *sandboxv1.SendArgs) (*agentv1.ToolOutput, error) {
	c, err := cursors(s)
	if err != nil {
		return nil, err
	}
	r, err := sandboxv1.Send(ctx, &sandboxv1.SendInput{Args: args, Since: c.Cursors[args.GetProcess()]}, sandboxv1.NewSendActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	if err != nil {
		return nil, err
	}
	c.Cursors[args.GetProcess()] = r.GetCursor()
	return &agentv1.ToolOutput{Output: r.GetOutput()}, s.Save(commandName, c)
}

func stop(ctx workflow.Context, s *Session, args *sandboxv1.StopArgs) (*agentv1.ToolOutput, error) {
	r, err := sandboxv1.Stop(ctx, args, sandboxv1.NewStopActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	return &agentv1.ToolOutput{Output: r.GetOutput()}, err
}

func processes(ctx workflow.Context, s *Session, _ *emptypb.Empty) (*agentv1.ToolOutput, error) {
	r, err := sandboxv1.Processes(ctx, sandboxv1.NewProcessesActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	return &agentv1.ToolOutput{Output: r.GetOutput()}, err
}

// cursors loads Command's cursors, keyed by process.
func cursors(s *Session) (*agentv1.Cursors, error) {
	c := &agentv1.Cursors{}
	if err := s.Load(commandName, c); err != nil {
		return nil, err
	}
	if c.Cursors == nil {
		c.Cursors = map[string]int64{}
	}
	return c, nil
}
