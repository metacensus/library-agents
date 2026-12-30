package agent

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

func equals[T proto.Message](want T) any {
	return mock.MatchedBy(func(got T) bool { return proto.Equal(got, want) })
}

// ranOn fails t unless the activity runs on queue.
func ranOn[In any](t *testing.T, queue string) func(context.Context, In) {
	return func(ctx context.Context, _ In) {
		if got := activity.GetInfo(ctx).TaskQueue; got != queue {
			t.Errorf("ran on %q, want %q", got, queue)
		}
	}
}

// Command and Filesystem share the working directory, and Command follows
// each process by its cursor, through one Session.
func TestToolsets_Session(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	commands := sandboxmocks.NewMockCommandsActivities(t)
	files := sandboxmocks.NewMockFilesActivities(t)
	sandboxv1.RegisterCommandsActivities(env, commands)
	sandboxv1.RegisterFilesActivities(env, files)

	commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cd lib && make"}})).Run(ranOn[*sandboxv1.RunInput](t, "sandbox-sb-1")).
		Return(&sandboxv1.RunResult{Process: "p1", Cwd: "/work/lib", Cursor: 4, Output: "building"}, nil).Once()
	commands.EXPECT().Output(mock.Anything, equals(&sandboxv1.OutputInput{Args: &sandboxv1.OutputArgs{Process: "p1"}, Since: 4})).Run(ranOn[*sandboxv1.OutputInput](t, "sandbox-sb-1")).
		Return(&sandboxv1.OutputResult{Cursor: 9, Output: "built"}, nil).Once()
	commands.EXPECT().Send(mock.Anything, equals(&sandboxv1.SendInput{Args: &sandboxv1.SendArgs{Process: "p1", Input: "y"}, Since: 9})).Run(ranOn[*sandboxv1.SendInput](t, "sandbox-sb-1")).
		Return(&sandboxv1.OutputResult{Cursor: 12, Output: "sent"}, nil).Once()
	files.EXPECT().Read(mock.Anything, equals(&sandboxv1.ReadInput{Args: &sandboxv1.ReadArgs{Path: "a.go"}, Cwd: "/work/lib", ImageLimits: imageLimits("", "")})).Run(ranOn[*sandboxv1.ReadInput](t, "sandbox-sb-1")).
		Return(&sandboxv1.ReadResult{Output: "package a"}, nil).Once()
	commands.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "cd .."}, Cwd: "/work/lib"})).Run(ranOn[*sandboxv1.RunInput](t, "sandbox-sb-1")).
		Return(&sandboxv1.RunResult{Process: "p2", Cwd: "/work", Cursor: 2, Output: "done"}, nil).Once()

	calls := []struct{ tool, input, want string }{
		{"run", `{"command": "cd lib && make"}`, "building"},
		{"output", `{"process": "p1"}`, "built"},
		{"send", `{"process": "p1", "input": "y"}`, "sent"},
		{"read", `{"path": "a.go"}`, "package a"},
		{"run", `{"command": "cd .."}`, "done"},
	}
	state := map[string]*anypb.Any{}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		s := NewSession(&sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}, state)
		for _, c := range calls {
			tool := libraryTool(t, c.tool)
			args, err := tool.Decode(c.input)
			if err != nil {
				return err
			}
			out, err := tool.Call(ctx, s, args)
			if err != nil {
				return err
			}
			if out.GetOutput() != c.want {
				t.Errorf("%s answered %q, want %q", c.tool, out.GetOutput(), c.want)
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	s := NewSession(nil, state)
	var cwd agentv1.WorkingDirectory
	var cursors agentv1.Cursors
	if err := s.Load(CwdKey, &cwd); err != nil || cwd.GetPath() != "/work" {
		t.Errorf("the working directory is %q, %v; want /work", cwd.GetPath(), err)
	}
	if want := (&agentv1.Cursors{Cursors: map[string]int64{"p1": 12, "p2": 2}}); s.Load("command", &cursors) != nil || !proto.Equal(&cursors, want) {
		t.Errorf("the cursors are %v, want %v", &cursors, want)
	}
}
