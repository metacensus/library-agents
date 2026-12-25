package loop

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	agentmocks "github.com/metacensus/library-agents/mocks/agent/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

// Two images read in one reply: the first is kept in the context, and counts
// against the second, which passes imageBudget and is refused.
func TestAgent_Turn_images(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	model := agentmocks.NewMockAgentsActivities(t)
	files := sandboxmocks.NewMockFilesActivities(t)
	pb.RegisterAgentsActivities(env, model)
	sandboxv1.RegisterFilesActivities(env, files)

	model.EXPECT().CallModel(mock.Anything, mock.Anything).Return(&pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", ToolCalls: []*pb.ToolCall{
		{Id: "c1", Name: "read", Input: `{"path":"a.png"}`},
		{Id: "c2", Name: "read", Input: `{"path":"b.png"}`},
	}}}, nil).Once()
	high := &sandboxv1.ImageLimits{LongEdge: 2576, VisualTokens: 4784}
	a := &sandboxv1.Image{MediaType: "image/png", Width: 2, Height: 1, Data: make([]byte, 300000)}
	files.EXPECT().Read(mock.Anything, mock.MatchedBy(func(in *sandboxv1.ReadInput) bool {
		return in.GetArgs().GetPath() == "a.png" && proto.Equal(in.GetImageLimits(), high)
	})).Return(&sandboxv1.ReadResult{Output: "[a]", Image: a}, nil).Once()
	files.EXPECT().Read(mock.Anything, mock.MatchedBy(func(in *sandboxv1.ReadInput) bool { return in.GetArgs().GetPath() == "b.png" })).
		Return(&sandboxv1.ReadResult{Output: "[b]", Image: &sandboxv1.Image{MediaType: "image/png", Data: make([]byte, 100000)}}, nil).Once()

	def := agent.Def{Model: "claude-sonnet-5-5", Tools: []agent.Toolset{agent.FilesystemRead}}
	state := &pb.State{Model: def.Model, Tools: def.Offered()}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ag := NewAgent(def, state, &sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}, nil)
		_, _, err := ag.Turn(ctx, []string{"look"}, func(*pb.ToolCall) (bool, error) { return false, nil })
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	messages := state.GetContext().GetMessages()
	want := []*pb.ToolOutput{
		{ToolCallId: "c1", Output: "[a]", Image: &pb.Image{MediaType: "image/png", Width: 2, Height: 1, Data: a.GetData()}},
		{ToolCallId: "c2", Error: true, Output: "image budget exceeded: this context holds 400000 of 491520 base64 bytes of images and this one adds 133336; read the text with run instead (pdftotext for a PDF)"},
	}
	if len(messages) != 4 {
		t.Fatalf("the context holds %d messages, want 4", len(messages))
	}
	for i, w := range want {
		if got := messages[2+i].GetToolOutputs()[0]; !proto.Equal(got, w) {
			t.Errorf("answer %d is %v, want %v", i+1, got, w)
		}
	}
}

// The call's usage goes to the workflow, never into the Agent's context.
func TestAgent_Turn_usageStaysOutOfContext(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	model := agentmocks.NewMockAgentsActivities(t)
	pb.RegisterAgentsActivities(env, model)
	reply := &pb.Message{Role: "assistant", Content: "done"}
	model.EXPECT().CallModel(mock.Anything, mock.Anything).Return(&pb.CallModelOutput{
		Reply: reply, Usage: &pb.Usage{InputTokens: 1840, CacheReadInputTokens: 12288, OutputTokens: 212},
	}, nil).Once()

	state := &pb.State{Model: "claude-sonnet-5-5"}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ag := NewAgent(agent.Def{Model: state.Model}, state, &sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}, nil)
		_, _, err := ag.Turn(ctx, []string{"hi"}, func(*pb.ToolCall) (bool, error) { return false, nil })
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	messages := state.GetContext().GetMessages()
	if len(messages) != 2 || !proto.Equal(messages[1], reply) {
		t.Fatalf("the context is %v, want the input and the reply alone", messages)
	}
}
