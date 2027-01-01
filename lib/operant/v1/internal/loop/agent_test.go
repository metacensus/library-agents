package loop

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
	agentmocks "github.com/metacensus/library-agents/mocks/agent/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

// Two images read in one reply: the first is kept in the context, and counts
// against the second, which passes imageBudget and is refused. Once the first
// is in the transcript, it still counts against a third read.
func TestAgent_Turn_images(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	model := agentmocks.NewMockAgentsActivities(t)
	files := sandboxmocks.NewMockFilesActivities(t)
	pb.RegisterAgentsActivities(env, agent.Transcribed(model, transcript.New(transcript.NewMemory())))
	sandboxv1.RegisterFilesActivities(env, files)

	model.EXPECT().CallModel(mock.Anything, mock.Anything).Return(&pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", ToolCalls: []*pb.ToolCall{
		{Id: "c1", Name: "read", Input: `{"path":"a.png"}`},
		{Id: "c2", Name: "read", Input: `{"path":"b.png"}`},
	}}}, nil).Once()
	model.EXPECT().CallModel(mock.Anything, mock.Anything).Return(&pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", ToolCalls: []*pb.ToolCall{
		{Id: "c3", Name: "read", Input: `{"path":"b.png"}`},
	}}}, nil).Once()
	high := &sandboxv1.ImageLimits{LongEdge: 2576, VisualTokens: 4784}
	a := &sandboxv1.Image{MediaType: "image/png", Width: 2, Height: 1, Data: make([]byte, 300000)}
	files.EXPECT().Read(mock.Anything, mock.MatchedBy(func(in *sandboxv1.ReadInput) bool {
		return in.GetArgs().GetPath() == "a.png" && proto.Equal(in.GetImageLimits(), high)
	})).Return(&sandboxv1.ReadResult{Output: "[a]", Image: a}, nil).Once()
	files.EXPECT().Read(mock.Anything, mock.MatchedBy(func(in *sandboxv1.ReadInput) bool { return in.GetArgs().GetPath() == "b.png" })).
		Return(&sandboxv1.ReadResult{Output: "[b]", Image: &sandboxv1.Image{MediaType: "image/png", Data: make([]byte, 100000)}}, nil).Twice()

	def := agent.Def{Model: "claude-sonnet-5-5", Tools: []agent.Toolset{agent.FilesystemRead}}
	state := &pb.State{Model: def.Model, Tools: def.Offered()}
	var first []*pb.Message
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ag, err := NewAgent(ctx, def, state, &sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}, nil)
		if err != nil {
			return err
		}
		if _, _, err = ag.Turn(ctx, []string{"look"}, func(*pb.ToolCall) (bool, error) { return false, nil }); err != nil {
			return err
		}
		first = slices.Clone(state.GetContext().GetMessages())
		_, _, err = ag.Turn(ctx, nil, func(*pb.ToolCall) (bool, error) { return false, nil })
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	refused := "image budget exceeded: this context holds 400000 of 491520 base64 bytes of images and this one adds 133336; read the text with run instead (pdftotext for a PDF)"
	want := []*pb.ToolOutput{
		{ToolCallId: "c1", Output: "[a]", Image: &pb.Image{MediaType: "image/png", Width: 2, Height: 1, Data: a.GetData()}},
		{ToolCallId: "c2", Error: true, Output: refused},
	}
	if len(first) != 2 {
		t.Fatalf("the context holds %d messages after the first turn, want its 2 answers", len(first))
	}
	for i, w := range want {
		if got := first[i].GetToolOutputs()[0]; !proto.Equal(got, w) {
			t.Errorf("answer %d is %v, want %v", i+1, got, w)
		}
	}
	if got, w := state.GetContext().GetMessages(), (&pb.ToolOutput{ToolCallId: "c3", Error: true, Output: refused}); len(got) != 1 || !proto.Equal(got[0].GetToolOutputs()[0], w) {
		t.Errorf("the second turn left %v, want %v", got, w)
	}
}

// A resolver that fails every attempt answers the call with its error, and the
// Agent reads it and goes on to the next turn.
func TestAgent_Turn_resolverFailure(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	model := agentmocks.NewMockAgentsActivities(t)
	resolvers := sandboxmocks.NewMockResolversActivities(t)
	pb.RegisterAgentsActivities(env, agent.Transcribed(model, transcript.New(transcript.NewMemory())))
	sandboxv1.RegisterResolversActivities(env, resolvers)

	model.EXPECT().CallModel(mock.Anything, mock.Anything).Return(&pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", ToolCalls: []*pb.ToolCall{
		{Id: "c1", Name: "fetch", Input: `{"ref":"rows/2026","path":"/workspace/in.csv"}`},
	}}}, nil).Once()
	model.EXPECT().CallModel(mock.Anything, mock.Anything).Return(&pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", Content: "done"}}, nil).Once()
	resolvers.EXPECT().Resolve(mock.Anything, mock.Anything).Return(nil, errors.New("store unreachable")).Times(3)

	def := agent.Def{Model: "claude-sonnet-5-5", Tools: []agent.Toolset{agent.Data("")}}
	state := &pb.State{Model: def.Model, Tools: def.Offered()}
	var first []*pb.Message
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ag, err := NewAgent(ctx, def, state, &sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}, nil)
		if err != nil {
			return err
		}
		if _, _, err = ag.Turn(ctx, []string{"fetch it"}, func(*pb.ToolCall) (bool, error) { return false, nil }); err != nil {
			return err
		}
		first = slices.Clone(state.GetContext().GetMessages())
		_, _, err = ag.Turn(ctx, nil, func(*pb.ToolCall) (bool, error) { return false, nil })
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	want := &pb.ToolOutput{ToolCallId: "c1", Error: true, Output: "the fetch call was refused"}
	if len(first) != 1 || !proto.Equal(first[0].GetToolOutputs()[0], want) {
		t.Errorf("the model read %v, want %v", first, want)
	}
}

// The call's usage goes to the workflow, never into anything the Agent
// receives: not its context, its tool results or its tools.
func TestAgent_Turn_usageStaysOutOfContext(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	model := agentmocks.NewMockAgentsActivities(t)
	files := sandboxmocks.NewMockFilesActivities(t)
	pb.RegisterAgentsActivities(env, model)
	sandboxv1.RegisterFilesActivities(env, files)

	reply := &pb.Message{Role: "assistant", ToolCalls: []*pb.ToolCall{{Id: "c1", Name: "read", Input: `{"path":"a.txt"}`}}}
	model.EXPECT().CallModel(mock.Anything, mock.Anything).Return(&pb.CallModelOutput{
		Reply: reply, Usage: &pb.Usage{InputTokens: 987651, CacheCreationInputTokens: 987652, CacheReadInputTokens: 987653, OutputTokens: 987654},
	}, nil).Once()
	files.EXPECT().Read(mock.Anything, mock.Anything).Return(&sandboxv1.ReadResult{Output: "[a]"}, nil).Once()

	def := agent.Def{Model: "claude-sonnet-5-5", Tools: []agent.Toolset{agent.FilesystemRead}}
	state := &pb.State{Model: def.Model, Tools: def.Offered()}
	offered := proto.Clone(state.GetTools())
	var used *pb.Usage
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ag, err := NewAgent(ctx, def, state, &sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}, nil)
		if err != nil {
			return err
		}
		_, _, err = ag.Turn(ctx, []string{"hi"}, func(*pb.ToolCall) (bool, error) { return false, nil })
		used = ag.Used()
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	messages := state.GetContext().GetMessages()
	if len(messages) != 1 || !proto.Equal(state.GetReply(), reply) {
		t.Fatalf("the context is %v and the reply %v, want the tool's answer and the reply apart", messages, state.GetReply())
	}
	if got, want := messages[0].GetToolOutputs(), []*pb.ToolOutput{{ToolCallId: "c1", Output: "[a]"}}; len(got) != 1 || !proto.Equal(got[0], want[0]) {
		t.Errorf("the tool result is %v, want %v", got, want)
	}
	if want := (&pb.Usage{InputTokens: 987651, CacheCreationInputTokens: 987652, CacheReadInputTokens: 987653, OutputTokens: 987654}); !proto.Equal(used, want) {
		t.Errorf("Used is %v, want %v", used, want)
	}
	if !proto.Equal(state.GetTools(), offered) {
		t.Error("the tools changed")
	}
	if rendered := prototext.Format(state); strings.Contains(rendered, "98765") {
		t.Errorf("a usage figure reached the Agent's state: %s", rendered)
	}
}

// Interrupt tells answered of each call it answers, as not run, with its
// arguments as the running definition decodes them.
func TestAgent_Interrupt_tells(t *testing.T) {
	def := agent.Def{Tools: []agent.Toolset{agent.Command}}
	state := &pb.State{
		Reply:   &pb.Message{Role: "assistant", ToolCalls: []*pb.ToolCall{{Id: "c1", Name: "run", Input: `{"command":"ls"}`}, {Id: "c2", Name: "run", Input: `{"command":"make"}`}}},
		Context: &pb.Context{Messages: []*pb.Message{{Role: "tool", ToolOutputs: []*pb.ToolOutput{{ToolCallId: "c1", Output: "README.md"}}}}},
	}
	a := &Agent{state: state, tools: map[string]agent.Tool{}}
	for _, tool := range def.Tools[0].Tools {
		a.tools[tool.Name] = tool
	}
	type told struct {
		id   string
		args proto.Message
		ran  bool
		out  *pb.ToolOutput
	}
	var got []told
	a.OnAnswer(func(_ workflow.Context, call *pb.ToolCall, args proto.Message, ran bool, out *pb.ToolOutput) error {
		got = append(got, told{call.GetId(), args, ran, out})
		return nil
	})
	if err := a.Interrupt(nil, "not run: the sandbox closed"); err != nil {
		t.Fatal(err)
	}
	want := told{"c2", &sandboxv1.RunArgs{Command: "make"}, false, &pb.ToolOutput{ToolCallId: "c2", Output: "not run: the sandbox closed", Error: true}}
	if len(got) != 1 || got[0].id != want.id || !proto.Equal(got[0].args, want.args) || got[0].ran || !proto.Equal(got[0].out, want.out) {
		t.Errorf("told %v, want %v", got, want)
	}
}
