package loop

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/toolset"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

// scripted is a provider that reads one file a turn, and keeps each whole
// context it is sent.
type scripted struct {
	mu   sync.Mutex
	sent []*pb.Context
}

func (s *scripted) CallModel(_ context.Context, in *pb.CallModelInput) (*pb.CallModelOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, proto.CloneOf(in.GetContext()))
	return &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", ToolCalls: []*pb.ToolCall{{Id: fmt.Sprintf("c%02d", len(s.sent)), Name: "read", Input: `{"path":"a.txt"}`}}}}, nil
}

// recording keeps each CallModelInput the workflow sends, as its history does.
type recording struct {
	pb.AgentsActivities
	mu   sync.Mutex
	sent []*pb.CallModelInput
}

func (r *recording) CallModel(ctx context.Context, in *pb.CallModelInput) (*pb.CallModelOutput, error) {
	r.mu.Lock()
	r.sent = append(r.sent, proto.CloneOf(in))
	r.mu.Unlock()
	return r.AgentsActivities.CallModel(ctx, in)
}

func readDef() agent.Def {
	return agent.Def{Model: "claude-sonnet-5-5", Tools: []agent.Toolset{agent.FilesystemRead}}
}

func newState(def agent.Def, messages ...*pb.Message) *pb.State {
	return &pb.State{Model: def.Model, Tools: def.Offered(), Context: &pb.Context{Messages: messages}}
}

var sb1 = &sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}

// One turn's CallModel input is its increment, however long the conversation
// has grown; the provider still reads it whole.
func TestAgent_Turn_sendsItsIncrement(t *testing.T) {
	const turns = 40
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	provider := &scripted{}
	sent := &recording{AgentsActivities: agent.Transcribed(provider, transcript.New(transcript.NewMemory()))}
	pb.RegisterAgentsActivities(env, sent)
	files := sandboxmocks.NewMockFilesActivities(t)
	sandboxv1.RegisterFilesActivities(env, files)
	files.EXPECT().Read(mock.Anything, mock.Anything).Return(&sandboxv1.ReadResult{Output: strings.Repeat("a", 4096)}, nil)

	def := readDef()
	state := newState(def, &pb.Message{Role: "system", Content: "You are an author."})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ag, err := NewAgent(ctx, def, state, sb1, nil)
		if err != nil {
			return err
		}
		input := []string{"Brief: page by cursor."}
		for range turns {
			if _, _, err := ag.Turn(ctx, input, func(*pb.ToolCall) (bool, error) { return false, nil }); err != nil {
				return err
			}
			input = nil
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	if len(sent.sent) != turns {
		t.Fatalf("%d calls were sent, want %d", len(sent.sent), turns)
	}
	// The second call's input holds one answer; every later one holds as much,
	// give or take the varint of the transcript's length.
	bound := proto.Size(sent.sent[1]) + 2
	for i, in := range sent.sent {
		if in.GetContext() != nil {
			t.Errorf("call %d sent a whole context", i+1)
		}
		if size := proto.Size(in); size > bound {
			t.Errorf("call %d sent %d bytes, past the %d of one turn's increment", i+1, size, bound)
		}
		if got, want := len(in.GetAppend()), 1; i > 0 && got != want {
			t.Errorf("call %d appends %d messages, want %d", i+1, got, want)
		}
		if got, want := len(provider.sent[i].GetMessages()), 2*(i+1); got != want {
			t.Errorf("the provider read %d messages at call %d, want %d", got, i+1, want)
		}
	}
	if got, want := state.GetTranscript().GetLength(), uint32(2*turns+1); got != want {
		t.Errorf("the transcript holds %d messages, want %d", got, want)
	}
}

// A sandbox lost mid-turn leaves the reply's calls unanswered but the first;
// Interrupt answers the rest, so the next call's prompt answers every call. A
// run resumed from a whole context, before its first transcribed call, holds
// no reply apart, and Interrupt reads the context.
func TestAgent_Interrupt(t *testing.T) {
	system := &pb.Message{Role: "system", Content: "You are an author."}
	brief := &pb.Message{Role: "user", Content: "Brief: page by cursor."}
	reply := &pb.Message{Role: "assistant", ToolCalls: []*pb.ToolCall{
		{Id: "c1", Name: "read", Input: `{"path":"a.txt"}`},
		{Id: "c2", Name: "read", Input: `{"path":"b.txt"}`},
	}}
	answered := &pb.Message{Role: "tool", ToolOutputs: []*pb.ToolOutput{{ToolCallId: "c1", Output: "[a]"}}}
	tests := []struct {
		name string
		// state is the Agent's, given the transcript it writes to.
		state func(t *testing.T, tr *transcript.Transcript) *pb.State
	}{
		{
			name: "success - mid-turn, the reply held apart",
			state: func(t *testing.T, tr *transcript.Transcript) *pb.State {
				ref, err := tr.Append(t.Context(), transcript.FirstRef("wf", "run"), []*pb.Message{system, brief, reply})
				if err != nil {
					t.Fatal(err)
				}
				s := newState(readDef(), answered)
				s.Transcript, s.Reply = ref, reply
				return s
			},
		},
		{
			name: "success - resumed from a whole context, before its first transcribed call",
			state: func(*testing.T, *transcript.Transcript) *pb.State {
				return newState(readDef(), system, brief, reply, answered)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			provider := &scripted{}
			tr := transcript.New(transcript.NewMemory())
			pb.RegisterAgentsActivities(env, agent.Transcribed(provider, tr))
			sandboxv1.RegisterFilesActivities(env, sandboxmocks.NewMockFilesActivities(t))
			state := tt.state(t, tr)
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ag, err := NewAgent(ctx, readDef(), state, sb1, nil)
				if err != nil {
					return err
				}
				if err := ag.Interrupt(ctx, "not run: the sandbox closed"); err != nil {
					return err
				}
				_, _, err = ag.Turn(ctx, []string{"again"}, func(*pb.ToolCall) (bool, error) { return true, nil })
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}

			want := []*pb.Message{system, brief, reply, answered,
				{Role: "tool", ToolOutputs: []*pb.ToolOutput{{ToolCallId: "c2", Output: "not run: the sandbox closed", Error: true}}},
				{Role: "user", Content: "again"},
			}
			got := provider.sent[0].GetMessages()
			if len(got) != len(want) {
				t.Fatalf("the provider read %v, want %v", got, want)
			}
			for i := range want {
				if !proto.Equal(got[i], want[i]) {
					t.Errorf("message %d is %v, want %v", i, got[i], want[i])
				}
			}
			if got, want := state.GetTranscript().GetLength(), uint32(len(want)+1); got != want {
				t.Errorf("the transcript holds %d messages, want %d", got, want)
			}
		})
	}
}

// A run recorded before transcript-v1 sends its whole context, which holds
// each reply, as recorded.
func TestAgent_Turn_beforeTranscriptV1(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.OnGetVersion(transcriptChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	provider := &scripted{}
	sent := &recording{AgentsActivities: agent.Transcribed(provider, transcript.New(transcript.NewMemory()))}
	pb.RegisterAgentsActivities(env, sent)
	sandboxv1.RegisterFilesActivities(env, sandboxmocks.NewMockFilesActivities(t))

	def := readDef()
	state := newState(def, &pb.Message{Role: "system", Content: "You are an author."})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ag, err := NewAgent(ctx, def, state, sb1, nil)
		if err != nil {
			return err
		}
		if _, _, err = ag.Turn(ctx, []string{"go"}, func(*pb.ToolCall) (bool, error) { return true, nil }); err != nil {
			return err
		}
		return ag.Interrupt(ctx, "not run: the sandbox closed")
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	if in := sent.sent[0]; in.GetTranscript() != nil || in.GetAppend() != nil || len(in.GetContext().GetMessages()) != 2 {
		t.Errorf("the call sent %v, want the whole context alone", in)
	}
	messages := state.GetContext().GetMessages()
	if len(messages) != 4 || messages[2].GetRole() != "assistant" || state.GetTranscript() != nil || state.GetReply() != nil {
		t.Errorf("the state is %v, want the reply and its interrupted call in the context", state)
	}
}

// ChooseModel is not called: these tests choose no model.
func (*scripted) ChooseModel(context.Context, *pb.ChooseModelInput) (*pb.ModelChoice, error) {
	return nil, errors.New("ChooseModel is not served here")
}

// A relet keeps the Session keys that begin with the Operant's prefix, and the
// images the transcript holds count against the budget only while it does.
func TestImagesKey_isAnOperantKey(t *testing.T) {
	if !strings.HasPrefix(imagesKey, toolset.OperantPrefix) {
		t.Errorf("imagesKey %q lacks the prefix %q a relet keeps", imagesKey, toolset.OperantPrefix)
	}
}
